package inferencecost

import (
	"context"
	"crypto/subtle"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/julienschmidt/httprouter"
	"github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/core/pkg/opencost"
	proto "github.com/opencost/opencost/core/pkg/protocol"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/util/httputil"
)

// protocol is the package-level HTTP response helper, mirroring the pattern
// used in pkg/costmodel/router.go.
var protocol = proto.HTTP()

// QueryService handles HTTP requests for the /inferenceCost endpoints. It
// computes inference costs on demand at request time by driving the Collector
// and Calculator, matching the pattern of OpenCost's /allocation and /assets
// APIs (no stored repository).
//
// Note: each request issues two ComputeAllocation calls per sub-window (one
// with idle sharing for allocation costs, one without for usage costs). This
// is consistent with /allocation which also recomputes from Prometheus on
// every request and has no result cache.
type QueryService struct {
	collector  *Collector
	calculator *Calculator
}

// NewQueryService creates a QueryService. Both collector and calculator must
// be non-nil; if either is nil the handlers return 501.
func NewQueryService(c *Collector, calc *Calculator) *QueryService {
	return &QueryService{
		collector:  c,
		calculator: calc,
	}
}

// GetInferenceCostTotalHandler returns an httprouter-compatible handler for
// GET /inferenceCost/total.
//
// Query parameters:
//   - window (required): RFC3339 "start,end" or named range
//   - costBasis: "usage" or "allocation" (default: allocation)
//   - aggregate: comma-separated list of dimensions (model_name, model_version, namespace, cluster)
//   - accumulate: hour, day, week, month (optional; controls sub-window step for large windows)
//   - filter: prop:value[+prop:value] (optional; Phase-1 minimal, AND semantics)
func (qs *QueryService) GetInferenceCostTotalHandler() func(http.ResponseWriter, *http.Request, httprouter.Params) {
	return func(w http.ResponseWriter, r *http.Request, _ httprouter.Params) {
		// Set before any outcome is written: with user aggregation enabled an
		// admin's response carries user identities while the same URL returns
		// collapsed rows without credentials, and no outcome of this handler —
		// including its errors — may survive in a private browser cache.
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Pragma", "no-cache")

		if qs == nil || qs.collector == nil || qs.calculator == nil {
			http.Error(w, "InferenceCost query service not available", http.StatusNotImplemented)
			return
		}

		qp := httputil.NewQueryParams(r.URL.Query())
		req, err := ParseInferenceCostRequest(qp)
		if err != nil {
			protocol.WriteError(w, protocol.BadRequest(err.Error()))
			return
		}

		isAdmin := checkAdminAuthorized(r)
		if gateErr, denied := userDimensionGate(req, isAdmin); denied {
			protocol.WriteError(w, gateErr)
			return
		}

		setRange, err := qs.query(r.Context(), req)
		if err != nil {
			protocol.WriteError(w, protocol.InternalServerError(fmt.Sprintf("InferenceCost query failed: %s", err)))
			return
		}

		if !exposeUserRows(isAdmin) {
			setRange.mergeAcrossUsers()
		}

		// Accumulate all step-windows into a single total set, net the sub-window
		// token remainders against their overages over the whole requested window
		// (the steps' raw remainders and overages have merged by natural key, so a
		// boundary-straddling request cancels across step boundaries too), apply
		// the Phase-1 filter, and only then aggregate into the requested
		// dimensions — the net is keyed by model and namespace, which the
		// aggregation may clear from the row properties, and the filter must
		// follow the net so a filtered response reconciles the same rows the
		// unfiltered one does.
		total := accumulate(setRange.InferenceCostSets)
		applyTokenOverageNet(total)
		filterSet(total, req)
		if dims := aggregateDims(req); len(dims) > 0 {
			if err := total.aggregate(dims); err != nil {
				protocol.WriteError(w, protocol.InternalServerError(fmt.Sprintf("InferenceCost query failed: %s", err)))
				return
			}
		} else {
			finishNaturalKey(total)
		}
		if !exposeUserRows(isAdmin) {
			total.mergeAcrossUsers()
		}

		protocol.WriteData(w, total)
	}
}

// userDimensionGate reports whether the request may reference the user_id
// dimension. The two failure modes are deliberately distinct so clients can
// tell them apart: a disabled INFERENCE_ATTRIBUTION_USER_AGGREGATION_ENABLED
// flag is 400 (the deployment does not provide what the well-formed query
// asks for), while missing or wrong admin authentication is 403 (an
// authorization failure the client may be able to fix by re-authenticating).
func userDimensionGate(req *QueryRequest, isAdmin bool) (proto.HTTPError, bool) {
	if !requestReferencesUser(req) {
		return proto.HTTPError{}, false
	}
	if !isInferenceAttributionUserAggregationEnabled() {
		return protocol.BadRequest("user_id aggregation and filtering requires INFERENCE_ATTRIBUTION_USER_AGGREGATION_ENABLED to be enabled"), true
	}
	if !isAdmin {
		// Mirror the admin endpoints' documented contract: an unset
		// ADMIN_TOKEN is a server-side misconfiguration the caller cannot
		// fix by authenticating, so it is 503, not 403.
		if env.Get(env.AdminTokenEnvVar, "") == "" {
			return protocol.ServiceUnavailable("user_id aggregation and filtering requires the server to configure ADMIN_TOKEN"), true
		}
		return protocol.Forbidden("user_id aggregation and filtering requires admin authentication"), true
	}
	return proto.HTTPError{}, false
}

// exposeUserRows reports whether a response may carry per-user rows: the
// caller must be admin AND the deployment must have opted in via
// INFERENCE_ATTRIBUTION_USER_AGGREGATION_ENABLED. This mirrors
// userDimensionGate: an admin alone (with the flag disabled) must not see
// user-level data through tenant or workload filters — the natural-key
// response carries one row per user — and a non-admin never does.
func exposeUserRows(isAdmin bool) bool {
	return isAdmin && isInferenceAttributionUserAggregationEnabled()
}

// GetInferenceCostTimeseriesHandler returns an httprouter-compatible handler
// for GET /inferenceCost/timeseries.
//
// The 'accumulate' parameter is required for this endpoint (it defines the
// time-series step size). All other parameters are the same as /total.
func (qs *QueryService) GetInferenceCostTimeseriesHandler() func(http.ResponseWriter, *http.Request, httprouter.Params) {
	return func(w http.ResponseWriter, r *http.Request, _ httprouter.Params) {
		// Same cache reasoning as the /total handler, set before any outcome
		// is written: an admin's per-user rows must not survive in a private
		// browser cache after credentials drop, and no outcome of this
		// handler may be cached.
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Pragma", "no-cache")

		if qs == nil || qs.collector == nil || qs.calculator == nil {
			http.Error(w, "InferenceCost query service not available", http.StatusNotImplemented)
			return
		}

		qp := httputil.NewQueryParams(r.URL.Query())
		req, err := ParseInferenceCostTimeseriesRequest(qp)
		if err != nil {
			protocol.WriteError(w, protocol.BadRequest(err.Error()))
			return
		}

		isAdmin := checkAdminAuthorized(r)
		if gateErr, denied := userDimensionGate(req, isAdmin); denied {
			protocol.WriteError(w, gateErr)
			return
		}

		setRange, err := qs.query(r.Context(), req)
		if err != nil {
			protocol.WriteError(w, protocol.InternalServerError(fmt.Sprintf("InferenceCost query failed: %s", err)))
			return
		}

		if !exposeUserRows(isAdmin) {
			setRange.mergeAcrossUsers()
		}

		// Each displayed step nets, filters and aggregates on its own: the step
		// is the window it reports, so its remainder/overage cancellation is
		// scoped to it. (Under boundary skew a straddling request can therefore
		// appear in one step's remainder without its overage — the /total over
		// the same span nets the two together; see applyTokenOverageNet.)
		for _, set := range setRange.InferenceCostSets {
			applyTokenOverageNet(set)
			filterSet(set, req)
			if dims := aggregateDims(req); len(dims) > 0 {
				if err := set.aggregate(dims); err != nil {
					protocol.WriteError(w, protocol.InternalServerError(fmt.Sprintf("InferenceCost query failed: %s", err)))
					return
				}
			} else {
				finishNaturalKey(set)
			}
		}

		protocol.WriteData(w, setRange)
	}
}

// query drives the on-demand compute loop for a QueryRequest:
//  1. Split [Start, End] into Step-sized windows.
//  2. For each window: collect metrics from Prometheus + allocation layer,
//     calculate costs, project to the requested cost basis, apply filter, aggregate.
//     Each window longer than the sub-step maximum is divided into bounded,
//     grid-aligned sub-steps (see computeStepWindow) — for every query with
//     attribution enabled, model-level aggregations included, so the two
//     views of the same window are computed over the same sub-windows.
//  3. Return the per-window sets in an InferenceCostSetRange.
//
// The caller decides whether to accumulate the range into a single total (/total)
// or return the per-step sets (/timeseries).
func (qs *QueryService) query(ctx context.Context, req *QueryRequest) (*InferenceCostSetRange, error) {
	overallWindow := opencost.NewClosedWindow(req.Start, req.End)
	sets := make([]*InferenceCostSet, 0)

	stepStart := req.Start
	for stepStart.Before(req.End) {
		// Stop as soon as the client disconnects or the request times out:
		// each step issues allocation and metric queries, so an abandoned
		// request must not keep them running.
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("request cancelled at window [%s, %s]: %w", stepStart.Format(time.RFC3339), req.End.Format(time.RFC3339), err)
		}

		stepEnd := stepStart.Add(req.Step)
		if stepEnd.After(req.End) {
			stepEnd = req.End
		}

		stepWindow := opencost.NewClosedWindow(stepStart, stepEnd)
		set, err := qs.computeStepWindow(ctx, req, stepWindow)
		if err != nil {
			return nil, fmt.Errorf("computing window [%s, %s]: %w", stepStart.Format(time.RFC3339), stepEnd.Format(time.RFC3339), err)
		}
		sets = append(sets, set)

		stepStart = stepEnd
	}

	return &InferenceCostSetRange{
		InferenceCostSets: sets,
		Window:            overallWindow,
	}, nil
}

// defaultMaxAttributionStep is the sub-step bound used when
// Config.MaxAttributionStep is unset or non-positive.
const defaultMaxAttributionStep = 5 * time.Minute

// maxAttributionSubSteps bounds the number of sub-steps a single step is
// divided into, so very long windows enlarge the sub-step instead of issuing
// an unbounded number of metric queries. 2016 = one week of 5-minute steps.
const maxAttributionSubSteps = 2016

// shouldSubStep reports whether the request needs sub-stepping. Every query
// with attribution enabled is sub-stepped, model-level aggregations included:
// the allocation layer's cost for a window is not additive across arbitrary
// splits (see computeStepWindow), so the model-level total for a window only
// reconciles with the dimension rows when both are computed over the same
// sub-window decomposition. A model-only request over the same window as an
// attribution request must therefore see the same sub-steps.
func (qs *QueryService) shouldSubStep(req *QueryRequest) bool {
	return qs.collector != nil && qs.collector.config != nil &&
		qs.collector.config.AttributionEnabled
}

// attributionSubStep returns the sub-step duration for a step of the given
// length: maxStep (or default 5m if non-positive), enlarged when the step
// would otherwise exceed maxAttributionSubSteps sub-steps. A step shorter
// than the maximum returns its own duration (computed in a single pass).
//
// When enlargement is needed it rounds UP to a whole multiple of the
// configured maximum, never to a fractional duration: sub-step boundaries
// must stay on the clock grid of the maximum — itself a whole multiple of
// the allocation resolution, enforced by DefaultConfig's snapping of a
// configured value that is not — because each sub-window issues its own
// allocation query and a boundary that straddles a resolution bucket makes
// the per-sub-window costs non-additive (see computeStepWindow).
func attributionSubStep(stepDur time.Duration, maxStep time.Duration) time.Duration {
	sub := defaultMaxAttributionStep
	if maxStep > 0 {
		sub = maxStep
	}
	// Snap at the point of consumption too, not only in DefaultConfig: a
	// Config built any other way (tests, future constructors) with a step
	// that is not a whole multiple of the allocation resolution would cut
	// sub-windows across resolution buckets, silently breaking the
	// per-sub-window cost additivity the snapping exists to protect.
	sub = snapMaxAttributionStep(sub, getPrometheusQueryResolution())
	if stepDur > sub {
		if n := math.Ceil(stepDur.Seconds() / sub.Seconds()); n > maxAttributionSubSteps {
			k := math.Ceil(n / maxAttributionSubSteps)
			sub = time.Duration(k) * sub
		}
	} else {
		return stepDur
	}
	return sub
}

func (qs *QueryService) attributionSubStep(stepDur time.Duration) time.Duration {
	var maxStep time.Duration
	if qs.collector != nil && qs.collector.config != nil {
		maxStep = qs.collector.config.MaxAttributionStep
	}
	return attributionSubStep(stepDur, maxStep)
}

// nextSubStepBoundary returns the first sub-step grid boundary strictly
// after t, where the grid is the clock-aligned multiples of the sub-step
// duration (for the default 5m sub-step: :00, :05, :10 ... past the epoch).
func nextSubStepBoundary(t time.Time, sub time.Duration) time.Time {
	secs := int64(sub.Seconds())
	if secs < 1 {
		secs = 1
	}
	return time.Unix(nextGridMultiple(t.Unix(), secs), 0).UTC()
}

// nextGridMultiple returns the smallest multiple of step strictly greater
// than n. Division floors (rather than truncating toward zero) so times
// before the Unix epoch still land on the correct grid multiple.
func nextGridMultiple(n, step int64) int64 {
	q := n / step
	if n < 0 && n%step != 0 {
		q-- // floor the quotient for negative n
	}
	return (q + 1) * step
}

// computeStepWindow computes one Step-sized window of the request.
//
// Windows longer than the sub-step maximum are divided into sub-steps, on
// the clock grid of the sub-step duration rather than relative to the window
// start. Attribution is token-proportional, which is only fair while the
// per-token rate is roughly constant: without sub-stepping, a window mixing
// activity with idle (or one tenant's burst with another's) spreads cost
// that one party did not cause onto them, and extending the window
// retroactively grows earlier results. Sub-stepping bounds that blending and
// makes the step's result the sum of its sub-windows.
//
// The grid alignment is not cosmetic. The allocation layer's data lives in
// resolution buckets aligned to the clock (PROMETHEUS_QUERY_RESOLUTION_
// SECONDS, 5m by default — the same granularity as the default sub-step),
// and its proration for windows that straddle bucket boundaries is not
// additive: a window counts the bucket containing its start (prorated by
// overlap) and every fully contained bucket, but drops the bucket containing
// its end. Sub-steps cut relative to the window start straddle buckets on
// both sides, and the lab measured a 5-minute sub-window returning ~16% of
// the cost of the same span aligned to the grid, which the integration
// tests caught as release-gate reconciliation failures (dimension rows
// summing far below the model-level total). Aligned to the grid, each
// sub-window is exactly one resolution bucket and adjacent sub-windows sum
// precisely to their union.
//
// Each sub-window is computed with its own allocation-layer query rather
// than by scaling the step's whole-window costs by duration. Cost is not
// uniform in time: usage cost concentrates where traffic ran, and pods that
// start or stop mid-step should not accrue cost in sub-windows where they
// did not exist. The price is two ComputeAllocation calls per sub-window,
// bounded by maxAttributionSubSteps per step.
func (qs *QueryService) computeStepWindow(ctx context.Context, req *QueryRequest, win opencost.Window) (*InferenceCostSet, error) {
	stepDur := win.End().Sub(*win.Start())
	if !qs.shouldSubStep(req) || stepDur <= qs.attributionSubStep(stepDur) {
		return qs.computeStep(ctx, req, win)
	}

	sub := qs.attributionSubStep(stepDur)
	merged := newInferenceCostSet(win)
	// planSubWindows drops the sub-second slivers a window starting or ending
	// a fraction of a second from a grid boundary would otherwise produce —
	// the allocation layer rejects sub-second durations and aborts an
	// otherwise valid request (the same guard the runner's collection uses).
	for _, w := range planSubWindows(*win.Start(), *win.End(), sub) {
		// Check cancellation before every sub-window: this loop can issue
		// thousands of allocation and metric queries, and a disconnected or
		// timed-out client must not leave them running.
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("request cancelled at sub-window [%s, %s]: %w", w[0].Format(time.RFC3339), win.End().Format(time.RFC3339), err)
		}

		subSet, err := qs.computeStep(ctx, req, opencost.NewClosedWindow(w[0], w[1]))
		if err != nil {
			return nil, fmt.Errorf("computing sub-window [%s, %s]: %w", w[0].Format(time.RFC3339), w[1].Format(time.RFC3339), err)
		}
		mergeSets(merged, subSet)
	}

	// No netting here: the sub-windows' raw remainders and overages stay on the
	// rows so the boundary that decides the net (whole window for /total, step
	// for /timeseries) can cancel them together. See applyTokenOverageNet.
	return merged, nil
}

// applyTokenOverageNet cancels the sub-window token remainders against the
// sub-window over-attributions once every sub-window (and, for /total, every
// accumulation step) has been merged.
//
// Per sub-window the __unmetered__ remainder is real: engine tokens the
// producer counters had not attributed yet. But a request whose producer
// counter and engine counter were scraped into different sub-windows leaves a
// remainder in one sub-window and an equal over-attribution in the next, and
// while the costs cancel (the over-attributing sub-window is clamped), the
// summed token remainders would keep tokens that the merged window attributes
// in full. The overage travels with the remainder row precisely so this net
// can restore the whole-window invariant: attributed + __unmetered__ equals
// the model's engine tokens.
//
// The net is keyed by model and namespace, so it must run BEFORE the requested
// aggregation re-keys the rows: aggregating by tenant alone would otherwise
// let one model's overage cancel another model's genuine remainder. The cost
// of the cancelled tokens moves from the remainder row to the same
// deployment's attributed rows, prorated by their token shares — those rows
// were cost-clamped in the over-attributing sub-window, and this restores the
// split the clamp distorted. The remainder's own cost for tokens it keeps
// stays with it.
//
// Because the artifact is window-relative (a boundary-straddling request is a
// remainder in one window and an over-attribution in the next), the net is
// applied over the window the response reports: once over the whole requested
// window for /total, and per displayed step for /timeseries. Under boundary
// skew the two can legitimately differ by the straddling request.
func applyTokenOverageNet(set *InferenceCostSet) {
	type deployment struct {
		remainder  *InferenceCostResponse
		attributed []*InferenceCostResponse
	}
	// Cluster is part of the key: with multi-cluster aggregation the cancelled
	// cost must stay on the cluster that ran the request, not blend onto rows
	// of a cluster that never saw it. Workload and user rows of one deployment
	// are pooled on purpose — the remainder row cannot attribute below the
	// deployment, so the redistribution cannot be finer than that.
	key := func(p InferenceCostAPIProperties) string {
		return p.Cluster + "\x00" + p.ModelName + "\x00" + p.Namespace
	}
	byDeployment := make(map[string]*deployment)
	// deterministic fold order: the surviving remainder row (and, for natural
	// keys, the surviving representative properties) must not depend on Go's
	// randomized map iteration
	foldOrder := make([]string, 0, len(set.InferenceCosts))
	for k := range set.InferenceCosts {
		foldOrder = append(foldOrder, k)
	}
	sort.Strings(foldOrder)
	// remainder rows stay property-distinct unless the deployment actually
	// nets: the internal merge keys carry the full property set, so a
	// deployment can hold several remainder rows (their representative pods
	// differ between sub-windows), and folding them unconditionally would
	// assign all their cost to the first pod even when no overage exists to
	// reconcile — aggregate=pod and pod filters would then misreport.
	type remainderRow struct {
		key  string
		resp *InferenceCostResponse
	}
	remainders := make(map[string][]remainderRow)
	for _, keyStr := range foldOrder {
		resp := set.InferenceCosts[keyStr]
		k := key(resp.Properties)
		d := byDeployment[k]
		if d == nil {
			d = &deployment{}
			byDeployment[k] = d
		}
		if resp.Properties.TenantID == "__unmetered__" {
			remainders[k] = append(remainders[k], remainderRow{key: keyStr, resp: resp})
		} else {
			d.attributed = append(d.attributed, resp)
		}
	}
	for k, rows := range remainders {
		var overage float64
		for _, r := range rows {
			overage += r.resp.promptTokenOverage + r.resp.generationTokenOverage
		}
		if overage <= 0 {
			continue // nothing to net: leave the rows property-distinct
		}
		// fold into the lexicographically first row, deterministically
		d := byDeployment[k]
		d.remainder = rows[0].resp
		for _, r := range rows[1:] {
			addResponse(d.remainder, r.resp)
			delete(set.InferenceCosts, r.key)
		}
	}
	for _, d := range byDeployment {
		rem := d.remainder
		if rem == nil || (rem.promptTokenOverage <= 0 && rem.generationTokenOverage <= 0) {
			continue
		}
		cancelPrompt := math.Min(rem.PromptTokens, rem.promptTokenOverage)
		cancelGen := math.Min(rem.GenerationTokens, rem.generationTokenOverage)
		rem.PromptTokens -= cancelPrompt
		rem.GenerationTokens -= cancelGen
		rem.TotalTokens = rem.PromptTokens + rem.GenerationTokens
		rem.promptTokenOverage, rem.generationTokenOverage = 0, 0

		// Return the clamp's cost deficit to the attributed rows of the same
		// deployment, prorated by token share per direction: the clamped rows
		// under-charged the tenants for exactly this much. The deficit is
		// recorded where the clamp ran (see InferenceCost.ClampDeficitIn), so
		// this moves a fact, not an inference — cost moves only when a clamp
		// actually took it, and a tokenless sub-window's persistent cost,
		// which the clamp never touched, stays on the remainder. Two bounds
		// keep the merged row honest: the move never exceeds the deficit, and
		// never exceeds the cancelled tokens' share of the remainder's cost —
		// the remainder's still-unattributed tokens keep theirs. A deficit in
		// a direction the merged remainder carries no cost for is discarded
		// (cleared): the clamp's undercharge on that side cannot be returned
		// without a carrier. Cost can also only leave when a row can receive
		// it: a filter may have dropped every attributed row, or all of them
		// may carry zero tokens in one direction — in those cases it stays on
		// the remainder row.
		moveIn := math.Min(rem.clampDeficitIn, rem.InputCost*cancelPrompt/(rem.PromptTokens+cancelPrompt))
		moveOut := math.Min(rem.clampDeficitOut, rem.OutputCost*cancelGen/(rem.GenerationTokens+cancelGen))
		if moveIn < 0 || math.IsNaN(moveIn) {
			moveIn = 0
		}
		if moveOut < 0 || math.IsNaN(moveOut) {
			moveOut = 0
		}
		var shareIn, shareOut float64
		for _, row := range d.attributed {
			shareIn += row.PromptTokens
			shareOut += row.GenerationTokens
		}
		if shareIn <= 0 {
			moveIn = 0
		}
		if shareOut <= 0 {
			moveOut = 0
		}
		rem.clampDeficitIn, rem.clampDeficitOut = 0, 0
		rem.InputCost -= moveIn
		rem.OutputCost -= moveOut
		rem.TotalCost = rem.InputCost + rem.OutputCost
		for _, row := range d.attributed {
			received := false
			if moveIn > 0 {
				row.InputCost += moveIn * row.PromptTokens / shareIn
				received = true
			}
			if moveOut > 0 {
				row.OutputCost += moveOut * row.GenerationTokens / shareOut
				received = true
			}
			if received {
				// only rows that actually received redistributed cost are estimates
				row.TotalCost = row.InputCost + row.OutputCost
				row.Properties.Approximate = true
				recomputePerTokenRates(row)
			}
		}
		recomputePerTokenRates(rem)
	}
}

// aggregateDims returns the dimensions a response is aggregated over: the
// requested ones, or nil for a request with no aggregate — those are finished
// by finishNaturalKey instead, which reproduces the historical natural-key
// response format (see there).
func aggregateDims(req *QueryRequest) []string {
	return req.AggregateBy
}

// naturalKey is the historical response key for a request with no aggregate:
// "model:namespace", plus ":tenant:workload:user" when any identity dimension
// is populated. The internal merge keys carry the full property set (see
// aggKey) so property-distinct rows survive the merges; this finisher folds
// them back into the historical format, keeping the first row's
// representative properties (pod, controller, ...) like the pre-merge-order
// behavior did. Rows are folded in sorted-key order, so the surviving
// properties are deterministic.
func naturalKey(p InferenceCostAPIProperties) string {
	ns := p.Namespace
	if ns == "" {
		ns = opencost.UnallocatedSuffix
	}
	base := escapeColonComponent(p.ModelName) + ":" + escapeColonComponent(ns)
	if p.TenantID != "" || p.WorkloadID != "" || p.UserID != "" {
		return base + ":" + escapeColonComponent(p.TenantID) + ":" +
			escapeColonComponent(p.WorkloadID) + ":" + escapeColonComponent(p.UserID)
	}
	return base
}

// finishNaturalKey folds a netted, filtered natural-keyed set into the
// historical response format for a request with no aggregate.
func finishNaturalKey(set *InferenceCostSet) {
	if len(set.InferenceCosts) == 0 {
		return
	}
	keys := make([]string, 0, len(set.InferenceCosts))
	for k := range set.InferenceCosts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make(map[string]*InferenceCostResponse, len(keys))
	for _, k := range keys {
		resp := set.InferenceCosts[k]
		nk := naturalKey(resp.Properties)
		if existing, ok := out[nk]; ok {
			addResponse(existing, resp)
		} else {
			out[nk] = resp
		}
	}
	set.InferenceCosts = out
}

// filterSet applies the request's Phase-1 filter (AND semantics over the
// supported properties) to every row of the set. It runs after the overage net
// and before the requested aggregation: filtering earlier would drop the rows
// the net reconciles against, so a tenant-filtered response would keep the
// sub-window clamp's undercharge while the unfiltered response nets it away.
func filterSet(set *InferenceCostSet, req *QueryRequest) {
	for key, resp := range set.InferenceCosts {
		if !matchesFilter(resp, req.Filter) {
			delete(set.InferenceCosts, key)
		}
	}
}

// recomputePerTokenRates derives the per-token rates and the cache-savings
// fraction from a response's current token counts and cost split, the same
// way addResponse does. Shared by the query service's and the runner's
// overage netting so the two paths cannot drift.
func recomputePerTokenRates(resp *InferenceCostResponse) {
	if resp.TotalTokens > 0 {
		resp.CostPerMillionTokens = resp.TotalCost / resp.TotalTokens * 1_000_000
	} else {
		resp.CostPerMillionTokens = 0
	}
	if resp.PromptTokens > 0 {
		resp.InputCostPerMillionTokens = resp.InputCost / resp.PromptTokens * 1_000_000
		resp.CacheSavingsFraction = min(resp.cachedTokens/resp.PromptTokens, 1.0)
	} else {
		resp.InputCostPerMillionTokens = 0
		resp.CacheSavingsFraction = 0
	}
	if resp.GenerationTokens > 0 {
		resp.OutputCostPerMillionTokens = resp.OutputCost / resp.GenerationTokens * 1_000_000
	} else {
		resp.OutputCostPerMillionTokens = 0
	}
}

// mergeSets merges src's entries into dst. Both sets must be keyed
// consistently — i.e. produced by buildStepSet for the same request, so the
// same aggregation dimensions. dst keeps its own (step-sized) window.
func mergeSets(dst, src *InferenceCostSet) {
	for key, resp := range src.InferenceCosts {
		if existing, ok := dst.InferenceCosts[key]; ok {
			addResponse(existing, resp)
		} else {
			clone := *resp
			clone.Window = dst.Window
			dst.InferenceCosts[key] = &clone
		}
	}
}

// computeStep computes inference costs for a single window and projects to
// the requested cost basis. Filtering and aggregation happen later, at the
// response boundary (see the handlers).
func (qs *QueryService) computeStep(ctx context.Context, req *QueryRequest, win opencost.Window) (*InferenceCostSet, error) {
	// Collect raw metrics for this window. Model-only requests skip the
	// attribution-dimension query entirely: its results are discarded, and
	// over a long window it downloads raw samples for every producer
	// identity without the attribution sub-step bound.
	var modelCosts []*InferenceCost
	var dimTokens *source.InferenceDimensionResult
	var err error
	if namesAttributionDimension(req) && qs.collector.config.AttributionEnabled {
		modelCosts, dimTokens, err = qs.collector.CollectMetrics(ctx, *win.Start(), *win.End())
	} else {
		modelCosts, err = qs.collector.CollectModelMetrics(ctx, *win.Start(), *win.End())
	}
	if err != nil {
		return nil, fmt.Errorf("collecting metrics: %w", err)
	}
	return qs.buildStepSet(ctx, req, win, modelCosts, dimTokens)
}

// buildStepSet runs the calculator and dimension attribution over collected
// metrics and assembles the natural-keyed InferenceCostSet for one window.
func (qs *QueryService) buildStepSet(ctx context.Context, req *QueryRequest, win opencost.Window, modelCosts []*InferenceCost, dimTokens *source.InferenceDimensionResult) (*InferenceCostSet, error) {

	// Compute derived costs (per-million rates, input/output split).
	qs.calculator.CalculateCosts(modelCosts)

	var entriesToProcess []*InferenceCost
	if namesAttributionDimension(req) && qs.collector.config.AttributionEnabled {
		entriesToProcess, _ = qs.collector.BuildDimensionCosts(modelCosts, dimTokens)
	} else {
		entriesToProcess = modelCosts
	}

	set := newInferenceCostSet(win)
	for _, ic := range entriesToProcess {
		resp := newInferenceCostResponse(ic, req.CostBasis, win)

		// No filtering here: the Phase-1 filter is applied by the handlers
		// after the overage net. Filtering earlier would drop the rows the
		// net reconciles against — a tenant-filtered response would keep the
		// sub-window clamp's undercharge while the unfiltered response nets
		// it away, so the same window would report different costs depending
		// on the filter.

		// Derive the natural key for this entry; aggregate() will re-key if
		// aggregateBy is set, but we still need a unique key here.
		key, err := aggKey(resp.Properties, nil) // nil = natural key
		if err != nil {
			return nil, err
		}
		if existing, ok := set.InferenceCosts[key]; ok {
			addResponse(existing, resp)
		} else {
			set.InferenceCosts[key] = resp
		}
	}

	// No aggregation here: the set is returned under its natural keys so the
	// caller can net the sub-window token remainders against their overages
	// while the rows still carry the model and namespace they belong to (see
	// applyTokenOverageNet), and only then re-key to the requested dimensions.
	return set, nil
}

func namesAttributionDimension(req *QueryRequest) bool {
	for _, dim := range req.AggregateBy {
		if dim == "tenant_id" || dim == "workload_id" || dim == "user_id" {
			return true
		}
	}
	for _, spec := range req.Filter {
		if spec.property == "tenant_id" || spec.property == "workload_id" || spec.property == "user_id" {
			return true
		}
	}
	return false
}

func requestReferencesUser(req *QueryRequest) bool {
	for _, dim := range req.AggregateBy {
		if dim == "user_id" {
			return true
		}
	}
	for _, f := range req.Filter {
		if f.property == "user_id" {
			return true
		}
	}
	return false
}

func checkAdminAuthorized(r *http.Request) bool {
	adminToken := env.Get(env.AdminTokenEnvVar, "")
	if adminToken == "" {
		return false
	}
	authHeader := r.Header.Get("Authorization")
	// The scheme name is case-insensitive (RFC 9110); the core admin
	// authenticator accepts "bearer <token>", so this gate must too.
	const prefix = "Bearer "
	if len(authHeader) < len(prefix) || !strings.EqualFold(authHeader[:len(prefix)], prefix) {
		return false
	}
	bearerToken := authHeader[len(prefix):]
	return subtle.ConstantTimeCompare([]byte(bearerToken), []byte(adminToken)) == 1
}

func (s *InferenceCostSet) mergeAcrossUsers() {
	if s == nil || len(s.InferenceCosts) == 0 {
		return
	}
	hasUsers := false
	for _, resp := range s.InferenceCosts {
		if resp.Properties.UserID != "" {
			hasUsers = true
			break
		}
	}
	if !hasUsers {
		return
	}

	merged := make(map[string]*InferenceCostResponse)
	for _, resp := range s.InferenceCosts {
		clone := *resp
		clone.Properties.UserID = ""
		key, _ := aggKey(clone.Properties, nil)
		if existing, ok := merged[key]; ok {
			addResponse(existing, &clone)
		} else {
			merged[key] = &clone
		}
	}
	s.InferenceCosts = merged
}

func (sr *InferenceCostSetRange) mergeAcrossUsers() {
	if sr == nil {
		return
	}
	for _, set := range sr.InferenceCostSets {
		set.mergeAcrossUsers()
	}
}
