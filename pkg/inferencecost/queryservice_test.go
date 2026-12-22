package inferencecost

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/julienschmidt/httprouter"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/source"
)

// --- Fake Prometheus server ---

// promSample is one model/namespace series value for a fake Prometheus response.
type promSample struct {
	modelName string
	namespace string
	value     float64
}

// promInstantJSON returns a minimal Prometheus API v1 instant-query JSON
// payload containing the given vector samples.
func promInstantJSON(samples []promSample) string {
	type result struct {
		Metric map[string]string `json:"metric"`
		Value  [2]interface{}    `json:"value"`
	}
	results := make([]result, 0, len(samples))
	for _, s := range samples {
		results = append(results, result{
			Metric: map[string]string{
				"model_name": s.modelName,
				"namespace":  s.namespace,
			},
			Value: [2]interface{}{1.0, fmt.Sprintf("%f", s.value)},
		})
	}
	data := map[string]interface{}{
		"status": "success",
		"data": map[string]interface{}{
			"resultType": "vector",
			"result":     results,
		},
	}
	b, _ := json.Marshal(data)
	return string(b)
}

// newFakePromServer returns a *httptest.Server that responds to any
// /api/v1/query request with the provided samples.
func newFakePromServer(t *testing.T, samples []promSample) *httptest.Server {
	t.Helper()
	body := promInstantJSON(samples)
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(body)) //nolint:errcheck
	}))
}

// --- HTTP handler tests (do not require real Prometheus / allocation data) ---

func TestQueryService_NilCollector_Returns501(t *testing.T) {
	qs := &QueryService{collector: nil, calculator: nil}
	handler := qs.GetInferenceCostTotalHandler()

	req, _ := http.NewRequest(http.MethodGet, "/inferenceCost/total?window=2024-01-01T00:00:00Z,2024-01-02T00:00:00Z", nil)
	rr := httptest.NewRecorder()
	handler(rr, req, nil)

	if rr.Code != http.StatusNotImplemented {
		t.Errorf("total handler: status = %d, want %d (501)", rr.Code, http.StatusNotImplemented)
	}

	handler2 := qs.GetInferenceCostTimeseriesHandler()
	rr2 := httptest.NewRecorder()
	handler2(rr2, req, nil)
	if rr2.Code != http.StatusNotImplemented {
		t.Errorf("timeseries handler: status = %d, want %d (501)", rr2.Code, http.StatusNotImplemented)
	}
}

func TestQueryService_MissingWindow_Returns400(t *testing.T) {
	cfg := baseConfig()
	querier := &mockQuerier{set: opencost.NewAllocationSet(time.Now().Add(-time.Hour), time.Now())}
	metricsQuerier := source.NewMockMetricsQuerier()
	collector, err := NewCollector(cfg, querier, metricsQuerier)
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	qs := NewQueryService(collector, NewCalculator(cfg))

	handler := qs.GetInferenceCostTotalHandler()
	req, _ := http.NewRequest(http.MethodGet, "/inferenceCost/total", nil) // no window
	rr := httptest.NewRecorder()
	handler(rr, req, nil)

	if rr.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", rr.Code)
	}
}

func TestQueryService_InvalidCostBasis_Returns400(t *testing.T) {
	cfg := baseConfig()
	querier := &mockQuerier{set: opencost.NewAllocationSet(time.Now().Add(-time.Hour), time.Now())}
	metricsQuerier := source.NewMockMetricsQuerier()
	collector, _ := NewCollector(cfg, querier, metricsQuerier)
	qs := NewQueryService(collector, NewCalculator(cfg))

	handler := qs.GetInferenceCostTotalHandler()
	req, _ := http.NewRequest(http.MethodGet, "/inferenceCost/total?window=2024-01-01T00:00:00Z,2024-01-02T00:00:00Z&costBasis=bogus", nil)
	rr := httptest.NewRecorder()
	handler(rr, req, nil)

	if rr.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400 for invalid costBasis", rr.Code)
	}
}

func TestQueryService_TimeseriesMissingAccumulate_Returns400(t *testing.T) {
	srv := newFakePromServer(t, nil)
	defer srv.Close()
	cfg := baseConfig()
	cfg.PrometheusURL = srv.URL
	querier := &mockQuerier{set: opencost.NewAllocationSet(time.Now().Add(-time.Hour), time.Now())}
	metricsQuerier := source.NewMockMetricsQuerier()
	collector, _ := NewCollector(cfg, querier, metricsQuerier)
	qs := NewQueryService(collector, NewCalculator(cfg))

	handler := qs.GetInferenceCostTimeseriesHandler()
	req, _ := http.NewRequest(http.MethodGet, "/inferenceCost/timeseries?window=2024-01-01T00:00:00Z,2024-01-02T00:00:00Z", nil)
	rr := httptest.NewRecorder()
	handler(rr, req, nil)

	if rr.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400 for missing accumulate", rr.Code)
	}
}

// --- query() unit tests using pre-built InferenceCost structs ---
//
// computeStep calls CollectMetrics → CalculateCosts → project/filter/aggregate.
// We can test the projection and aggregation layers directly by using
// combineMetrics with pre-built allocationResult and token maps (bypassing the
// AggregateBy path in the real collector which requires a live K8s label setup).

func TestQuery_SingleStep_ReturnsOneSet(t *testing.T) {
	qs, srv := newQueryServiceWithDirectMetrics(t, "llama-3", "llm-prod", 10.0, 1_000_000)
	defer srv.Close()

	now := time.Now().UTC()
	req := &QueryRequest{
		Start:     now.Add(-time.Hour),
		End:       now,
		CostBasis: CostBasisAllocation,
		Step:      time.Hour,
	}

	setRange, err := qs.query(context.Background(), req)
	if err != nil {
		t.Fatalf("query error: %v", err)
	}
	if len(setRange.InferenceCostSets) != 1 {
		t.Errorf("expected 1 set for a single step, got %d", len(setRange.InferenceCostSets))
	}
}

func TestQuery_TwoSteps_ReturnsTwoSets(t *testing.T) {
	qs, srv := newQueryServiceWithDirectMetrics(t, "llama-3", "llm-prod", 5.0, 500_000)
	defer srv.Close()

	now := time.Now().UTC().Truncate(time.Hour)
	req := &QueryRequest{
		Start:      now.Add(-2 * time.Hour),
		End:        now,
		CostBasis:  CostBasisAllocation,
		Accumulate: opencost.AccumulateOptionHour,
		Step:       time.Hour,
	}

	setRange, err := qs.query(context.Background(), req)
	if err != nil {
		t.Fatalf("query error: %v", err)
	}
	if len(setRange.InferenceCostSets) != 2 {
		t.Errorf("expected 2 sets for 2-hour range at 1-hour step, got %d", len(setRange.InferenceCostSets))
	}
}

func TestQuery_Filter_ExcludesNonMatchingNamespace(t *testing.T) {
	qs, srv := newQueryServiceWithDirectMetrics(t, "llama-3", "llm-prod", 10.0, 1_000_000)
	defer srv.Close()

	filterSpecs, _ := parseFilter(`namespace:"other-ns"`)
	now := time.Now().UTC()
	req := &QueryRequest{
		Start:     now.Add(-time.Hour),
		End:       now,
		CostBasis: CostBasisAllocation,
		Step:      time.Hour,
		Filter:    filterSpecs,
	}

	setRange, err := qs.query(context.Background(), req)
	if err != nil {
		t.Fatalf("query error: %v", err)
	}
	total := accumulate(setRange.InferenceCostSets)
	applyTokenOverageNet(total)
	filterSet(total, req)
	if len(total.InferenceCosts) != 0 {
		t.Errorf("expected 0 entries after filtering to non-matching namespace, got %d", len(total.InferenceCosts))
	}
}

func TestQuery_Filter_MatchingNamespace(t *testing.T) {
	qs, srv := newQueryServiceWithDirectMetrics(t, "llama-3", "llm-prod", 10.0, 1_000_000)
	defer srv.Close()

	filterSpecs, _ := parseFilter(`namespace:"llm-prod"`)
	now := time.Now().UTC()
	req := &QueryRequest{
		Start:     now.Add(-time.Hour),
		End:       now,
		CostBasis: CostBasisAllocation,
		Step:      time.Hour,
		Filter:    filterSpecs,
	}

	setRange, err := qs.query(context.Background(), req)
	if err != nil {
		t.Fatalf("query error: %v", err)
	}
	total := accumulate(setRange.InferenceCostSets)
	applyTokenOverageNet(total)
	filterSet(total, req)
	if len(total.InferenceCosts) == 0 {
		t.Error("expected at least one entry after filtering to matching namespace, got 0")
	}
}

func TestQuery_UsageBasis_LowerThanAllocation(t *testing.T) {
	// Usage costs should be <= allocation costs (no idle sharing).
	// The fake allocation querier returns fixed costs; the multiplier calculator
	// sets both basis costs from the allocationResult directly.
	qs, srv := newQueryServiceWithDirectMetrics(t, "llama-3", "llm-prod", 10.0, 1_000_000)
	defer srv.Close()

	now := time.Now().UTC()

	queryBasis := func(basis CostBasis) float64 {
		req := &QueryRequest{
			Start:     now.Add(-time.Hour),
			End:       now,
			CostBasis: basis,
			Step:      time.Hour,
		}
		setRange, err := qs.query(context.Background(), req)
		if err != nil {
			t.Fatalf("query error: %v", err)
		}
		total := accumulate(setRange.InferenceCostSets)
		var tc float64
		for _, ic := range total.InferenceCosts {
			tc += ic.TotalCost
		}
		return tc
	}

	allocCost := queryBasis(CostBasisAllocation)
	usageCost := queryBasis(CostBasisUsage)

	// With ShareNone for usage (default config), usage cost ≤ allocation cost.
	if usageCost > allocCost {
		t.Errorf("usageCost (%.4f) > allocCost (%.4f): unexpected", usageCost, allocCost)
	}
}

// newQueryServiceWithDirectMetrics builds a QueryService backed by a fake
// Prometheus server and an allocation querier that returns a pre-built
// AllocationSet with the model label set in its sanitized form.
//
// OpenCost's AggregateBy("label:llm-d.ai/model") sanitizes the label key
// via promutil.SanitizeLabelName before lookup, converting non-alphanumeric
// characters to underscores. So we must store the label under the sanitized
// key "llm_d_ai_model" for the allocation to be found and named correctly
// after aggregation.
func newQueryServiceWithDirectMetrics(t *testing.T, modelName, namespace string, allocCost, tokenCount float64) (*QueryService, *httptest.Server) {
	t.Helper()

	samples := []promSample{
		{modelName: modelName, namespace: namespace, value: tokenCount},
	}
	srv := newFakePromServer(t, samples)

	cfg := baseConfig()
	cfg.PrometheusURL = srv.URL
	cfg.AllocationMode = AllocationModeMultiplier
	cfg.OutputTokenCostMultiplier = 2.5
	// cfg.ModelLabel = "llm-d.ai/model" (default from baseConfig)

	// The sanitized form of "llm-d.ai/model" that AggregateBy uses for lookup.
	sanitizedLabelKey := "llm_d_ai_model"

	querier := &mockQuerier{
		set: func() *opencost.AllocationSet {
			now := time.Now()
			as := opencost.NewAllocationSet(now.Add(-time.Hour), now)
			a := &opencost.Allocation{
				Name:    modelName,
				GPUCost: allocCost,
				Properties: &opencost.AllocationProperties{
					Namespace: namespace,
					Labels: opencost.AllocationLabels{
						sanitizedLabelKey: modelName,
					},
				},
			}
			as.Set(a)
			return as
		}(),
	}

	metricsQuerier := source.NewMockMetricsQuerier()
	collector, err := NewCollector(cfg, querier, metricsQuerier)
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	calculator := NewCalculator(cfg)
	return NewQueryService(collector, calculator), srv
}

func TestQueryService_ReleaseGates_ModelAndTenantAggregationEquality(t *testing.T) {
	modelName := "llama-3-70b"
	namespace := "llm-prod"
	allocCost := 30.0

	samples := []promSample{
		{modelName: modelName, namespace: namespace, value: 2000000},
	}
	srv := newFakePromServer(t, samples)
	defer srv.Close()

	cfg := baseConfig()
	cfg.PrometheusURL = srv.URL
	cfg.AllocationMode = AllocationModeMultiplier
	cfg.OutputTokenCostMultiplier = 2.0
	cfg.AttributionEnabled = true

	now := time.Now().UTC()
	start := now.Add(-time.Hour)
	end := now

	// The allocation must be window-proportional: the tenant query sub-steps
	// the window and queries the allocation layer per sub-window, so a querier
	// returning a fixed cost for any window would break the gate below.
	querier := &scalingQuerier{hourlyCost: allocCost, model: modelName, namespace: namespace}

	metricsQuerier := source.NewMockMetricsQuerier()
	metricsQuerier.SetOverride(source.QueryInferencePromptTokens, []*source.InferenceTokensResult{
		{Values: map[string]float64{modelName + ":" + namespace: 1000000}},
	})
	metricsQuerier.SetOverride(source.QueryInferenceGenerationTokens, []*source.InferenceTokensResult{
		{Values: map[string]float64{modelName + ":" + namespace: 1000000}},
	})
	metricsQuerier.SetOverride(source.QueryInferenceDimensionTokens, []*source.InferenceDimensionResult{
		{
			Values: map[source.InferenceDimensionKey]*source.InferenceDimensionTokens{
				{
					Producer:     "default",
					TenantID:     "tenant-a",
					WorkloadID:   "w1",
					ServingModel: modelName,
					Namespace:    namespace,
				}: {
					PromptTokens:     400000,
					CompletionTokens: 200000,
				},
				{
					Producer:     "default",
					TenantID:     "tenant-b",
					WorkloadID:   "w2",
					ServingModel: modelName,
					Namespace:    namespace,
				}: {
					PromptTokens:     300000,
					CompletionTokens: 300000,
				},
			},
		},
	})

	collector, err := NewCollector(cfg, querier, metricsQuerier)
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	calculator := NewCalculator(cfg)
	qs := NewQueryService(collector, calculator)

	for _, basis := range []CostBasis{CostBasisAllocation, CostBasisUsage} {
		// 1. Query aggregate=model_name (model-level total)
		reqModel := &QueryRequest{
			Start:       start,
			End:         end,
			CostBasis:   basis,
			AggregateBy: []string{"model_name"},
			Step:        time.Hour,
		}
		setRangeModel, err := qs.query(context.Background(), reqModel)
		if err != nil {
			t.Fatalf("model query error: %v", err)
		}
		totalModelSet := accumulate(setRangeModel.InferenceCostSets)
		var totalModelCost float64
		for _, resp := range totalModelSet.InferenceCosts {
			totalModelCost += resp.TotalCost
			if resp.Properties.TenantID != "" || resp.Properties.WorkloadID != "" || resp.Properties.UserID != "" {
				t.Errorf("model-level response should have no attribution properties: %+v", resp.Properties)
			}
		}

		// 2. Query aggregate=tenant_id (attribution dimension, includes tenant rows + remainder)
		reqTenant := &QueryRequest{
			Start:       start,
			End:         end,
			CostBasis:   basis,
			AggregateBy: []string{"tenant_id"},
			Step:        time.Hour,
		}
		setRangeTenant, err := qs.query(context.Background(), reqTenant)
		if err != nil {
			t.Fatalf("tenant query error: %v", err)
		}
		totalTenantSet := accumulate(setRangeTenant.InferenceCostSets)
		var totalTenantCost float64
		for _, resp := range totalTenantSet.InferenceCosts {
			totalTenantCost += resp.TotalCost
		}

		// Release Gate: totalModelCost must equal totalTenantCost
		if math.Abs(totalModelCost-totalTenantCost) > 1e-6 {
			t.Errorf("Release Gate Failed for %s basis: model total ($%.4f) != sum over tenant_id ($%.4f)",
				basis, totalModelCost, totalTenantCost)
		}
	}
}

func TestQueryService_UserAuthorization(t *testing.T) {
	t.Setenv("ADMIN_TOKEN", "secret-admin-token")
	t.Setenv("INFERENCE_ATTRIBUTION_USER_AGGREGATION_ENABLED", "true")

	qs, srv := newQueryServiceWithDirectMetrics(t, "llama-3", "llm-prod", 10.0, 1_000_000)
	defer srv.Close()

	handler := qs.GetInferenceCostTotalHandler()

	// 1. Request with aggregate=user_id but no admin token -> 403: an
	// authorization failure the client can distinguish from a malformed
	// query and potentially fix by re-authenticating.
	req, _ := http.NewRequest(http.MethodGet, "/inferenceCost/total?window=2024-01-01T00:00:00Z,2024-01-02T00:00:00Z&aggregate=user_id", nil)
	rr := httptest.NewRecorder()
	handler(rr, req, nil)
	if rr.Code != http.StatusForbidden {
		t.Errorf("expected 403 for unauthenticated user_id aggregation, got %d", rr.Code)
	}

	// 1b. Admin token but the aggregation flag disabled -> 400: the
	// deployment does not provide what the (well-formed) query asks for.
	reqNoFlag, _ := http.NewRequest(http.MethodGet, "/inferenceCost/total?window=2024-01-01T00:00:00Z,2024-01-02T00:00:00Z&aggregate=user_id", nil)
	reqNoFlag.Header.Set("Authorization", "Bearer secret-admin-token")
	rrNoFlag := httptest.NewRecorder()
	t.Setenv("INFERENCE_ATTRIBUTION_USER_AGGREGATION_ENABLED", "false")
	handler(rrNoFlag, reqNoFlag, nil)
	if rrNoFlag.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for user_id aggregation with the flag disabled, got %d", rrNoFlag.Code)
	}
	t.Setenv("INFERENCE_ATTRIBUTION_USER_AGGREGATION_ENABLED", "true")

	// 2. Authorized request with aggregate=user_id -> 200
	reqAuth, _ := http.NewRequest(http.MethodGet, "/inferenceCost/total?window=2024-01-01T00:00:00Z,2024-01-02T00:00:00Z&aggregate=user_id", nil)
	reqAuth.Header.Set("Authorization", "Bearer secret-admin-token")
	rrAuth := httptest.NewRecorder()
	handler(rrAuth, reqAuth, nil)
	if rrAuth.Code != http.StatusOK {
		t.Errorf("expected 200 for authorized user_id aggregation, got %d", rrAuth.Code)
	}
}

// --- sub-stepping tests ---

// scalingQuerier is an AllocationQuerier whose GPU cost is proportional to
// the queried window, and which counts ComputeAllocation calls.
type scalingQuerier struct {
	hourlyCost float64
	calls      int
	model      string
	namespace  string

	// usageScale, when set, scales the cost returned for the usage query of a
	// window, simulating utilization: the collector queries each window twice
	// (idle-shared allocation, then usage), so a repeat of the previous
	// window is the usage call.
	usageScale func(start, end time.Time) float64

	lastStart time.Time
	lastEnd   time.Time
	// windows records every (start, end) pair ComputeAllocation was called
	// with, in order, so tests can assert the sub-window boundaries.
	windows [][2]time.Time
}

func (s *scalingQuerier) ComputeAllocation(start, end time.Time) (*opencost.AllocationSet, error) {
	s.calls++
	s.windows = append(s.windows, [2]time.Time{start, end})
	cost := s.hourlyCost * end.Sub(start).Hours()
	if s.usageScale != nil && start.Equal(s.lastStart) && end.Equal(s.lastEnd) {
		cost *= s.usageScale(start, end)
	}
	s.lastStart, s.lastEnd = start, end
	as := opencost.NewAllocationSet(start, end)
	as.Set(&opencost.Allocation{
		Name:    s.model,
		GPUCost: cost,
		Properties: &opencost.AllocationProperties{
			Namespace: s.namespace,
			Labels:    opencost.AllocationLabels{"llm_d_ai_model": s.model},
		},
	})
	return as, nil
}

// windowedQuerier wraps MockMetricsQuerier with window-dependent token and
// dimension results: all traffic falls inside busyStart..busyEnd, and token
// counts are proportional to the window's overlap with that period. Windows
// that do not overlap the busy period see zero tokens (an idle engine).
type windowedQuerier struct {
	*source.MockMetricsQuerier
	busyStart   time.Time
	busyEnd     time.Time
	totalTokens float64
	model       string
	namespace   string
	tenantID    string
	promptCalls int
	dimCalls    int
	// cancelOnPrompt, when set, is invoked on the first prompt-token query,
	// cancelling the request context mid-loop.
	cancelOnPrompt context.CancelFunc
}

func (w *windowedQuerier) busyFractionOf(start, end time.Time) float64 {
	overlapStart := maxTime(start, w.busyStart)
	overlapEnd := minTime(end, w.busyEnd)
	if !overlapEnd.After(overlapStart) {
		return 0
	}
	return overlapEnd.Sub(overlapStart).Seconds() / w.busyEnd.Sub(w.busyStart).Seconds()
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func (w *windowedQuerier) QueryInferencePromptTokens(start, end time.Time) *source.Future[source.InferenceTokensResult] {
	w.promptCalls++
	if w.cancelOnPrompt != nil {
		w.cancelOnPrompt()
		w.cancelOnPrompt = nil
	}
	frac := w.busyFractionOf(start, end)
	return source.NewFutureFrom([]*source.InferenceTokensResult{
		{Values: map[string]float64{w.model + ":" + w.namespace: w.totalTokens * frac}},
	})
}

func (w *windowedQuerier) QueryInferenceGenerationTokens(start, end time.Time) *source.Future[source.InferenceTokensResult] {
	frac := w.busyFractionOf(start, end)
	return source.NewFutureFrom([]*source.InferenceTokensResult{
		{Values: map[string]float64{w.model + ":" + w.namespace: w.totalTokens * frac}},
	})
}

func (w *windowedQuerier) QueryInferenceDimensionTokens(start, end time.Time) *source.Future[source.InferenceDimensionResult] {
	w.dimCalls++
	frac := w.busyFractionOf(start, end)
	result := &source.InferenceDimensionResult{
		Values: map[source.InferenceDimensionKey]*source.InferenceDimensionTokens{},
	}
	if frac > 0 {
		result.Values[source.InferenceDimensionKey{
			Producer:     "default",
			TenantID:     w.tenantID,
			WorkloadID:   "w1",
			ServingModel: w.model,
			Namespace:    w.namespace,
		}] = &source.InferenceDimensionTokens{
			PromptTokens:     w.totalTokens * frac,
			CompletionTokens: w.totalTokens * frac,
		}
	}
	return source.NewFutureFrom([]*source.InferenceDimensionResult{result})
}

// newSubStepTestService builds an attribution-enabled QueryService over a
// windowed metrics querier and a scaling allocation querier. Traffic runs
// inside busyStart..busyEnd at $60/hour of engine cost; outside it the engine
// is idle but still billing (keep-alive).
func newSubStepTestService(t *testing.T, maxStep time.Duration) (*QueryService, *scalingQuerier, *windowedQuerier) {
	t.Helper()

	modelName := "llama-3-70b"
	namespace := "llm-prod"

	cfg := baseConfig()
	cfg.AttributionEnabled = true
	cfg.MaxAttributionStep = maxStep
	cfg.AllocationMode = AllocationModeMultiplier
	cfg.OutputTokenCostMultiplier = 2.0

	allocQ := &scalingQuerier{hourlyCost: 60.0, model: modelName, namespace: namespace}
	metricsQ := &windowedQuerier{
		MockMetricsQuerier: source.NewMockMetricsQuerier(),
		busyStart:          time.Date(2026, 12, 1, 17, 0, 0, 0, time.UTC),
		busyEnd:            time.Date(2026, 12, 1, 17, 30, 0, 0, time.UTC),
		totalTokens:        1000000,
		model:              modelName,
		namespace:          namespace,
		tenantID:           "tenant-a",
	}

	collector, err := NewCollector(cfg, allocQ, metricsQ)
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	return NewQueryService(collector, NewCalculator(cfg)), allocQ, metricsQ
}

// subStepWindow is the demo scenario timeline: traffic 17:00-17:30, engine
// kept alive through 18:00 at $60/hour ($30 per half hour).
func subStepWindow() (time.Time, time.Time) {
	start := time.Date(2026, 12, 1, 17, 0, 0, 0, time.UTC)
	return start, start.Add(time.Hour)
}

// tenantTotal queries aggregate=tenant_id over the given window on the
// allocation basis and returns the accumulated set.
func tenantTotal(t *testing.T, qs *QueryService, start, end time.Time) *InferenceCostSet {
	return tenantTotalBasis(t, qs, start, end, CostBasisAllocation)
}

// tenantTotalBasis is tenantTotal with an explicit cost basis.
func tenantTotalBasis(t *testing.T, qs *QueryService, start, end time.Time, basis CostBasis) *InferenceCostSet {
	t.Helper()
	req := &QueryRequest{
		Start:       start,
		End:         end,
		CostBasis:   basis,
		AggregateBy: []string{"tenant_id"},
		Step:        end.Sub(start),
	}
	setRange, err := qs.query(context.Background(), req)
	if err != nil {
		t.Fatalf("query error: %v", err)
	}
	// Finish the way the /total handler does: query() returns natural-keyed
	// sets so the netting can be keyed by model and namespace; the requested
	// aggregation is applied after the net.
	total := accumulate(setRange.InferenceCostSets)
	applyTokenOverageNet(total)
	if err := total.aggregate(req.AggregateBy); err != nil {
		t.Fatalf("aggregate error: %v", err)
	}
	return total
}

// TestApplyTokenOverageNet_AcrossAccumulationSteps covers the /total finishing
// sequence: the per-step sets keep their raw remainders and overages, so a
// request whose engine tokens landed in hour 1 and producer tokens in hour 2
// cancels when the steps are accumulated — the cancellation is not lost at the
// step boundary (the per-step /timeseries view legitimately shows the hour-1
// remainder alone).
func TestApplyTokenOverageNet_AcrossAccumulationSteps(t *testing.T) {
	win := opencost.NewClosedWindow(time.Now().Add(-2*time.Hour), time.Now())
	step1 := newInferenceCostSet(win)
	step1Rem := &InferenceCostResponse{
		Properties:   InferenceCostAPIProperties{ModelName: "gemma", Namespace: "llm-a", TenantID: "__unmetered__"},
		PromptTokens: 100, GenerationTokens: 10, TotalTokens: 110,
		TotalCost: 0.001, InputCost: 0.0008, OutputCost: 0.0002,
	}
	step1Tenant := &InferenceCostResponse{
		Properties:   InferenceCostAPIProperties{ModelName: "gemma", Namespace: "llm-a", TenantID: "acme-corp"},
		PromptTokens: 500, GenerationTokens: 50, TotalTokens: 550,
		TotalCost: 0.005, InputCost: 0.004, OutputCost: 0.001,
	}
	step1.InferenceCosts["gemma/llm-a/__unmetered__"] = step1Rem
	step1.InferenceCosts["gemma/llm-a/acme-corp"] = step1Tenant

	// step 2: the producer counters for the same request are scraped here —
	// over-attribution with no engine remainder of its own, and the clamp
	// recorded the deficit matching step 1's remainder cost
	step2 := newInferenceCostSet(win)
	step2Rem := &InferenceCostResponse{
		Properties:         InferenceCostAPIProperties{ModelName: "gemma", Namespace: "llm-a", TenantID: "__unmetered__"},
		promptTokenOverage: 100, generationTokenOverage: 10,
		clampDeficitIn: 0.0008, clampDeficitOut: 0.0002,
	}
	step2.InferenceCosts["gemma/llm-a/__unmetered__"] = step2Rem

	total := accumulate([]*InferenceCostSet{step1, step2})
	applyTokenOverageNet(total)

	rem := total.InferenceCosts["gemma/llm-a/__unmetered__"]
	if rem.PromptTokens != 0 || rem.GenerationTokens != 0 {
		t.Errorf("cross-step cancellation must net the remainder to 0, got prompt=%f gen=%f",
			rem.PromptTokens, rem.GenerationTokens)
	}
	if rem.InputCost != 0 || rem.OutputCost != 0 {
		t.Errorf("cross-step cancellation must move the remainder's cost, got in=%f out=%f",
			rem.InputCost, rem.OutputCost)
	}
	tenant := total.InferenceCosts["gemma/llm-a/acme-corp"]
	if math.Abs(tenant.InputCost-(0.004+0.0008)) > 1e-9 {
		t.Errorf("tenant must receive the cross-step cancelled cost, got in=%f", tenant.InputCost)
	}
}

// TestApplyTokenOverageNet_NoAttributedRowsKeepsCost covers the filter shape:
// when every attributed row of a deployment has been filtered out (e.g. a
// tenant_id:"__unmetered__" filter) the net still cancels the remainder's
// tokens, but its cost has no destination and must stay on the row — the cost
// was real and must not vanish from the response.
func TestApplyTokenOverageNet_NoAttributedRowsKeepsCost(t *testing.T) {
	win := opencost.NewClosedWindow(time.Now().Add(-time.Hour), time.Now())
	set := newInferenceCostSet(win)
	rem := &InferenceCostResponse{
		Properties:   InferenceCostAPIProperties{ModelName: "gemma", Namespace: "llm-a", TenantID: "__unmetered__"},
		PromptTokens: 100, GenerationTokens: 10, TotalTokens: 110,
		TotalCost: 0.001, InputCost: 0.0008, OutputCost: 0.0002,
		promptTokenOverage: 100, generationTokenOverage: 10,
	}
	set.InferenceCosts["gemma/llm-a/__unmetered__"] = rem

	applyTokenOverageNet(set)

	if rem.PromptTokens != 0 || rem.GenerationTokens != 0 {
		t.Errorf("tokens must still cancel, got prompt=%f gen=%f", rem.PromptTokens, rem.GenerationTokens)
	}
	if rem.InputCost != 0.0008 || rem.OutputCost != 0.0002 || rem.TotalCost != 0.001 {
		t.Errorf("cost with no destination must stay on the remainder, got in=%f out=%f total=%f",
			rem.InputCost, rem.OutputCost, rem.TotalCost)
	}
}

// TestFilterAfterNet_MatchesUnfilteredCost pins the ordering the handlers rely
// on: the Phase-1 filter runs after the overage net, so a tenant-filtered
// response reconciles the same rows the unfiltered one does. Filtering before
// the net dropped the remainder row (and the other tenants), so the filtered
// tenant kept the sub-window clamp's undercharge while the unfiltered response
// netted it away.
func TestFilterAfterNet_MatchesUnfilteredCost(t *testing.T) {
	win := opencost.NewClosedWindow(time.Now().Add(-time.Hour), time.Now())
	build := func() *InferenceCostSet {
		set := newInferenceCostSet(win)
		set.InferenceCosts["gemma/llm-a/tenant-a"] = &InferenceCostResponse{
			Properties:   InferenceCostAPIProperties{ModelName: "gemma", Namespace: "llm-a", TenantID: "tenant-a"},
			PromptTokens: 100, TotalTokens: 100, TotalCost: 1.0, InputCost: 1.0,
		}
		set.InferenceCosts["gemma/llm-a/tenant-b"] = &InferenceCostResponse{
			Properties:   InferenceCostAPIProperties{ModelName: "gemma", Namespace: "llm-a", TenantID: "tenant-b"},
			PromptTokens: 100, TotalTokens: 100, TotalCost: 1.0, InputCost: 1.0,
		}
		set.InferenceCosts["gemma/llm-a/__unmetered__"] = &InferenceCostResponse{
			Properties:   InferenceCostAPIProperties{ModelName: "gemma", Namespace: "llm-a", TenantID: "__unmetered__"},
			PromptTokens: 200, TotalTokens: 200, TotalCost: 2.0, InputCost: 2.0,
			promptTokenOverage: 200,
			clampDeficitIn:     2.0,
		}
		return set
	}

	// Unfiltered: the net moves the cancelled remainder cost to both tenants.
	unfiltered := build()
	applyTokenOverageNet(unfiltered)
	want := unfiltered.InferenceCosts["gemma/llm-a/tenant-a"].TotalCost
	if math.Abs(want-2.0) > 1e-9 {
		t.Fatalf("unfiltered tenant-a cost want 2.0 (its clamped $1 plus half the cancelled $2), got %f", want)
	}

	// The handler sequence with a tenant-a filter: net first, filter second.
	// The filtered tenant must see the same cost as in the unfiltered response.
	filtered := build()
	filterSpecs, _ := parseFilter(`tenant_id:"tenant-a"`)
	req := &QueryRequest{Filter: filterSpecs}
	applyTokenOverageNet(filtered)
	filterSet(filtered, req)
	got := filtered.InferenceCosts["gemma/llm-a/tenant-a"].TotalCost
	if math.Abs(got-want) > 1e-9 {
		t.Errorf("filtered tenant-a cost must equal the unfiltered cost %f, got %f", want, got)
	}
}

// TestAggregate_PodDistinctRowsSurviveMerges covers the property-preservation
// requirement of the natural merge keys: a workload that moves from pod-a to
// pod-b between steps must bill each pod its own cost under aggregate=pod, and
// a pod filter must find the new pod. With identity-only merge keys the rows
// collapsed and the first row's pod won, assigning the whole cost to pod-a.
func TestAggregate_PodDistinctRowsSurviveMerges(t *testing.T) {
	win := opencost.NewClosedWindow(time.Now().Add(-2*time.Hour), time.Now())

	// step 1: the tenant's row carries pod-a; step 2: the same identity on pod-b
	step1 := newInferenceCostSet(win)
	step1.InferenceCosts["s1"] = &InferenceCostResponse{
		Properties:   InferenceCostAPIProperties{ModelName: "gemma", Namespace: "llm-a", Pod: "pod-a", TenantID: "acme", WorkloadID: "rag"},
		PromptTokens: 100, TotalTokens: 100, TotalCost: 10.0, InputCost: 10.0,
	}
	step2 := newInferenceCostSet(win)
	step2.InferenceCosts["s2"] = &InferenceCostResponse{
		Properties:   InferenceCostAPIProperties{ModelName: "gemma", Namespace: "llm-a", Pod: "pod-b", TenantID: "acme", WorkloadID: "rag"},
		PromptTokens: 100, TotalTokens: 100, TotalCost: 20.0, InputCost: 20.0,
	}

	total := accumulate([]*InferenceCostSet{step1, step2})
	applyTokenOverageNet(total)
	if err := total.aggregate([]string{"pod"}); err != nil {
		t.Fatalf("aggregate error: %v", err)
	}

	podA, podB := total.InferenceCosts["pod-a"], total.InferenceCosts["pod-b"]
	if podA == nil || podB == nil {
		t.Fatalf("expected separate pod-a and pod-b rows, got keys %v", keysOf(total))
	}
	if math.Abs(podA.TotalCost-10.0) > 1e-9 {
		t.Errorf("pod-a cost want $10, got %f", podA.TotalCost)
	}
	if math.Abs(podB.TotalCost-20.0) > 1e-9 {
		t.Errorf("pod-b cost want $20, got %f", podB.TotalCost)
	}

	// a pod filter must find the pod the workload moved to
	filterSpecs, err := parseFilter(`pod:"pod-b"`)
	if err != nil {
		t.Fatalf("parseFilter: %v", err)
	}
	filtered := accumulate([]*InferenceCostSet{step1, step2})
	filterSet(filtered, &QueryRequest{Filter: filterSpecs})
	if len(filtered.InferenceCosts) != 1 {
		t.Fatalf("pod-b filter want exactly one row, got %v", keysOf(filtered))
	}
	for _, row := range filtered.InferenceCosts {
		if row.Properties.Pod != "pod-b" {
			t.Errorf("pod-b filter kept row with pod %q", row.Properties.Pod)
		}
	}
}

// TestFinishNaturalKey_HistoricalFormat pins the response format of a request
// with no aggregate: the historical "model:namespace[:tenant:workload:user]"
// colon-joined keys, with the surviving row's representative properties kept
// (not cleared, as an aggregation would). The internal merge keys carry the
// full property set; this finisher folds them back deterministically.
func TestFinishNaturalKey_HistoricalFormat(t *testing.T) {
	win := opencost.NewClosedWindow(time.Now().Add(-time.Hour), time.Now())
	set := newInferenceCostSet(win)
	// two property-distinct rows of the same identity: pod-a and pod-b
	set.InferenceCosts["k1"] = &InferenceCostResponse{
		Properties:   InferenceCostAPIProperties{ModelName: "gemma", Namespace: "llm-a", Pod: "pod-b", TenantID: "acme", WorkloadID: "rag"},
		PromptTokens: 100, TotalTokens: 100, TotalCost: 10.0, InputCost: 10.0,
	}
	set.InferenceCosts["k2"] = &InferenceCostResponse{
		Properties:   InferenceCostAPIProperties{ModelName: "gemma", Namespace: "llm-a", Pod: "pod-a", TenantID: "acme", WorkloadID: "rag"},
		PromptTokens: 100, TotalTokens: 100, TotalCost: 20.0, InputCost: 20.0,
	}
	// a tenant-less model row keeps the short key form
	set.InferenceCosts["k3"] = &InferenceCostResponse{
		Properties:   InferenceCostAPIProperties{ModelName: "llama", Namespace: "llm-prod"},
		PromptTokens: 50, TotalTokens: 50, TotalCost: 5.0, InputCost: 5.0,
	}

	finishNaturalKey(set)

	if len(set.InferenceCosts) != 2 {
		t.Fatalf("want one folded identity row and one model row, got %v", keysOf(set))
	}
	identity := set.InferenceCosts["gemma:llm-a:acme:rag:"]
	if identity == nil {
		t.Fatalf("want the historical colon-joined identity key, got %v", keysOf(set))
	}
	if identity.PromptTokens != 200 || identity.TotalCost != 30.0 {
		t.Errorf("folded row must sum, got tokens=%f cost=%f", identity.PromptTokens, identity.TotalCost)
	}
	if identity.Properties.Pod == "" {
		t.Errorf("representative properties must be kept, not cleared")
	}
	model := set.InferenceCosts["llama:llm-prod"]
	if model == nil {
		t.Fatalf("want the short model:namespace key form, got %v", keysOf(set))
	}
}

// TestQuery_AttributionSubSteps_NoRetroactiveGrowth is the end-to-end
// regression test for the smearing bug: tenant-a sends traffic for the first
// half hour, then the engine idles on keep-alive. The tenant's cost for the
// busy half hour must be identical whether the query covers only the busy
// period or the full hour including idle — extending the window must not
// retroactively grow earlier results — and the idle half hour must land in
// the idle row, not on the tenant.
func TestQuery_AttributionSubSteps_NoRetroactiveGrowth(t *testing.T) {
	qs, _, _ := newSubStepTestService(t, 30*time.Minute)
	start, end := subStepWindow()
	busyEnd := start.Add(30 * time.Minute)

	// Query only the busy half hour.
	busySet := tenantTotal(t, qs, start, busyEnd)
	busyTenant := busySet.InferenceCosts["tenant-a"]
	if busyTenant == nil {
		t.Fatalf("expected tenant-a row in busy-window query, got keys: %v", keysOf(busySet))
	}
	if math.Abs(busyTenant.TotalCost-30.0) > 1e-6 {
		t.Errorf("busy-window tenant-a cost want $30, got $%f", busyTenant.TotalCost)
	}

	// Query the full hour (traffic + keep-alive).
	fullSet := tenantTotal(t, qs, start, end)
	fullTenant := fullSet.InferenceCosts["tenant-a"]
	if fullTenant == nil {
		t.Fatalf("expected tenant-a row in full-window query, got keys: %v", keysOf(fullSet))
	}
	if math.Abs(fullTenant.TotalCost-30.0) > 1e-6 {
		t.Errorf("full-window tenant-a cost want $30 (no retroactive growth), got $%f", fullTenant.TotalCost)
	}

	// The idle half hour lands in the idle row.
	idle := fullSet.InferenceCosts[idleTenantSentinel]
	if idle == nil {
		t.Fatalf("expected __idle__ row in full-window query, got keys: %v", keysOf(fullSet))
	}
	if math.Abs(idle.TotalCost-30.0) > 1e-6 {
		t.Errorf("idle row cost want $30, got $%f", idle.TotalCost)
	}
	if idle.PromptTokens != 0 || idle.GenerationTokens != 0 {
		t.Errorf("idle row must carry no tokens, got prompt=%f gen=%f", idle.PromptTokens, idle.GenerationTokens)
	}

	// Reconciliation: tenant rows + idle = model-level total over the hour.
	modelReq := &QueryRequest{
		Start:       start,
		End:         end,
		CostBasis:   CostBasisAllocation,
		AggregateBy: []string{"model_name"},
		Step:        time.Hour,
	}
	modelRange, err := qs.query(context.Background(), modelReq)
	if err != nil {
		t.Fatalf("model query error: %v", err)
	}
	modelTotal := accumulate(modelRange.InferenceCostSets)
	var modelCost float64
	for _, resp := range modelTotal.InferenceCosts {
		modelCost += resp.TotalCost
	}
	if math.Abs(modelCost-60.0) > 1e-6 {
		t.Errorf("model-level total want $60, got $%f", modelCost)
	}
	var tenantSum float64
	for _, resp := range fullSet.InferenceCosts {
		tenantSum += resp.TotalCost
	}
	if math.Abs(tenantSum-modelCost) > 1e-6 {
		t.Errorf("sum over tenant_id ($%f) != model total ($%f)", tenantSum, modelCost)
	}
}

// TestQuery_AttributionSubSteps_AllocationQueriedPerSubWindow verifies the
// sub-stepping cost contract: each sub-window runs its own allocation-layer
// query (cost is not uniform in time, so whole-step costs cannot be scaled by
// duration), which means two ComputeAllocation calls per sub-step — the idle
// query and the usage query. The sub-step cap bounds the total.
func TestQuery_AttributionSubSteps_AllocationQueriedPerSubWindow(t *testing.T) {
	qs, allocQ, metricsQ := newSubStepTestService(t, 10*time.Minute)
	start, end := subStepWindow()

	set := tenantTotal(t, qs, start, end)
	if set == nil || len(set.InferenceCosts) == 0 {
		t.Fatal("expected non-empty result set")
	}

	// 1 hour at a 10-minute max sub-step = 6 sub-steps...
	if metricsQ.promptCalls != 6 {
		t.Errorf("prompt-token queries want 6 (one per sub-step), got %d", metricsQ.promptCalls)
	}
	if metricsQ.dimCalls != 6 {
		t.Errorf("dimension-token queries want 6 (one per sub-step), got %d", metricsQ.dimCalls)
	}
	// ...each with its own idle and usage allocation query: 6 x 2 = 12.
	if allocQ.calls != 12 {
		t.Errorf("ComputeAllocation calls want 12 (2 per sub-step), got %d", allocQ.calls)
	}
}

// TestQuery_NoAttributionDimensions_DoesNotSubStep verifies that model-level
// queries keep the single-pass path: no attribution dimensions means no
// sub-stepping and no extra metric queries.
// TestQuery_NoAttributionDimensions_SubStepsLikeAttribution verifies that
// model-only requests use the same sub-window decomposition as attribution
// requests. The allocation layer's window costs are not additive across
// arbitrary splits, so a model-level total only reconciles with the
// dimension rows of an attribution query over the same window when both are
// computed over the same sub-steps. What model-only requests keep skipping
// is the attribution-dimension token query, whose results they discard.
func TestQuery_NoAttributionDimensions_SubStepsLikeAttribution(t *testing.T) {
	qs, allocQ, metricsQ := newSubStepTestService(t, 5*time.Minute)
	start, end := subStepWindow()

	req := &QueryRequest{
		Start:       start,
		End:         end,
		CostBasis:   CostBasisAllocation,
		AggregateBy: []string{"model_name"},
		Step:        time.Hour,
	}
	setRange, err := qs.query(context.Background(), req)
	if err != nil {
		t.Fatalf("query error: %v", err)
	}
	if len(setRange.InferenceCostSets) != 1 {
		t.Errorf("expected 1 set, got %d", len(setRange.InferenceCostSets))
	}
	// 12 grid-aligned 5-minute sub-windows, each issuing its own metric query.
	if metricsQ.promptCalls != 12 {
		t.Errorf("prompt-token queries want 12 (one per sub-window), got %d", metricsQ.promptCalls)
	}
	// Model-only requests must not issue the attribution-dimension query at
	// all: its results are discarded and it is unbounded by the sub-step cap.
	if metricsQ.dimCalls != 0 {
		t.Errorf("dimension-token queries want 0 for a model-only request, got %d", metricsQ.dimCalls)
	}
	// Two allocation queries per sub-window (allocation and usage bases).
	if allocQ.calls != 24 {
		t.Errorf("ComputeAllocation calls want 24 (2 per sub-window), got %d", allocQ.calls)
	}
}

// TestComputeStepWindow_SubStepsOnResolutionGrid verifies that sub-step
// boundaries land on the clock grid of the sub-step duration rather than on
// offsets relative to the window start. The allocation layer's resolution
// buckets are clock-aligned, and its proration for windows straddling bucket
// boundaries drops the trailing partial bucket: sub-steps cut relative to
// the window start straddle buckets on both sides and undercount
// dramatically (a lab measurement returned ~16% of the aligned cost),
// which the integration tests caught as dimension rows failing to reconcile
// with model-level totals.
func TestComputeStepWindow_SubStepsOnResolutionGrid(t *testing.T) {
	qs, allocQ, _ := newSubStepTestService(t, 5*time.Minute)
	// Start mid-bucket: a window-relative grid would cut at 17:07:06,
	// 17:12:06, ...; the resolution grid cuts at 17:05:00, 17:10:00, ...
	start := time.Date(2026, 12, 1, 17, 2, 6, 0, time.UTC)
	end := start.Add(9*time.Minute + 30*time.Second) // 17:11:36

	req := &QueryRequest{
		Start:       start,
		End:         end,
		CostBasis:   CostBasisAllocation,
		AggregateBy: []string{"model_name", "tenant_id"},
		Step:        end.Sub(start),
	}
	if _, err := qs.query(context.Background(), req); err != nil {
		t.Fatalf("query error: %v", err)
	}

	b1 := time.Date(2026, 12, 1, 17, 5, 0, 0, time.UTC)
	b2 := time.Date(2026, 12, 1, 17, 10, 0, 0, time.UTC)
	want := [][2]time.Time{{start, b1}, {b1, b2}, {b2, end}}

	// Each sub-window issues two allocation queries (idle-shared allocation,
	// then usage) with identical windows; compare the deduplicated sequence.
	var got [][2]time.Time
	for _, w := range allocQ.windows {
		if len(got) == 0 || got[len(got)-1] != w {
			got = append(got, w)
		}
	}
	if len(got) != len(want) {
		t.Fatalf("sub-windows: want %v, got %v", want, got)
	}
	for i, w := range want {
		if got[i] != w {
			t.Errorf("sub-window %d: want [%s, %s], got [%s, %s]",
				i, w[0].Format(time.RFC3339), w[1].Format(time.RFC3339),
				got[i][0].Format(time.RFC3339), got[i][1].Format(time.RFC3339))
		}
	}
}

// keysOf returns the set's keys for failure messages.
func keysOf(set *InferenceCostSet) []string {
	keys := make([]string, 0, len(set.InferenceCosts))
	for k := range set.InferenceCosts {
		keys = append(keys, k)
	}
	return keys
}

// TestAttributionSubStep_BoundedForLongWindows verifies that very long steps
// enlarge the sub-step instead of producing an unbounded number of
// sub-windows.
func TestAttributionSubStep_BoundedForLongWindows(t *testing.T) {
	cfg := baseConfig()
	cfg.MaxAttributionStep = 5 * time.Minute
	qs := &QueryService{collector: &Collector{config: cfg}}

	// A short step keeps the configured sub-step.
	if got := qs.attributionSubStep(time.Hour); got != 5*time.Minute {
		t.Errorf("sub-step for 1h want 5m, got %s", got)
	}
	// A 30-day step at 5m would need 8640 sub-steps; the bound (2016) forces
	// the sub-step to enlarge to the smallest whole multiple of 5m that keeps
	// the count within the bound: ceil(8640/2016) = 5, so 25m (1728 sub-steps).
	// The multiple of the base keeps sub-step boundaries on the resolution
	// grid; a fractional enlargement (30d/2016 = 20m34.3s) would not.
	want := 25 * time.Minute
	if got := qs.attributionSubStep(30 * 24 * time.Hour); got != want {
		t.Errorf("sub-step for 30d want %s, got %s", want, got)
	}
	if n := (30 * 24 * time.Hour) / want; n > maxAttributionSubSteps {
		t.Errorf("30d at %s needs %d sub-steps, over the bound %d", want, n, maxAttributionSubSteps)
	}
	// A step shorter than the max is computed in one pass (sub-step == step).
	if got := qs.attributionSubStep(2 * time.Minute); got != 2*time.Minute {
		t.Errorf("sub-step for 2m want 2m, got %s", got)
	}
}

// TestAttributionSubStep_DefaultWhenUnset verifies the 5-minute default when
// the config leaves MaxAttributionStep unset (as baseConfig does).
func TestAttributionSubStep_DefaultWhenUnset(t *testing.T) {
	qs := &QueryService{collector: &Collector{config: baseConfig()}}
	if got := qs.attributionSubStep(time.Hour); got != defaultMaxAttributionStep {
		t.Errorf("sub-step want default %s, got %s", defaultMaxAttributionStep, got)
	}
}

// TestQuery_AttributionSubSteps_UsageBasisReconciles is the regression test
// for the whole-window cost scaling bug: with traffic in only half of the
// window, the usage cost is not uniform in time (it concentrates where the
// engine was busy), so scaling the step's whole-window usage by duration and
// then letting the calculator clear the idle sub-window's share made tenant
// usage totals stop reconciling with the model-level total. With per
// sub-window allocation queries, the busy sub-window carries the whole usage
// cost and the idle sub-window carries none, matching the model-level figure.
func TestQuery_AttributionSubSteps_UsageBasisReconciles(t *testing.T) {
	qs, allocQ, _ := newSubStepTestService(t, 30*time.Minute)
	start, end := subStepWindow()
	busyEnd := start.Add(30 * time.Minute)

	// Simulate utilization: the usage query for a window returns the cost
	// scaled by the window's overlap with the traffic period; the engine is
	// idle otherwise.
	allocQ.usageScale = func(s, e time.Time) float64 {
		overlapStart, overlapEnd := maxTime(s, start), minTime(e, busyEnd)
		if !overlapEnd.After(overlapStart) {
			return 0
		}
		return overlapEnd.Sub(overlapStart).Seconds() / e.Sub(s).Seconds()
	}

	// Model-level usage: $60/hour with 50% utilization (traffic half) = $30.
	modelReq := &QueryRequest{
		Start:       start,
		End:         end,
		CostBasis:   CostBasisUsage,
		AggregateBy: []string{"model_name"},
		Step:        time.Hour,
	}
	modelRange, err := qs.query(context.Background(), modelReq)
	if err != nil {
		t.Fatalf("model query error: %v", err)
	}
	var modelUsage float64
	for _, resp := range accumulate(modelRange.InferenceCostSets).InferenceCosts {
		modelUsage += resp.TotalCost
	}
	if math.Abs(modelUsage-30.0) > 1e-6 {
		t.Fatalf("model-level usage want $30, got $%f", modelUsage)
	}

	// Tenant-level usage must reconcile: the busy sub-window carries the
	// whole $30 of usage, the idle sub-window none.
	set := tenantTotalBasis(t, qs, start, end, CostBasisUsage)
	var tenantUsage float64
	for _, resp := range set.InferenceCosts {
		tenantUsage += resp.TotalCost
	}
	if math.Abs(tenantUsage-modelUsage) > 1e-6 {
		t.Errorf("usage basis: sum over tenant_id ($%f) != model total ($%f)", tenantUsage, modelUsage)
	}
}

// TestQuery_AttributionSubSteps_StopOnCancellation verifies the sub-step loop
// stops issuing allocation and metric queries once the request context is
// cancelled: a disconnected or timed-out client must not leave thousands of
// queries running.
func TestQuery_AttributionSubSteps_StopOnCancellation(t *testing.T) {
	qs, allocQ, metricsQ := newSubStepTestService(t, 10*time.Minute)
	start, end := subStepWindow()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Cancel during the first sub-step's metric collection.
	metricsQ.cancelOnPrompt = cancel

	req := &QueryRequest{
		Start:       start,
		End:         end,
		CostBasis:   CostBasisAllocation,
		AggregateBy: []string{"tenant_id"},
		Step:        time.Hour,
	}
	_, err := qs.query(ctx, req)
	if err == nil {
		t.Fatal("expected an error after the request was cancelled")
	}

	// The first sub-step ran (its metrics were being collected when the
	// cancellation fired); the remaining five must not start.
	if metricsQ.promptCalls != 1 {
		t.Errorf("prompt-token queries want 1 (loop must stop after cancellation), got %d", metricsQ.promptCalls)
	}
	if allocQ.calls > 4 { // at most the two allocation queries of the first two sub-steps
		t.Errorf("allocation queries continued after cancellation: %d calls", allocQ.calls)
	}
}

// TestQuery_AttributionSubSteps_PersistentUsageCostReconciles is the
// regression test for persistent usage costs: cost with no activity signal
// (PV billed by provisioned capacity, reserved GPUs without utilisation
// metrics) flows into the usage basis in token-less sub-windows too. The
// calculator used to zero usage in token-less sub-windows, so tenant totals
// fell below the model-level total. With the zeroing removed, the idle
// sub-window's usage lands in the __unmetered__ row and both views agree,
// while the tenant still pays only for the sub-window with traffic.
func TestQuery_AttributionSubSteps_PersistentUsageCostReconciles(t *testing.T) {
	qs, allocQ, _ := newSubStepTestService(t, 30*time.Minute)
	start, end := subStepWindow()

	// Persistent cost: the usage query returns the full cost for every
	// window regardless of traffic — no utilisation signal to scale it.
	allocQ.usageScale = func(_, _ time.Time) float64 { return 1.0 }

	// Model-level usage: $60/hour with no utilisation scaling = $60.
	modelReq := &QueryRequest{
		Start:       start,
		End:         end,
		CostBasis:   CostBasisUsage,
		AggregateBy: []string{"model_name"},
		Step:        time.Hour,
	}
	modelRange, err := qs.query(context.Background(), modelReq)
	if err != nil {
		t.Fatalf("model query error: %v", err)
	}
	var modelUsage float64
	for _, resp := range accumulate(modelRange.InferenceCostSets).InferenceCosts {
		modelUsage += resp.TotalCost
	}
	if math.Abs(modelUsage-60.0) > 1e-6 {
		t.Fatalf("model-level usage want $60, got $%f", modelUsage)
	}

	// Tenant-level usage: the busy sub-window's $30 is attributed to
	// tenant-a; the idle sub-window's $30 has no attributed tokens and must
	// land in __unmetered__ rather than vanish. Totals reconcile.
	set := tenantTotalBasis(t, qs, start, end, CostBasisUsage)
	tenant := set.InferenceCosts["tenant-a"]
	if tenant == nil {
		t.Fatalf("expected tenant-a row, got keys: %v", keysOf(set))
	}
	if math.Abs(tenant.TotalCost-30.0) > 1e-6 {
		t.Errorf("tenant-a usage want $30 (only the busy sub-window), got $%f", tenant.TotalCost)
	}
	unmetered := set.InferenceCosts["__unmetered__"]
	if unmetered == nil {
		t.Fatalf("expected __unmetered__ row carrying the idle sub-window's persistent usage, got keys: %v", keysOf(set))
	}
	if math.Abs(unmetered.TotalCost-30.0) > 1e-6 {
		t.Errorf("__unmetered__ usage want $30 (idle sub-window's persistent cost), got $%f", unmetered.TotalCost)
	}

	var total float64
	for _, resp := range set.InferenceCosts {
		total += resp.TotalCost
	}
	if math.Abs(total-modelUsage) > 1e-6 {
		t.Errorf("usage basis: sum over tenant_id ($%f) != model total ($%f)", total, modelUsage)
	}
}

// TestQueryService_AdminWithoutUserFlagCollapsesUsers verifies that admin
// authentication alone does not expose per-user rows: the response rows are
// merged across users unless the caller is admin AND the deployment opted in
// via INFERENCE_ATTRIBUTION_USER_AGGREGATION_ENABLED. An admin filtering by
// tenant with the flag disabled used to receive one row per user through the
// natural-key response, bypassing the user_id gate.
func TestQueryService_AdminWithoutUserFlagCollapsesUsers(t *testing.T) {
	t.Setenv("ADMIN_TOKEN", "secret-admin-token")

	modelName := "llama-3-70b"
	namespace := "llm-prod"

	cfg := baseConfig()
	cfg.AttributionEnabled = true
	cfg.MaxAttributionStep = time.Hour // single pass over the window

	as := opencost.NewAllocationSet(time.Now().Add(-time.Hour), time.Now())
	as.Set(&opencost.Allocation{
		Name:    modelName,
		GPUCost: 30.0,
		Properties: &opencost.AllocationProperties{
			Namespace: namespace,
			Labels:    opencost.AllocationLabels{"llm_d_ai_model": modelName},
		},
	})
	querier := &mockQuerier{set: as}

	metricsQuerier := source.NewMockMetricsQuerier()
	metricsQuerier.SetOverride(source.QueryInferencePromptTokens, []*source.InferenceTokensResult{
		{Values: map[string]float64{modelName + ":" + namespace: 1000000}},
	})
	metricsQuerier.SetOverride(source.QueryInferenceGenerationTokens, []*source.InferenceTokensResult{
		{Values: map[string]float64{modelName + ":" + namespace: 1000000}},
	})
	metricsQuerier.SetOverride(source.QueryInferenceDimensionTokens, []*source.InferenceDimensionResult{
		{
			Values: map[source.InferenceDimensionKey]*source.InferenceDimensionTokens{
				{Producer: "default", TenantID: "acme", WorkloadID: "w1", UserID: "alice", ServingModel: modelName, Namespace: namespace}: {
					PromptTokens:     500000,
					CompletionTokens: 500000,
				},
				{Producer: "default", TenantID: "acme", WorkloadID: "w1", UserID: "bob", ServingModel: modelName, Namespace: namespace}: {
					PromptTokens:     500000,
					CompletionTokens: 500000,
				},
			},
		},
	})

	collector, err := NewCollector(cfg, querier, metricsQuerier)
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	handler := NewQueryService(collector, NewCalculator(cfg)).GetInferenceCostTotalHandler()

	// Admin request filtered by tenant only — no user_id reference, so the
	// userDimensionGate does not reject it; the collapse must.
	requestUsers := func() map[string]bool {
		req, _ := http.NewRequest(http.MethodGet, "/inferenceCost/total?window=2024-01-01T00:00:00Z,2024-01-01T01:00:00Z&filter=tenant_id:acme", nil)
		req.Header.Set("Authorization", "Bearer secret-admin-token")
		rr := httptest.NewRecorder()
		handler(rr, req, nil)
		if rr.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", rr.Code, rr.Body.String())
		}
		var resp struct {
			Data struct {
				InferenceCosts map[string]struct {
					Properties struct {
						UserID string `json:"user_id"`
					} `json:"properties"`
				} `json:"inferenceCosts"`
			} `json:"data"`
		}
		if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshalling response: %v", err)
		}
		users := map[string]bool{}
		for _, ic := range resp.Data.InferenceCosts {
			if ic.Properties.UserID != "" {
				users[ic.Properties.UserID] = true
			}
		}
		return users
	}

	// Flag disabled: even an admin must get user-collapsed rows.
	t.Setenv("INFERENCE_ATTRIBUTION_USER_AGGREGATION_ENABLED", "false")
	if users := requestUsers(); len(users) != 0 {
		t.Errorf("admin with user aggregation disabled must not receive per-user rows, got users: %v", users)
	}

	// Flag enabled and admin: per-user rows are exposed.
	t.Setenv("INFERENCE_ATTRIBUTION_USER_AGGREGATION_ENABLED", "true")
	users := requestUsers()
	if !users["alice"] || !users["bob"] {
		t.Errorf("admin with user aggregation enabled must see per-user rows, got users: %v", users)
	}
}

// TestApplyTokenOverageNet reproduces the sub-window scrape-split artifact:
// a request whose producer counter and engine counter were scraped into
// different sub-windows leaves a token remainder on one sub-window's
// __unmetered__ row and an equal over-attribution on the next. After the
// merge the net must cancel them, restoring attributed + __unmetered__ =
// engine tokens for the whole window.
func TestApplyTokenOverageNet(t *testing.T) {
	win := opencost.NewClosedWindow(time.Now().Add(-time.Hour), time.Now())
	set := newInferenceCostSet(win)

	// Sub-window 1: the engine counter saw a request the producer counter had
	// not been scraped for yet -> remainder 136/8 with its cost.
	sub1 := &InferenceCostResponse{
		Properties:   InferenceCostAPIProperties{ModelName: "gemma", Namespace: "llm-a", TenantID: "__unmetered__"},
		PromptTokens: 136, GenerationTokens: 8, TotalTokens: 144,
		TotalCost: 0.001, InputCost: 0.0008, OutputCost: 0.0002,
	}
	// Sub-window 2: the producer counter scrape of the same request landed
	// here -> over-attribution 136/8, no remainder. Its rows were clamped by
	// exactly the cost sub-window 1's remainder carries, and the clamp
	// recorded that deficit.
	sub2 := &InferenceCostResponse{
		Properties:         InferenceCostAPIProperties{ModelName: "gemma", Namespace: "llm-a", TenantID: "__unmetered__"},
		promptTokenOverage: 136, generationTokenOverage: 8,
		clampDeficitIn: 0.0008, clampDeficitOut: 0.0002,
	}
	// The tenant row of the same deployment: it receives the cancelled
	// remainder's cost, prorated by token share (it is the only attributed row).
	tenant := &InferenceCostResponse{
		Properties:   InferenceCostAPIProperties{ModelName: "gemma", Namespace: "llm-a", TenantID: "acme-corp"},
		PromptTokens: 272, GenerationTokens: 16, TotalTokens: 288,
		TotalCost: 0.002, InputCost: 0.0016, OutputCost: 0.0004,
	}
	// A different model's genuine remainder: model gemma's overage must not
	// cancel it (the net is keyed by model and namespace).
	otherRem := &InferenceCostResponse{
		Properties:   InferenceCostAPIProperties{ModelName: "llama", Namespace: "llm-a", TenantID: "__unmetered__"},
		PromptTokens: 50, GenerationTokens: 5, TotalTokens: 55,
		TotalCost: 0.0005, InputCost: 0.0004, OutputCost: 0.0001,
	}

	// mergeSets merges same-key responses with addResponse, exactly as
	// computeStepWindow does across sub-windows.
	set.InferenceCosts["gemma/llm-a/__unmetered__"] = sub1
	addResponse(sub1, sub2)
	set.InferenceCosts["gemma/llm-a/acme-corp"] = tenant
	set.InferenceCosts["llama/llm-a/__unmetered__"] = otherRem

	applyTokenOverageNet(set)

	rem := set.InferenceCosts["gemma/llm-a/__unmetered__"]
	if rem.PromptTokens != 0 || rem.GenerationTokens != 0 || rem.TotalTokens != 0 {
		t.Errorf("remainder tokens must cancel to 0, got prompt=%f gen=%f total=%f",
			rem.PromptTokens, rem.GenerationTokens, rem.TotalTokens)
	}
	if rem.promptTokenOverage != 0 || rem.generationTokenOverage != 0 {
		t.Errorf("overage fields must be cleared, got prompt=%f gen=%f",
			rem.promptTokenOverage, rem.generationTokenOverage)
	}
	if rem.InputCost != 0 || rem.OutputCost != 0 || rem.TotalCost != 0 {
		t.Errorf("fully cancelled remainder must give up its cost, got in=%f out=%f total=%f",
			rem.InputCost, rem.OutputCost, rem.TotalCost)
	}
	if rem.InputCostPerMillionTokens != 0 {
		t.Errorf("input rate must be 0 with zero prompt tokens, got %f", rem.InputCostPerMillionTokens)
	}

	// The cancelled cost moved to the same deployment's tenant row.
	if math.Abs(tenant.InputCost-(0.0016+0.0008)) > 1e-9 ||
		math.Abs(tenant.OutputCost-(0.0004+0.0002)) > 1e-9 {
		t.Errorf("tenant must receive the cancelled remainder's cost, got in=%f out=%f",
			tenant.InputCost, tenant.OutputCost)
	}
	if !tenant.Properties.Approximate {
		t.Errorf("a row that received redistributed cost must be marked approximate")
	}
	if tenant.PromptTokens != 272 || tenant.GenerationTokens != 16 {
		t.Errorf("tenant tokens must be untouched, got prompt=%f gen=%f",
			tenant.PromptTokens, tenant.GenerationTokens)
	}

	// The other model's remainder is untouched.
	if otherRem.PromptTokens != 50 || otherRem.TotalCost != 0.0005 {
		t.Errorf("a different deployment's remainder must not be netted, got prompt=%f cost=%f",
			otherRem.PromptTokens, otherRem.TotalCost)
	}

	// A partial overage with NO clamp deficit: the tokens net but no cost
	// moves — over-attribution without a clamp (directional skew under the
	// total) must not redistribute cost it never took.
	set2 := newInferenceCostSet(win)
	part := &InferenceCostResponse{
		Properties:   InferenceCostAPIProperties{ModelName: "gemma", Namespace: "llm-a", TenantID: "__unmetered__"},
		PromptTokens: 200, GenerationTokens: 20, TotalTokens: 220,
		TotalCost: 0.002, InputCost: 0.0016, OutputCost: 0.0004,
		promptTokenOverage: 50, generationTokenOverage: 5,
	}
	otherTenant := &InferenceCostResponse{
		Properties:   InferenceCostAPIProperties{ModelName: "gemma", Namespace: "llm-a", TenantID: "acme-corp"},
		PromptTokens: 200, GenerationTokens: 20, TotalTokens: 220,
		TotalCost: 0.002, InputCost: 0.0016, OutputCost: 0.0004,
	}
	set2.InferenceCosts["gemma/llm-a/__unmetered__"] = part
	set2.InferenceCosts["gemma/llm-a/acme-corp"] = otherTenant
	applyTokenOverageNet(set2)
	if part.PromptTokens != 150 || part.GenerationTokens != 15 || part.TotalTokens != 165 {
		t.Errorf("partial overage want 150/15/165, got %f/%f/%f",
			part.PromptTokens, part.GenerationTokens, part.TotalTokens)
	}
	if part.InputCost != 0.0016 || part.OutputCost != 0.0004 || part.TotalCost != 0.002 {
		t.Errorf("no clamp deficit: cost must not move, got in=%f out=%f", part.InputCost, part.OutputCost)
	}
	if otherTenant.InputCost != 0.0016 || otherTenant.Properties.Approximate {
		t.Errorf("no clamp deficit: the tenant must be untouched and unmarked, got in=%f approximate=%v",
			otherTenant.InputCost, otherTenant.Properties.Approximate)
	}

	// The same shape WITH a recorded deficit: exactly the deficit moves,
	// prorated by token share, and the receiving row is marked approximate.
	set3 := newInferenceCostSet(win)
	part3 := &InferenceCostResponse{
		Properties:   InferenceCostAPIProperties{ModelName: "gemma", Namespace: "llm-a", TenantID: "__unmetered__"},
		PromptTokens: 200, GenerationTokens: 20, TotalTokens: 220,
		TotalCost: 0.002, InputCost: 0.0016, OutputCost: 0.0004,
		promptTokenOverage: 50, generationTokenOverage: 5,
		clampDeficitIn: 0.0008, clampDeficitOut: 0.0002,
	}
	tenant3 := &InferenceCostResponse{
		Properties:   InferenceCostAPIProperties{ModelName: "gemma", Namespace: "llm-a", TenantID: "acme-corp"},
		PromptTokens: 200, GenerationTokens: 20, TotalTokens: 220,
		TotalCost: 0.002, InputCost: 0.0016, OutputCost: 0.0004,
	}
	set3.InferenceCosts["gemma/llm-a/__unmetered__"] = part3
	set3.InferenceCosts["gemma/llm-a/acme-corp"] = tenant3
	applyTokenOverageNet(set3)
	// the move is bounded by the cancelled tokens' share of the remainder's
	// cost: 50 of the 200 pre-cancel prompt tokens -> a quarter of the input
	// cost, and never more than the recorded deficit
	wantMoveIn := math.Min(0.0008, 0.0016*50.0/200.0)
	wantMoveOut := math.Min(0.0002, 0.0004*5.0/20.0)
	if math.Abs(part3.InputCost-(0.0016-wantMoveIn)) > 1e-9 || math.Abs(part3.OutputCost-(0.0004-wantMoveOut)) > 1e-9 {
		t.Errorf("bounded deficit move want (%f, %f) kept, got in=%f out=%f",
			0.0016-wantMoveIn, 0.0004-wantMoveOut, part3.InputCost, part3.OutputCost)
	}
	if math.Abs(tenant3.InputCost-(0.0016+wantMoveIn)) > 1e-9 || !tenant3.Properties.Approximate {
		t.Errorf("tenant must receive the bounded deficit and be marked approximate, got in=%f approximate=%v",
			tenant3.InputCost, tenant3.Properties.Approximate)
	}

	// The over-drain shape the review caught: a deficit as large as the
	// whole remainder's cost must not take the uncancelled tokens' cost —
	// only the cancelled share moves.
	set4 := newInferenceCostSet(win)
	big := &InferenceCostResponse{
		Properties:   InferenceCostAPIProperties{ModelName: "gemma", Namespace: "llm-a", TenantID: "__unmetered__"},
		PromptTokens: 200, GenerationTokens: 0, TotalTokens: 200,
		TotalCost: 0.0016, InputCost: 0.0016,
		promptTokenOverage: 50,
		clampDeficitIn:     0.0016,
	}
	bigTenant := &InferenceCostResponse{
		Properties:   InferenceCostAPIProperties{ModelName: "gemma", Namespace: "llm-a", TenantID: "acme-corp"},
		PromptTokens: 200, GenerationTokens: 0, TotalTokens: 200,
		TotalCost: 0.002, InputCost: 0.002,
	}
	set4.InferenceCosts["gemma/llm-a/__unmetered__"] = big
	set4.InferenceCosts["gemma/llm-a/acme-corp"] = bigTenant
	applyTokenOverageNet(set4)
	// 50 of 200 pre-cancel tokens: a quarter of the remainder's input cost
	if math.Abs(big.InputCost-0.0016*0.75) > 1e-9 {
		t.Errorf("uncancelled tokens must keep their cost: want 0.0012, got %f", big.InputCost)
	}
	if math.Abs(bigTenant.InputCost-(0.002+0.0004)) > 1e-9 {
		t.Errorf("tenant must receive only the cancelled share, got %f", bigTenant.InputCost)
	}
}

// TestCheckAdminAuthorized_CaseInsensitiveScheme pins the RFC 9110 behavior:
// the Bearer scheme is matched case-insensitively, like the core admin
// authenticator, while the token comparison stays exact.
func TestCheckAdminAuthorized_CaseInsensitiveScheme(t *testing.T) {
	t.Setenv("ADMIN_TOKEN", "sekret")
	cases := []struct {
		header string
		want   bool
	}{
		{"Bearer sekret", true},
		{"bearer sekret", true},
		{"BEARER sekret", true},
		{"BeArEr sekret", true},
		{"bearer wrong", false},
		{"Bearer  sekret", false}, // double space: the token is " sekret"
		{"Basic sekret", false},
		{"", false},
	}
	for _, c := range cases {
		r, _ := http.NewRequest(http.MethodGet, "/inferenceCost/total", nil)
		if c.header != "" {
			r.Header.Set("Authorization", c.header)
		}
		if got := checkAdminAuthorized(r); got != c.want {
			t.Errorf("checkAdminAuthorized(%q) = %v, want %v", c.header, got, c.want)
		}
	}
}

// TestUserDimensionGate_UnsetTokenReturns503 pins the documented contract:
// an unset ADMIN_TOKEN is a server-side misconfiguration the caller cannot
// fix by authenticating, so the gate answers 503, not 403.
func TestUserDimensionGate_UnsetTokenReturns503(t *testing.T) {
	t.Setenv("ADMIN_TOKEN", "")
	t.Setenv("INFERENCE_ATTRIBUTION_USER_AGGREGATION_ENABLED", "true")
	req := &QueryRequest{AggregateBy: []string{"user_id"}}

	gateErr, denied := userDimensionGate(req, false)
	if !denied {
		t.Fatal("gate must deny a non-admin user_id request")
	}
	if gateErr.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("unset ADMIN_TOKEN: status = %d, want 503", gateErr.StatusCode)
	}

	t.Setenv("ADMIN_TOKEN", "sekret")
	gateErr, denied = userDimensionGate(req, false)
	if !denied || gateErr.StatusCode != http.StatusForbidden {
		t.Errorf("set ADMIN_TOKEN, non-admin: denied=%v status=%d, want 403", denied, gateErr.StatusCode)
	}
}

// TestHandlers_SetNoStoreCacheHeaders pins the cache reasoning: with user
// aggregation enabled an admin's response carries user identities while the
// same URL returns collapsed rows without credentials, so a private browser
// cache must not be able to reuse the privileged answer. Both handlers set
// the headers before the body is written, on every outcome they produce.
func TestHandlers_SetNoStoreCacheHeaders(t *testing.T) {
	qs := &QueryService{collector: nil, calculator: nil}
	req, _ := http.NewRequest(http.MethodGet, "/inferenceCost/total?window=2024-01-01T00:00:00Z,2024-01-02T00:00:00Z", nil)

	for name, handler := range map[string]func(http.ResponseWriter, *http.Request, httprouter.Params){
		"total":      qs.GetInferenceCostTotalHandler(),
		"timeseries": qs.GetInferenceCostTimeseriesHandler(),
	} {
		rr := httptest.NewRecorder()
		handler(rr, req, nil)
		if got := rr.Header().Get("Cache-Control"); got != "no-store" {
			t.Errorf("%s handler: Cache-Control = %q, want no-store", name, got)
		}
		if got := rr.Header().Get("Pragma"); got != "no-cache" {
			t.Errorf("%s handler: Pragma = %q, want no-cache", name, got)
		}
	}
}
