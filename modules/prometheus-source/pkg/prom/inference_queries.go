package prom

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/opencost/opencost/core/pkg/attribution"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/util"
	"github.com/opencost/opencost/modules/prometheus-source/pkg/env"
)

// QueryInferencePromptTokens implements MetricsQuerier.QueryInferencePromptTokens
func (pds *PrometheusMetricsQuerier) QueryInferencePromptTokens(start, end time.Time) *source.Future[source.InferenceTokensResult] {
	ctx := pds.promContexts.NewNamedContext(ClusterContextName)

	// Create a channel for the async result
	resultsChan := make(source.QueryResultsChan, 1)

	// Execute query asynchronously
	go func() {
		values, err := queryCounterDelta(ctx, "vllm:prompt_tokens_total", start, end)
		if err != nil {
			resultsChan <- &source.QueryResults{Error: err}
			return
		}

		// Convert map to QueryResults format
		results := mapToQueryResults(values)
		resultsChan <- &source.QueryResults{Results: results}
	}()

	return source.NewFuture(decodeInferenceTokensResult, resultsChan)
}

// QueryInferenceGenerationTokens implements MetricsQuerier.QueryInferenceGenerationTokens
func (pds *PrometheusMetricsQuerier) QueryInferenceGenerationTokens(start, end time.Time) *source.Future[source.InferenceTokensResult] {
	ctx := pds.promContexts.NewNamedContext(ClusterContextName)

	resultsChan := make(source.QueryResultsChan, 1)

	go func() {
		values, err := queryCounterDelta(ctx, "vllm:generation_tokens_total", start, end)
		if err != nil {
			resultsChan <- &source.QueryResults{Error: err}
			return
		}

		results := mapToQueryResults(values)
		resultsChan <- &source.QueryResults{Results: results}
	}()

	return source.NewFuture(decodeInferenceTokensResult, resultsChan)
}

// QueryInferenceInputProcessingTime implements MetricsQuerier.QueryInferenceInputProcessingTime
func (pds *PrometheusMetricsQuerier) QueryInferenceInputProcessingTime(start, end time.Time) *source.Future[source.InferenceProcessingTimeResult] {
	ctx := pds.promContexts.NewNamedContext(ClusterContextName)

	resultsChan := make(source.QueryResultsChan, 1)

	go func() {
		values, err := queryCounterDelta(ctx, "vllm:request_prefill_time_seconds_sum", start, end)
		if err != nil {
			resultsChan <- &source.QueryResults{Error: err}
			return
		}

		results := mapToQueryResults(values)
		resultsChan <- &source.QueryResults{Results: results}
	}()

	return source.NewFuture(decodeInferenceProcessingTimeResult, resultsChan)
}

// QueryInferenceOutputProcessingTime implements MetricsQuerier.QueryInferenceOutputProcessingTime
func (pds *PrometheusMetricsQuerier) QueryInferenceOutputProcessingTime(start, end time.Time) *source.Future[source.InferenceProcessingTimeResult] {
	ctx := pds.promContexts.NewNamedContext(ClusterContextName)

	resultsChan := make(source.QueryResultsChan, 1)

	go func() {
		// DECODE-phase seconds. NOT request_time_per_output_token_seconds_sum, which
		// sums per-request mean seconds-per-token rather than a duration.
		values, err := queryCounterDelta(ctx, "vllm:request_decode_time_seconds_sum", start, end)
		if err != nil {
			resultsChan <- &source.QueryResults{Error: err}
			return
		}

		results := mapToQueryResults(values)
		resultsChan <- &source.QueryResults{Results: results}
	}()

	return source.NewFuture(decodeInferenceProcessingTimeResult, resultsChan)
}

// QueryInferenceActiveTime implements MetricsQuerier.QueryInferenceActiveTime
func (pds *PrometheusMetricsQuerier) QueryInferenceActiveTime(start, end time.Time) *source.Future[source.InferenceProcessingTimeResult] {
	ctx := pds.promContexts.NewNamedContext(ClusterContextName)

	resultsChan := make(source.QueryResultsChan, 1)

	go func() {
		values, err := queryActiveTime(ctx, start, end)
		if err != nil {
			resultsChan <- &source.QueryResults{Error: err}
			return
		}

		results := mapToQueryResults(values)
		resultsChan <- &source.QueryResults{Results: results}
	}()

	return source.NewFuture(decodeInferenceProcessingTimeResult, resultsChan)
}

// QueryInferenceCachedTokens implements MetricsQuerier.QueryInferenceCachedTokens
func (pds *PrometheusMetricsQuerier) QueryInferenceCachedTokens(start, end time.Time) *source.Future[source.InferenceTokensResult] {
	ctx := pds.promContexts.NewNamedContext(ClusterContextName)

	resultsChan := make(source.QueryResultsChan, 1)

	go func() {
		values, err := queryCounterDelta(ctx, "vllm:prefix_cache_hits_total", start, end)
		if err != nil {
			resultsChan <- &source.QueryResults{Error: err}
			return
		}

		results := mapToQueryResults(values)
		resultsChan <- &source.QueryResults{Results: results}
	}()

	return source.NewFuture(decodeInferenceTokensResult, resultsChan)
}

// QueryInferenceCacheConfig implements MetricsQuerier.QueryInferenceCacheConfig
func (pds *PrometheusMetricsQuerier) QueryInferenceCacheConfig(t time.Time) *source.Future[source.InferenceCacheConfigResult] {
	ctx := pds.promContexts.NewNamedContext(ClusterContextName)

	resultsChan := make(source.QueryResultsChan, 1)

	go func() {
		configs, err := queryCacheConfigs(ctx, t)
		if err != nil {
			resultsChan <- &source.QueryResults{Error: err}
			return
		}

		results := cacheConfigMapToQueryResults(configs)
		resultsChan <- &source.QueryResults{Results: results}
	}()

	return source.NewFuture(decodeInferenceCacheConfigResult, resultsChan)
}

// QueryInferenceDimensionTokens implements MetricsQuerier.QueryInferenceDimensionTokens
func (pds *PrometheusMetricsQuerier) QueryInferenceDimensionTokens(start, end time.Time) *source.Future[source.InferenceDimensionResult] {
	if !env.IsInferenceAttributionEnabled() {
		return source.NewFutureFrom([]*source.InferenceDimensionResult{{
			Values: make(map[source.InferenceDimensionKey]*source.InferenceDimensionTokens),
		}})
	}

	mappings, err := loadProducerMappings()
	if err != nil || len(mappings) == 0 {
		if err != nil {
			log.Errorf("InferenceCost: failed to load attribution configuration: %v", err)
		}
		return source.NewFutureFrom([]*source.InferenceDimensionResult{{
			Values: make(map[source.InferenceDimensionKey]*source.InferenceDimensionTokens),
		}})
	}

	ctx := pds.promContexts.NewNamedContext(ClusterContextName)
	resultsChan := make(source.QueryResultsChan, 1)

	go func() {
		values := make(map[source.InferenceDimensionKey]*source.InferenceDimensionTokens)

		for _, mapping := range mappings {
			if mapping.InputTokensSeries != "" {
				if err := queryDimensionSeries(ctx, mapping, mapping.InputTokensSeries, start, end, true, false, values); err != nil {
					log.Warnf("InferenceCost: query input tokens series %s failed for producer %s: %v", mapping.InputTokensSeries, mapping.Name, err)
				}
			}
			if mapping.OutputTokensSeries != "" {
				if err := queryDimensionSeries(ctx, mapping, mapping.OutputTokensSeries, start, end, false, false, values); err != nil {
					log.Warnf("InferenceCost: query output tokens series %s failed for producer %s: %v", mapping.OutputTokensSeries, mapping.Name, err)
				}
			}
			if mapping.InputTokensEstimatedSeries != "" {
				if err := queryDimensionSeries(ctx, mapping, mapping.InputTokensEstimatedSeries, start, end, true, true, values); err != nil {
					log.Warnf("InferenceCost: query estimated input tokens series %s failed for producer %s: %v", mapping.InputTokensEstimatedSeries, mapping.Name, err)
				}
			}
			if mapping.OutputTokensEstimatedSeries != "" {
				if err := queryDimensionSeries(ctx, mapping, mapping.OutputTokensEstimatedSeries, start, end, false, true, values); err != nil {
					log.Warnf("InferenceCost: query estimated output tokens series %s failed for producer %s: %v", mapping.OutputTokensEstimatedSeries, mapping.Name, err)
				}
			}
		}

		results := dimensionMapToQueryResults(values)
		resultsChan <- &source.QueryResults{Results: results}
	}()

	return source.NewFuture(source.DecodeInferenceDimensionResult, resultsChan)
}

// loadProducerMappings returns the attribution producer mappings: from the
// config file (memoized on its modification time — this runs per attribution
// sub-window, so re-reading the file per call would cost hundreds of reads
// and parses per long query), or from the environment when no file is set.
// The mapping types and file format are shared with the inference-cost
// collector via core/pkg/attribution, so the two cannot diverge.
func loadProducerMappings() ([]*attribution.ProducerMapping, error) {
	configPath := env.GetInferenceAttributionConfigPath()
	if configPath != "" {
		return attribution.LoadFileCached(configPath)
	}

	inputSeries := env.GetInferenceAttributionInputTokensSeries()
	outputSeries := env.GetInferenceAttributionOutputTokensSeries()
	inputEstSeries := env.GetInferenceAttributionInputTokensEstimatedSeries()
	outputEstSeries := env.GetInferenceAttributionOutputTokensEstimatedSeries()
	// A producer configured with only estimated-token series is valid: the
	// estimated series are queried and counted in the attribution totals, so
	// all four series must be checked before concluding nothing is configured.
	if inputSeries == "" && outputSeries == "" && inputEstSeries == "" && outputEstSeries == "" {
		return nil, nil
	}

	mapping := &attribution.ProducerMapping{
		Name:                        "default",
		InputTokensSeries:           inputSeries,
		OutputTokensSeries:          outputSeries,
		InputTokensEstimatedSeries:  inputEstSeries,
		OutputTokensEstimatedSeries: outputEstSeries,
		TenantLabel:                 env.GetInferenceAttributionTenantLabel(),
		WorkloadLabel:               env.GetInferenceAttributionWorkloadLabel(),
		UserLabel:                   env.GetInferenceAttributionUserLabel(),
		ModelLabel:                  env.GetInferenceAttributionModelLabel(),
		NamespaceLabel:              env.GetInferenceAttributionNamespaceLabel(),
		IdentitySentinel:            env.GetInferenceAttributionIdentitySentinel(),
		UserSentinel:                env.GetInferenceAttributionUserSentinel(),
	}
	attribution.ApplyDefaults(mapping)
	return []*attribution.ProducerMapping{mapping}, nil
}

// seriesIdentity returns a stable identifier for a Prometheus series built from
// all of its labels except the metric name. The metric name may or may not be
// kept by the query depending on the Prometheus version, so it is excluded.
// Each label name and value is quoted so that separators inside values cannot
// make two different label sets produce the same identity.
func seriesIdentity(metric map[string]interface{}) string {
	parts := make([]string, 0, len(metric))
	for k, v := range metric {
		if k == "__name__" {
			continue
		}
		parts = append(parts, fmt.Sprintf("%q=%q", k, fmt.Sprintf("%v", v)))
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

// counterIncrease returns the increase of a counter across the ordered samples,
// starting from the baseline value. Every drop between consecutive samples is
// a counter reset, after which the new sample value is the post-reset
// activity, so resets in the middle of the window are not lost.
func counterIncrease(baseline float64, samples []*util.Vector) float64 {
	prev := baseline
	total := 0.0
	for _, s := range samples {
		if s.Value >= prev {
			total += s.Value - prev
		} else {
			total += s.Value
		}
		prev = s.Value
	}
	return total
}

// maxRawSampleChunkSeconds bounds the raw-sample range query in
// queryDimensionSeriesDeltas. The reset-aware delta needs every sample in the
// window, but a single query over a long window downloads an unbounded number
// of samples — a 30-day window at a 15s scrape is ~173k samples per series
// per counter. Windows longer than the chunk are walked in consecutive
// chunks, accumulating the increase and carrying each series' last sample
// value into the next chunk as its baseline, so reset-awareness is preserved
// with bounded memory. A var (not a const) so tests can shrink it.
var maxRawSampleChunkSeconds int64 = 6 * 3600

// defaultInferenceBaselineLookback is the lookback of the second baseline query
// in queryDimensionSeriesDeltas when OpenCostPrometheusConfig.
// InferenceBaselineLookback is unset. That query runs only for series with no
// sample in the start-of-window lookback: finding one within the lookback gives
// the series' real pre-window value; finding none means the series was created
// inside the window. It must exceed the longest gap between exports of a live
// counter.
const defaultInferenceBaselineLookback = 24 * time.Hour

// baselineLookbackSeconds returns the configured tier-2 baseline lookback.
func (c *OpenCostPrometheusConfig) baselineLookbackSeconds() int64 {
	if c.InferenceBaselineLookback > 0 {
		return int64(c.InferenceBaselineLookback / time.Second)
	}
	return int64(defaultInferenceBaselineLookback / time.Second)
}

// queryDimensionSeriesDeltas returns, for every series of a counter, the exact
// increase between start and end together with the series' labels.
//
// It deliberately does not use increase(metric[Ns]). increase() extrapolates
// the samples inside the window to the whole window, so a window holding only
// a couple of scrapes overstates a single step in the counter by up to
// window/scrape-interval (2x for a 60s window and a 30s scrape). Instead the
// raw samples in the window are fetched and the increase is summed between
// consecutive samples, starting from last_over_time at the window start, so the
// result is exact and counter resets anywhere in the window are accounted for.
// Long windows are fetched in chunks of at most maxRawSampleChunkSeconds (see
// there for why), accumulating per series across chunks.
//
// The delta is taken per series, before any grouping, so a counter reset on one
// replica does not corrupt the others. A series with no sample at the start of
// the window is resolved by a second, longer baseline query (see
// OpenCostPrometheusConfig.InferenceBaselineLookback, default 24h): its
// pre-window value if it existed, else 0.
// clusterScopedMetric returns the metric selector scoped to this cluster's
// series when a cluster filter is configured (CURRENT_CLUSTER_ID_FILTER_
// ENABLED). The inference queries build dimension identities from the series
// labels without the cluster label, so against a shared Prometheus endpoint
// an unscoped selector would merge other clusters' traffic into this
// cluster's tenant costs.
func clusterScopedMetric(ctx *Context, metric string) string {
	if f := ctx.config.ClusterFilter; f != "" {
		return metric + "{" + f + "}"
	}
	return metric
}

func queryDimensionSeriesDeltas(ctx *Context, metric string, start, end time.Time) ([]*source.QueryResult, []float64, error) {
	effectiveEnd := end
	if now := time.Now(); end.After(now) {
		effectiveEnd = now
	}
	startUnix := start.Unix()
	endUnix := effectiveEnd.Unix()

	// The span is derived from the pinned integer endpoints, NOT by
	// truncating the fractional duration: the chunk ranges below tile
	// (startUnix, endUnix] exactly, so an increment scraped near a
	// fractional boundary — a now-clamped window end, or a sub-step enlarged
	// by the long-window cap to a fractional duration — cannot fall between
	// the two independent truncations. With a truncated duration (say 59 for
	// 59.9 elapsed seconds between .9 and .8 fractional endpoints) the walk
	// stopped a full second short of endUnix and the last increment was
	// lost. Windows whose pinned endpoints coincide span less than a second
	// and carry no computable delta.
	windowSeconds := endUnix - startUnix
	if windowSeconds < 1 {
		return []*source.QueryResult{}, []float64{}, nil
	}

	// Baseline at the window start: the series' last sample before the window
	// opens lies within one scrape interval of the start, so the lookback is
	// sized to the window duration — the same assumption the chunked sample
	// queries make (a scrape interval longer than the window leaves the window
	// without samples anyway, so no delta can be computed for it either way).
	// A stale sample found by the wider lookback is the correct baseline for a
	// monotonic counter: a series with no in-window samples is excluded by the
	// chunk queries, and a reset between the baseline and the window is
	// handled by counterIncrease.
	startLookbackSeconds := windowSeconds
	if startLookbackSeconds < minBoundaryLookbackSeconds {
		startLookbackSeconds = minBoundaryLookbackSeconds
	}
	startQuery := fmt.Sprintf("last_over_time(%s[%ds] @ %d)", clusterScopedMetric(ctx, metric), startLookbackSeconds, startUnix)
	rawStart, _, err := ctx.query(startQuery, effectiveEnd)
	if err != nil {
		return nil, nil, fmt.Errorf("start-of-window query for %s: %w", metric, err)
	}
	startResults := NewQueryResults(startQuery, rawStart, source.ClusterKeyWithDefaults(ctx.config.ClusterLabel))
	if startResults.Error != nil {
		return nil, nil, startResults.Error
	}

	startValues := make(map[string]float64, len(startResults.Results))
	for _, r := range startResults.Results {
		if len(r.Values) == 0 {
			continue
		}
		startValues[seriesIdentity(r.Metric)] = r.Values[0].Value
	}

	// Raw samples inside the window, in bounded chunks, so a series that was
	// active earlier in the window but is idle at its end is still found and
	// resets are visible — without downloading an unbounded number of samples
	// for long windows. Chunk boundaries are derived from the integer window
	// span so sub-second drift between start/end time.Time values cannot
	// spawn a degenerate trailing chunk.
	chunkSeconds := windowSeconds
	if chunkSeconds > maxRawSampleChunkSeconds {
		chunkSeconds = maxRawSampleChunkSeconds
	}

	// seriesState accumulates one series' increase across chunks: prev is the
	// last observed sample value (the baseline before the first chunk), and
	// result keeps the labels of the first chunk that observed the series.
	// A series with no tier-1 baseline is seeded with its first in-window
	// sample first, so total holds only the increase between in-window
	// samples; the boundary term (first - real baseline) is added once the
	// tier-2 baseline resolves it after the walk.
	type seriesState struct {
		result      *source.QueryResult
		prev        float64
		total       float64
		needsBase   bool
		firstSample float64
	}
	states := make(map[string]*seriesState)

	for offset := int64(0); offset < windowSeconds; {
		chunkDur := chunkSeconds
		if remaining := windowSeconds - offset; remaining < chunkDur {
			chunkDur = remaining
		}
		if chunkDur < 1 {
			chunkDur = 1
		}
		chunkStart := start.Add(time.Duration(offset) * time.Second)
		chunkEnd := chunkStart.Add(time.Duration(chunkDur) * time.Second)

		chunkQuery := fmt.Sprintf("%s[%ds] @ %d", clusterScopedMetric(ctx, metric), chunkDur, chunkEnd.Unix())
		rawChunk, _, err := ctx.query(chunkQuery, chunkEnd)
		if err != nil {
			return nil, nil, fmt.Errorf("window query for %s: %w", metric, err)
		}
		chunkResults := NewQueryResults(chunkQuery, rawChunk, source.ClusterKeyWithDefaults(ctx.config.ClusterLabel))
		if chunkResults.Error != nil {
			return nil, nil, chunkResults.Error
		}

		for _, r := range chunkResults.Results {
			if len(r.Values) == 0 {
				continue
			}
			id := seriesIdentity(r.Metric)
			st, ok := states[id]
			if !ok {
				baseline, hasBaseline := startValues[id]
				st = &seriesState{result: r, prev: baseline}
				if !hasBaseline {
					// No sample inside the start lookback. Seed with the first
					// in-window sample; the real pre-window value (if the
					// series existed at all) is resolved by the tier-2 query.
					st.needsBase = true
					st.firstSample = r.Values[0].Value
					st.prev = st.firstSample
				}
				states[id] = st
			}
			st.total += counterIncrease(st.prev, r.Values)
			st.prev = r.Values[len(r.Values)-1].Value
		}
		offset += chunkDur
	}

	// Tier-2 baseline, only for series that had none in the start lookback
	// (typically a handful of new identities). A longer lookback answers
	// directly whether the series existed before the window and at what
	// value, instead of guessing from in-window samples:
	//   found     -> its real pre-window value is the baseline;
	//   not found -> the series was created inside the window (producers keep
	//                exporting a counter once it exists), so the baseline is 0
	//                and its first sample is in-window activity.
	// The boundary term follows counterIncrease: a first sample below the
	// baseline is a reset, so the post-reset value counts.
	var missing []string
	for id, st := range states {
		if st.needsBase {
			missing = append(missing, id)
		}
	}
	if len(missing) > 0 {
		lookback := ctx.config.baselineLookbackSeconds()
		if lookback < startLookbackSeconds {
			lookback = startLookbackSeconds
		}
		tier2Query := fmt.Sprintf("last_over_time(%s[%ds] @ %d)", clusterScopedMetric(ctx, metric), lookback, startUnix)
		rawTier2, _, err := ctx.query(tier2Query, effectiveEnd)
		if err != nil {
			return nil, nil, fmt.Errorf("tier-2 baseline query for %s: %w", metric, err)
		}
		tier2Results := NewQueryResults(tier2Query, rawTier2, source.ClusterKeyWithDefaults(ctx.config.ClusterLabel))
		if tier2Results.Error != nil {
			return nil, nil, tier2Results.Error
		}
		tier2Values := make(map[string]float64, len(tier2Results.Results))
		for _, r := range tier2Results.Results {
			if len(r.Values) == 0 {
				continue
			}
			tier2Values[seriesIdentity(r.Metric)] = r.Values[0].Value
		}
		for _, id := range missing {
			st := states[id]
			if b, found := tier2Values[id]; found && st.firstSample >= b {
				st.total += st.firstSample - b
			} else {
				st.total += st.firstSample
			}
		}
	}

	series := make([]*source.QueryResult, 0, len(states))
	deltas := make([]float64, 0, len(states))
	for _, st := range states {
		series = append(series, st.result)
		deltas = append(deltas, st.total)
	}
	return series, deltas, nil
}

func queryDimensionSeries(
	ctx *Context,
	mapping *attribution.ProducerMapping,
	metric string,
	start, end time.Time,
	isInput bool,
	isEstimated bool,
	values map[source.InferenceDimensionKey]*source.InferenceDimensionTokens,
) error {
	if metric == "" {
		return nil
	}
	series, deltas, err := queryDimensionSeriesDeltas(ctx, metric, start, end)
	if err != nil {
		return fmt.Errorf("dimension query for %s: %w", metric, err)
	}

	for i, result := range series {
		tenantID, _ := result.GetString(mapping.TenantLabel)
		var workloadID string
		if mapping.WorkloadLabel != "" {
			workloadID, _ = result.GetString(mapping.WorkloadLabel)
		}
		var userID string
		if mapping.UserLabel != "" {
			userID, _ = result.GetString(mapping.UserLabel)
		}
		servingModel, _ := result.GetString(mapping.ModelLabel)
		namespace, _ := result.GetString(mapping.NamespaceLabel)

		delta := deltas[i]

		// A series that exists but did not increase during the window
		// represents no traffic in it. Producer registries keep exporting
		// idle identities' counters at their last value — a monotonic
		// counter that stops increasing is still live — so zero-delta
		// series are routine in every window, not exceptional. Creating an
		// entry for one would emit a zero-token dimension row for every
		// identity that ever sent traffic, in every query window for as
		// long as its series is exported. Skip instead: an entry is created
		// only when a series actually moved. An identity whose input series
		// is flat but whose output series moved still gets its entry, from
		// the output series' own call into this function.
		if delta == 0 {
			continue
		}

		key := source.InferenceDimensionKey{
			Producer:     mapping.Name,
			UserID:       userID,
			TenantID:     tenantID,
			WorkloadID:   workloadID,
			ServingModel: servingModel,
			Namespace:    namespace,
		}

		entry, ok := values[key]
		if !ok {
			entry = &source.InferenceDimensionTokens{}
			values[key] = entry
		}

		// Estimated tokens are a separate series from exact tokens, so they are
		// added to the totals as well as to the estimated subtotals (which are
		// subsets of the totals).
		if isInput {
			entry.PromptTokens += delta
			if isEstimated {
				entry.EstimatedPromptTokens += delta
			}
		} else {
			entry.CompletionTokens += delta
			if isEstimated {
				entry.EstimatedCompletionTokens += delta
			}
		}
	}
	return nil
}

func dimensionMapToQueryResults(values map[source.InferenceDimensionKey]*source.InferenceDimensionTokens) []*source.QueryResult {
	results := make([]*source.QueryResult, 0, len(values))
	for key, tokens := range values {
		metric := map[string]any{
			"producer":                    key.Producer,
			"user_id":                     key.UserID,
			"tenant_id":                   key.TenantID,
			"workload_id":                 key.WorkloadID,
			"serving_model":               key.ServingModel,
			"namespace":                   key.Namespace,
			"prompt_tokens":               tokens.PromptTokens,
			"completion_tokens":           tokens.CompletionTokens,
			"estimated_prompt_tokens":     tokens.EstimatedPromptTokens,
			"estimated_completion_tokens": tokens.EstimatedCompletionTokens,
		}
		result := source.NewQueryResult(
			metric,
			[]*util.Vector{{Value: tokens.PromptTokens + tokens.CompletionTokens}},
			nil,
		)
		results = append(results, result)
	}
	return results
}

// Decoder functions

func decodeInferenceTokensResult(result *source.QueryResult) *source.InferenceTokensResult {
	key, _ := result.GetString("key")
	value := result.Values[0].Value

	return &source.InferenceTokensResult{
		Values: map[string]float64{key: value},
	}
}

func decodeInferenceProcessingTimeResult(result *source.QueryResult) *source.InferenceProcessingTimeResult {
	key, _ := result.GetString("key")
	value := result.Values[0].Value

	return &source.InferenceProcessingTimeResult{
		Values: map[string]float64{key: value},
	}
}

func decodeInferenceCacheConfigResult(result *source.QueryResult) *source.InferenceCacheConfigResult {
	key, _ := result.GetString("key")
	enabled := result.Values[0].Value > 0

	return &source.InferenceCacheConfigResult{
		Configs: map[string]*source.InferenceCacheConfig{
			key: {PrefixCachingEnabled: enabled},
		},
	}
}

// Helper functions

// mapToQueryResults converts a map[string]float64 to []*QueryResult
func mapToQueryResults(values map[string]float64) []*source.QueryResult {
	results := make([]*source.QueryResult, 0, len(values))
	for key, value := range values {
		result := source.NewQueryResult(
			map[string]any{"key": key},
			[]*util.Vector{{Value: value}},
			nil,
		)
		results = append(results, result)
	}
	return results
}

// cacheConfigMapToQueryResults converts a map[string]*InferenceCacheConfig to []*QueryResult
func cacheConfigMapToQueryResults(configs map[string]*source.InferenceCacheConfig) []*source.QueryResult {
	results := make([]*source.QueryResult, 0, len(configs))
	for key, config := range configs {
		value := 0.0
		if config.PrefixCachingEnabled {
			value = 1.0
		}
		result := source.NewQueryResult(
			map[string]any{"key": key},
			[]*util.Vector{{Value: value}},
			nil,
		)
		results = append(results, result)
	}
	return results
}

// minBoundaryLookbackSeconds is the floor for the start-of-window baseline
// lookback in the counter-delta queries. The lookback is otherwise sized to
// the window duration, so any scrape interval the window itself can observe
// also finds its baseline; the floor keeps short windows from querying an
// uselessly narrow range.
const minBoundaryLookbackSeconds = 120

// queryCounterDelta returns the net increase of a monotonic counter metric
// over [start, end] per (model_name, namespace).
//
// It delegates to queryDimensionSeriesDeltas, which fetches the raw samples
// inside the window plus each series' pre-window baseline and walks them with
// counterIncrease. Sampling only the two boundary values (as an earlier
// version did) loses resets that happen between the boundaries: 100 → 180 →
// 0 → 300 yields 200 instead of the correct 380, inflating per-token rates.
// The per-series walk also keeps a reset or replica churn on one series from
// corrupting the others' deltas before they are summed by model and
// namespace here.
//
// It deliberately does not use increase(metric[Ns]). increase() extrapolates
// the samples inside the window to the whole window, so a window holding only
// a couple of scrapes overstates a single step in the counter by up to
// window/scrape-interval (2x for a 60s window and a 30s scrape).
func queryCounterDelta(ctx *Context, metric string, start, end time.Time) (map[string]float64, error) {
	series, deltas, err := queryDimensionSeriesDeltas(ctx, metric, start, end)
	if err != nil {
		return nil, fmt.Errorf("counter delta for %s: %w", metric, err)
	}

	out := make(map[string]float64, len(series))
	for i, result := range series {
		modelName, err := result.GetString("model_name")
		if err != nil || modelName == "" {
			continue
		}
		namespace, err := result.GetString("namespace")
		if err != nil || namespace == "" {
			namespace = "unknown"
		}
		out[modelNamespaceKey(modelName, namespace)] += deltas[i]
	}
	return out, nil
}

// queryActiveTime queries engine active time in seconds from running request gauges.
// It computes avg_over_time((vllm:num_requests_running > 0)[window]) * windowSeconds,
// yielding the actual wall-clock seconds the engine was active (duty cycle).
func queryActiveTime(ctx *Context, start, end time.Time) (map[string]float64, error) {
	effectiveEnd := end
	if now := time.Now(); end.After(now) {
		effectiveEnd = now
	}
	startUnix := start.Unix()
	endUnix := effectiveEnd.Unix()
	windowSeconds := endUnix - startUnix
	if windowSeconds < 1 {
		return map[string]float64{}, nil
	}

	query := fmt.Sprintf(`
		avg by (model_name, namespace) (
			avg_over_time((%s > bool 0)[%ds:] @ %d)
		) * %d
	`, clusterScopedMetric(ctx, "vllm:num_requests_running"), windowSeconds, endUnix, windowSeconds)

	raw, _, err := ctx.query(query, effectiveEnd)
	if err != nil {
		return nil, err
	}

	results := NewQueryResults(query, raw, source.ClusterKeyWithDefaults(ctx.config.ClusterLabel))
	if results.Error != nil {
		return nil, results.Error
	}

	out := make(map[string]float64)
	for _, result := range results.Results {
		if len(result.Values) == 0 {
			continue
		}
		val := result.Values[0].Value
		if val <= 0 {
			continue
		}
		modelName, err := result.GetString("model_name")
		if err != nil || modelName == "" {
			continue
		}
		namespace, err := result.GetString("namespace")
		if err != nil || namespace == "" {
			namespace = "unknown"
		}
		key := modelNamespaceKey(modelName, namespace)
		out[key] += val
	}
	return out, nil
}

// queryCacheConfigs queries vllm:cache_config_info joined with token metrics
// to get enable_prefix_caching per (model_name, namespace).
// When the join produces no results for a model that has token data, a warning
// is emitted to aid diagnosis of pod-label mismatches.
func queryCacheConfigs(ctx *Context, t time.Time) (map[string]*source.InferenceCacheConfig, error) {
	// Join cache_config_info (has enable_prefix_caching label) with
	// prompt_tokens_total (has model_name) using namespace+pod as the join key.
	// Both sides are scoped to this cluster's series: the join key carries no
	// cluster label, so against a shared Prometheus endpoint an unscoped join
	// would match another cluster's pods with the same namespace and name.
	query := fmt.Sprintf(`
		max by (model_name, namespace, enable_prefix_caching) (
			sum by (model_name, namespace, pod) (%s)
			* on (namespace, pod) group_left(enable_prefix_caching)
			max by (namespace, pod, enable_prefix_caching) (%s)
		)
	`, clusterScopedMetric(ctx, "vllm:prompt_tokens_total"), clusterScopedMetric(ctx, "vllm:cache_config_info"))

	raw, _, err := ctx.query(query, t)
	if err != nil {
		return nil, err
	}

	results := NewQueryResults(query, raw, source.ClusterKeyWithDefaults(ctx.config.ClusterLabel))
	if results.Error != nil {
		return nil, results.Error
	}

	out := make(map[string]*source.InferenceCacheConfig)
	for _, result := range results.Results {
		modelName, err := result.GetString("model_name")
		if err != nil || modelName == "" {
			continue
		}
		namespace, err := result.GetString("namespace")
		if err != nil || namespace == "" {
			namespace = "unknown"
		}
		enablePrefixCaching, err := result.GetString("enable_prefix_caching")
		if err != nil {
			continue
		}
		prefixCachingEnabled := strings.EqualFold(enablePrefixCaching, "true")
		key := modelNamespaceKey(modelName, namespace)
		out[key] = &source.InferenceCacheConfig{PrefixCachingEnabled: prefixCachingEnabled}
	}

	// Check for models that have token data but no cache config — likely a join
	// failure due to pod-label mismatch between cache_config_info and prompt_tokens_total.
	// Only run the diagnostic query when the join produced nothing; skip it on the happy path.
	if len(out) == 0 {
		rawQuery := fmt.Sprintf("max by (namespace) (%s)", clusterScopedMetric(ctx, "vllm:cache_config_info"))
		rawResult, _, rawErr := ctx.query(rawQuery, t)
		if rawErr == nil {
			diagResults := NewQueryResults(rawQuery, rawResult, source.ClusterKeyWithDefaults(ctx.config.ClusterLabel))
			if diagResults.Error == nil && len(diagResults.Results) > 0 {
				log.Warnf("InferenceCost: vllm:cache_config_info exists in Prometheus but the join with " +
					"vllm:prompt_tokens_total produced no results — likely a pod-label mismatch between " +
					"the two metrics (check that both carry matching 'namespace' and 'pod' labels). " +
					"prefix_caching_off detection will be disabled; allocation method will be 'compute_time'.")
			}
		}
	}

	return out, nil
}

func modelNamespaceKey(modelName, namespace string) string {
	return modelName + ":" + namespace
}

// Made with Bob
