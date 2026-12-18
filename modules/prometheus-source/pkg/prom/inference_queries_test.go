package prom

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// recordingPromClient captures the PromQL of every query it is asked to run and
// returns an empty-but-valid Prometheus response, so query construction can be
// asserted without a Prometheus server.
type recordingPromClient struct {
	mu      sync.Mutex
	queries []string
}

func (c *recordingPromClient) URL(ep string, args map[string]string) *url.URL {
	return &url.URL{Scheme: "http", Host: "localhost:9090", Path: ep}
}

func (c *recordingPromClient) Do(_ context.Context, req *http.Request) (*http.Response, []byte, error) {
	if req != nil && req.URL != nil {
		if q := req.URL.Query().Get("query"); q != "" {
			c.mu.Lock()
			c.queries = append(c.queries, q)
			c.mu.Unlock()
		}
	}

	body := []byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`)
	return &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(bytes.NewReader(body)),
	}, body, nil
}

func (c *recordingPromClient) recorded() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.queries...)
}

func newRecordingQuerier() (*PrometheusMetricsQuerier, *recordingPromClient) {
	client := &recordingPromClient{}
	cfg := &OpenCostPrometheusConfig{ClusterLabel: "cluster_id"}
	return newPrometheusMetricsQuerier(cfg, client, NewContextFactory(client, cfg)), client
}

// TestQueryInferenceDimensionTokens_ClusterFilterScopesSelectors verifies
// that every selector queryDimensionSeriesDeltas issues is scoped to this
// cluster's series when a cluster filter is configured
// (CURRENT_CLUSTER_ID_FILTER_ENABLED against a shared Prometheus endpoint).
// The dimension identities are built from the series labels without the
// cluster label, so an unscoped selector would merge other clusters'
// traffic into this cluster's tenant costs.
// TestQueryInferenceCacheConfig_ClusterFilterScopesSelectors verifies the
// cache-config join (and its diagnostic fallback) is scoped to this cluster's
// series too: the join key is (namespace, pod) without a cluster label, so an
// unscoped join against a shared Prometheus endpoint could adopt another
// cluster's prefix-caching setting for the same model and namespace.
func TestQueryInferenceCacheConfig_ClusterFilterScopesSelectors(t *testing.T) {
	client := &recordingPromClient{}
	cfg := &OpenCostPrometheusConfig{
		ClusterLabel:  "cluster_id",
		ClusterFilter: `cluster_id="my-cluster"`,
	}
	querier := newPrometheusMetricsQuerier(cfg, client, NewContextFactory(client, cfg))

	if _, err := querier.QueryInferenceCacheConfig(time.Now()).Await(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	queries := client.recorded()
	if len(queries) == 0 {
		t.Fatal("no queries recorded")
	}
	for _, q := range queries {
		if !strings.Contains(q, `cluster_id="my-cluster"`) {
			t.Errorf("query not scoped to this cluster: %s", q)
		}
	}
}

func TestQueryInferenceDimensionTokens_ClusterFilterScopesSelectors(t *testing.T) {
	t.Setenv("INFERENCE_ATTRIBUTION_ENABLED", "true")
	t.Setenv("INFERENCE_ATTRIBUTION_CONFIG_PATH", "")
	t.Setenv("INFERENCE_ATTRIBUTION_INPUT_TOKENS_SERIES", "litellm_input_tokens_metric_total")
	t.Setenv("INFERENCE_ATTRIBUTION_OUTPUT_TOKENS_SERIES", "litellm_output_tokens_metric_total")

	client := &recordingPromClient{}
	cfg := &OpenCostPrometheusConfig{
		ClusterLabel:  "cluster_id",
		ClusterFilter: `cluster_id="my-cluster"`,
	}
	querier := newPrometheusMetricsQuerier(cfg, client, NewContextFactory(client, cfg))

	start := time.Now().Add(-60 * time.Second)
	end := time.Now()
	if _, err := querier.QueryInferenceDimensionTokens(start, end).Await(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	queries := client.recorded()
	if len(queries) == 0 {
		t.Fatal("no queries recorded")
	}
	for _, q := range queries {
		if !strings.Contains(q, `litellm_input_tokens_metric_total{cluster_id="my-cluster"}`) &&
			!strings.Contains(q, `litellm_output_tokens_metric_total{cluster_id="my-cluster"}`) {
			t.Errorf("query not scoped to this cluster: %s", q)
		}
	}
}

// TestQueryInferenceProcessingTime_MetricSelection pins the vLLM metric each
// processing-time query reads.
//
// Regression test for #4146: the output query used
// vllm:request_time_per_output_token_seconds_sum, whose _sum is a sum of
// per-request mean seconds-per-token rather than a DECODE duration, which
// inverted the compute-time cost split. The calculator tests take
// InputProcessingTime/OutputProcessingTime as given, so only an assertion at the
// query layer catches a reverted metric name.
func TestQueryInferenceProcessingTime_MetricSelection(t *testing.T) {
	start := time.Now().Add(-time.Hour)
	end := time.Now()

	tests := []struct {
		name     string
		run      func(*PrometheusMetricsQuerier) error
		want     string
		rejected string
	}{
		{
			name: "input uses prefill time",
			run: func(q *PrometheusMetricsQuerier) error {
				_, err := q.QueryInferenceInputProcessingTime(start, end).Await()
				return err
			},
			want: "vllm:request_prefill_time_seconds_sum",
		},
		{
			name: "output uses decode time, not time-per-output-token",
			run: func(q *PrometheusMetricsQuerier) error {
				_, err := q.QueryInferenceOutputProcessingTime(start, end).Await()
				return err
			},
			want:     "vllm:request_decode_time_seconds_sum",
			rejected: "vllm:request_time_per_output_token_seconds_sum",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			querier, client := newRecordingQuerier()

			if err := tc.run(querier); err != nil {
				t.Fatalf("query returned error: %v", err)
			}

			queries := client.recorded()

			// queryCounterDelta issues one query pinned to the start of the window and
			// one pinned to the end; both must read the same metric.
			if len(queries) != 2 {
				t.Fatalf("expected 2 boundary queries, got %d: %v", len(queries), queries)
			}

			for i, q := range queries {
				if !strings.Contains(q, tc.want) {
					t.Errorf("boundary query %d does not read %s: %s", i, tc.want, q)
				}
				if tc.rejected != "" && strings.Contains(q, tc.rejected) {
					t.Errorf("boundary query %d reads %s, which is seconds-per-token rather than a duration: %s",
						i, tc.rejected, q)
				}
			}
		})
	}
}

// TestQueryInferenceProcessingTime_DeltaPerSeries asserts both processing-time
// queries take their samples per series with no PromQL aggregation, so a
// counter reset or replica churn on one series cannot corrupt the others'
// deltas. The (model_name, namespace) grouping the collector keys on happens
// in code and is covered by the queryCounterDelta data tests below. The
// query shapes are the dimension path's: a bare raw-sample window selector
// for the in-window samples and a last_over_time baseline query pinned to the
// window start.
func TestQueryInferenceProcessingTime_DeltaPerSeries(t *testing.T) {
	start := time.Now().Add(-time.Hour)
	end := time.Now()

	querier, client := newRecordingQuerier()

	if _, err := querier.QueryInferenceInputProcessingTime(start, end).Await(); err != nil {
		t.Fatalf("input query returned error: %v", err)
	}
	if _, err := querier.QueryInferenceOutputProcessingTime(start, end).Await(); err != nil {
		t.Fatalf("output query returned error: %v", err)
	}

	queries := client.recorded()
	if len(queries) != 4 {
		t.Fatalf("expected 4 boundary queries across both metrics, got %d", len(queries))
	}

	for _, metric := range []string{"vllm:request_prefill_time_seconds_sum", "vllm:request_decode_time_seconds_sum"} {
		var ends, starts int
		for _, q := range queries {
			if !strings.Contains(q, metric+"[") {
				continue
			}
			if strings.HasPrefix(q, "last_over_time(") {
				starts++
			} else {
				ends++
			}
		}
		if ends != 1 || starts != 1 {
			t.Errorf("metric %s: expected 1 raw window and 1 start baseline query, got %d and %d: %v", metric, ends, starts, queries)
		}
	}

	for i, q := range queries {
		if strings.Contains(q, "sum by") {
			t.Errorf("query %d aggregates in PromQL; the delta must be taken per series: %s", i, q)
		}
		if strings.Contains(q, "increase(") || strings.Contains(q, "rate(") {
			t.Errorf("query %d extrapolates with increase/rate: %s", i, q)
		}
	}
}

func TestQueryInferenceActiveTime_MetricSelection(t *testing.T) {
	start := time.Now().Add(-time.Hour)
	end := time.Now()

	querier, client := newRecordingQuerier()

	if _, err := querier.QueryInferenceActiveTime(start, end).Await(); err != nil {
		t.Fatalf("active time query returned error: %v", err)
	}

	queries := client.recorded()
	if len(queries) != 1 {
		t.Fatalf("expected 1 instant query for active time, got %d: %v", len(queries), queries)
	}

	if !strings.Contains(queries[0], "vllm:num_requests_running") {
		t.Errorf("active time query does not read vllm:num_requests_running: %s", queries[0])
	}
	if !strings.Contains(queries[0], "> bool 0") {
		t.Errorf("active time query does not use boolean comparison '> bool 0': %s", queries[0])
	}
	if !strings.Contains(queries[0], "avg_over_time") {
		t.Errorf("active time query does not use avg_over_time: %s", queries[0])
	}
}

func TestQueryInferenceDimensionTokens_Disabled(t *testing.T) {
	t.Setenv("INFERENCE_ATTRIBUTION_ENABLED", "false")
	querier, client := newRecordingQuerier()

	start := time.Now().Add(-time.Hour)
	end := time.Now()

	res, err := querier.QueryInferenceDimensionTokens(start, end).Await()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(res) == 0 || len(res[0].Values) != 0 {
		t.Fatalf("expected empty values when disabled, got %+v", res)
	}
	if len(client.recorded()) != 0 {
		t.Errorf("expected no queries when attribution is disabled, got %v", client.recorded())
	}
}

func TestQueryInferenceDimensionTokens_PromQLGeneration(t *testing.T) {
	t.Setenv("INFERENCE_ATTRIBUTION_ENABLED", "true")
	t.Setenv("INFERENCE_ATTRIBUTION_CONFIG_PATH", "")
	t.Setenv("INFERENCE_ATTRIBUTION_INPUT_TOKENS_SERIES", "custom_input_tokens_total")
	t.Setenv("INFERENCE_ATTRIBUTION_OUTPUT_TOKENS_SERIES", "custom_output_tokens_total")
	t.Setenv("INFERENCE_ATTRIBUTION_INPUT_TOKENS_ESTIMATED_SERIES", "custom_est_input_tokens_total")
	t.Setenv("INFERENCE_ATTRIBUTION_OUTPUT_TOKENS_ESTIMATED_SERIES", "custom_est_output_tokens_total")
	t.Setenv("INFERENCE_ATTRIBUTION_TENANT_LABEL", "team")
	t.Setenv("INFERENCE_ATTRIBUTION_WORKLOAD_LABEL", "app")
	t.Setenv("INFERENCE_ATTRIBUTION_USER_LABEL", "caller")
	t.Setenv("INFERENCE_ATTRIBUTION_MODEL_LABEL", "model_id")
	t.Setenv("INFERENCE_ATTRIBUTION_NAMESPACE_LABEL", "k8s_namespace")

	querier, client := newRecordingQuerier()

	start := time.Now().Add(-60 * time.Second)
	end := time.Now()

	_, err := querier.QueryInferenceDimensionTokens(start, end).Await()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Each of the 4 series (input, output, est input, est output) needs a
	// raw-sample window query and a start-of-window query.
	queries := client.recorded()
	if len(queries) != 8 {
		t.Fatalf("expected 8 queries (end + start for each of 4 series), got %d: %v", len(queries), queries)
	}

	for _, metric := range []string{"custom_input_tokens_total", "custom_output_tokens_total", "custom_est_input_tokens_total", "custom_est_output_tokens_total"} {
		var ends, starts int
		for _, q := range queries {
			if !strings.Contains(q, metric+"[") {
				continue
			}
			switch {
			case strings.HasPrefix(q, "last_over_time("):
				starts++
			default:
				ends++
			}
		}
		if ends != 1 || starts != 1 {
			t.Errorf("metric %s: expected 1 window and 1 start query, got %d window and %d start: %v", metric, ends, starts, queries)
		}
	}

	for _, q := range queries {
		if strings.Contains(q, "increase(") || strings.Contains(q, "rate(") {
			t.Errorf("query must not extrapolate with increase/rate: %s", q)
		}
		isStart := strings.HasPrefix(q, "last_over_time(")
		isWindow := !strings.Contains(q, "(") && strings.Contains(q, "s] @")
		if !isStart && !isWindow {
			t.Errorf("query is neither an exact start sample nor a raw window selector: %s", q)
		}
		// The delta is taken per series, so the query must not aggregate.
		if strings.Contains(q, "sum by") {
			t.Errorf("query must not aggregate before the delta is taken: %s", q)
		}
	}
}

// seriesPromClient answers queries from fixed samples, keyed by query shape:
// the start-of-window baseline query is a last_over_time(...) call, while the
// end-of-window query is a bare range selector (metric[Ns] @ t). Routing on
// shape rather than a literal lookback keeps working now that the lookback is
// sized to the window.
type seriesPromClient struct {
	end   string // JSON "result" array for window queries (instant "value" or matrix "values")
	start string // JSON "result" array for start-of-window queries
}

func (c *seriesPromClient) URL(ep string, args map[string]string) *url.URL {
	return &url.URL{Scheme: "http", Host: "localhost:9090", Path: ep}
}

func (c *seriesPromClient) Do(_ context.Context, req *http.Request) (*http.Response, []byte, error) {
	q := req.URL.Query().Get("query")
	result := c.end
	if strings.HasPrefix(q, "last_over_time(") {
		result = c.start
	}
	body := []byte(`{"status":"success","data":{"resultType":"vector","result":` + result + `}}`)
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(body))}, body, nil
}

func queryDimensionTokensWith(t *testing.T, end, start string) map[string]float64 {
	t.Helper()
	t.Setenv("INFERENCE_ATTRIBUTION_ENABLED", "true")
	t.Setenv("INFERENCE_ATTRIBUTION_CONFIG_PATH", "")
	t.Setenv("INFERENCE_ATTRIBUTION_INPUT_TOKENS_SERIES", "litellm_input_tokens_metric_total")
	t.Setenv("INFERENCE_ATTRIBUTION_OUTPUT_TOKENS_SERIES", "")
	t.Setenv("INFERENCE_ATTRIBUTION_INPUT_TOKENS_ESTIMATED_SERIES", "")
	t.Setenv("INFERENCE_ATTRIBUTION_OUTPUT_TOKENS_ESTIMATED_SERIES", "")
	t.Setenv("INFERENCE_ATTRIBUTION_TENANT_LABEL", "team_alias")
	t.Setenv("INFERENCE_ATTRIBUTION_WORKLOAD_LABEL", "api_key_alias")
	t.Setenv("INFERENCE_ATTRIBUTION_USER_LABEL", "end_user")
	t.Setenv("INFERENCE_ATTRIBUTION_MODEL_LABEL", "model")
	t.Setenv("INFERENCE_ATTRIBUTION_NAMESPACE_LABEL", "deployment_namespace")

	client := &seriesPromClient{end: end, start: start}
	cfg := &OpenCostPrometheusConfig{ClusterLabel: "cluster_id"}
	querier := newPrometheusMetricsQuerier(cfg, client, NewContextFactory(client, cfg))

	res, err := querier.QueryInferenceDimensionTokens(time.Now().Add(-60*time.Second), time.Now()).Await()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	out := map[string]float64{}
	for _, r := range res {
		for k, v := range r.Values {
			out[k.UserID+"/"+k.TenantID+"/"+k.WorkloadID+"/"+k.ServingModel] += v.PromptTokens
		}
	}
	return out
}

// Regression test: with a 60s window and a 30s scrape, increase() reported 544
// for a 272-token step (2x). The exact delta must report 272.
func TestQueryInferenceDimensionTokens_ExactDeltaNotExtrapolated(t *testing.T) {
	series := func(v string) string {
		return `[{"metric":{"end_user":"alice","team_alias":"acme","api_key_alias":"rag","model":"gemma","instance":"a:4000"},"value":[1,"` + v + `"]}]`
	}
	got := queryDimensionTokensWith(t, series("286"), series("14"))

	if want := 272.0; got["alice/acme/rag/gemma"] != want {
		t.Errorf("expected exact delta %v, got %v (%v)", want, got["alice/acme/rag/gemma"], got)
	}
}

// A series with no sample at the start of the window is new: its start is 0.
func TestQueryInferenceDimensionTokens_NewSeriesCountsFromZero(t *testing.T) {
	end := `[{"metric":{"end_user":"bob","team_alias":"acme","api_key_alias":"rag","model":"gemma","instance":"a:4000"},"value":[1,"50"]}]`
	got := queryDimensionTokensWith(t, end, `[]`)

	if want := 50.0; got["bob/acme/rag/gemma"] != want {
		t.Errorf("expected %v for a new series, got %v", want, got)
	}
}

// A series that exists but did not move during the window represents no
// traffic in it: producer registries keep exporting idle identities'
// counters at their last value, so a flat series is present in every later
// window. Emitting an entry for it would surface a zero-token dimension row
// (the phantom __unidentified__ row seen in the lab, from an idle identity's
// static series), so a zero delta must produce no entry at all.
func TestQueryInferenceDimensionTokens_ZeroDeltaSeriesEmitsNoEntry(t *testing.T) {
	series := func(v string) string {
		return `[{"metric":{"end_user":"alice","team_alias":"acme","api_key_alias":"rag","model":"gemma","instance":"a:4000"},"value":[1,"` + v + `"]}]`
	}
	got := queryDimensionTokensWith(t, series("286"), series("286"))

	if len(got) != 0 {
		t.Errorf("expected no entry for a flat series, got %v", got)
	}
}

// metricPromClient answers start-of-window and window queries per metric
// name, so one metric can be flat while another moves.
type metricPromClient struct {
	end   map[string]string
	start map[string]string
}

func (c *metricPromClient) URL(ep string, args map[string]string) *url.URL {
	return &url.URL{Scheme: "http", Host: "localhost:9090", Path: ep}
}

func (c *metricPromClient) Do(_ context.Context, req *http.Request) (*http.Response, []byte, error) {
	q := req.URL.Query().Get("query")
	table := c.end
	if strings.HasPrefix(q, "last_over_time(") {
		table = c.start
	}
	result := "[]"
	for metric, resp := range table {
		if strings.Contains(q, metric) {
			result = resp
			break
		}
	}
	body := []byte(`{"status":"success","data":{"resultType":"vector","result":` + result + `}}`)
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(body))}, body, nil
}

// An identity whose input series is flat but whose output series moved still
// gets its dimension entry: the zero-delta skip must not drop the whole
// identity, only the direction that did not move.
func TestQueryInferenceDimensionTokens_FlatInputMovingOutputKeepsEntry(t *testing.T) {
	t.Setenv("INFERENCE_ATTRIBUTION_ENABLED", "true")
	t.Setenv("INFERENCE_ATTRIBUTION_CONFIG_PATH", "")
	t.Setenv("INFERENCE_ATTRIBUTION_INPUT_TOKENS_SERIES", "litellm_input_tokens_metric_total")
	t.Setenv("INFERENCE_ATTRIBUTION_OUTPUT_TOKENS_SERIES", "litellm_output_tokens_metric_total")
	t.Setenv("INFERENCE_ATTRIBUTION_INPUT_TOKENS_ESTIMATED_SERIES", "")
	t.Setenv("INFERENCE_ATTRIBUTION_OUTPUT_TOKENS_ESTIMATED_SERIES", "")
	t.Setenv("INFERENCE_ATTRIBUTION_TENANT_LABEL", "team_alias")
	t.Setenv("INFERENCE_ATTRIBUTION_WORKLOAD_LABEL", "api_key_alias")
	t.Setenv("INFERENCE_ATTRIBUTION_USER_LABEL", "end_user")
	t.Setenv("INFERENCE_ATTRIBUTION_MODEL_LABEL", "model")
	t.Setenv("INFERENCE_ATTRIBUTION_NAMESPACE_LABEL", "deployment_namespace")

	series := func(v string) string {
		return `[{"metric":{"end_user":"alice","team_alias":"acme","api_key_alias":"rag","model":"gemma","instance":"a:4000"},"value":[1,"` + v + `"]}]`
	}
	client := &metricPromClient{
		end:   map[string]string{"litellm_input_tokens_metric_total": series("286"), "litellm_output_tokens_metric_total": series("16")},
		start: map[string]string{"litellm_input_tokens_metric_total": series("286"), "litellm_output_tokens_metric_total": series("10")},
	}
	cfg := &OpenCostPrometheusConfig{ClusterLabel: "cluster_id"}
	querier := newPrometheusMetricsQuerier(cfg, client, NewContextFactory(client, cfg))

	res, err := querier.QueryInferenceDimensionTokens(time.Now().Add(-60*time.Second), time.Now()).Await()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(res) != 1 {
		t.Fatalf("expected exactly one dimension result, got %d", len(res))
	}
	if len(res[0].Values) != 1 {
		t.Fatalf("expected exactly one dimension entry, got %d: %v", len(res[0].Values), res[0].Values)
	}
	for key, tokens := range res[0].Values {
		if key.TenantID != "acme" || key.WorkloadID != "rag" {
			t.Errorf("unexpected identity: %+v", key)
		}
		if tokens.PromptTokens != 0 {
			t.Errorf("flat input series must contribute no prompt tokens, got %v", tokens.PromptTokens)
		}
		if tokens.CompletionTokens != 6 {
			t.Errorf("moving output series must contribute its delta, want 6, got %v", tokens.CompletionTokens)
		}
	}
}

// A negative delta is a counter reset; the post-reset value is the activity.
func TestQueryInferenceDimensionTokens_CounterReset(t *testing.T) {
	end := `[{"metric":{"end_user":"alice","team_alias":"acme","api_key_alias":"rag","model":"gemma","instance":"a:4000"},"value":[1,"30"]}]`
	start := `[{"metric":{"end_user":"alice","team_alias":"acme","api_key_alias":"rag","model":"gemma","instance":"a:4000"},"value":[1,"1000"]}]`
	got := queryDimensionTokensWith(t, end, start)

	if want := 30.0; got["alice/acme/rag/gemma"] != want {
		t.Errorf("expected reset to use the end value %v, got %v", want, got)
	}
}

// The delta is taken per series. One replica resetting must not corrupt the
// other, and the replicas' deltas are summed for the same dimension key.
func TestQueryInferenceDimensionTokens_PerReplicaDeltaThenSum(t *testing.T) {
	mk := func(inst, v string) string {
		return `{"metric":{"end_user":"alice","team_alias":"acme","api_key_alias":"rag","model":"gemma","instance":"` + inst + `"},"value":[1,"` + v + `"]}`
	}
	end := `[` + mk("a:4000", "130") + `,` + mk("b:4000", "20") + `]`    // a: +30, b: reset
	start := `[` + mk("a:4000", "100") + `,` + mk("b:4000", "900") + `]` // b dropped 900 -> 20
	got := queryDimensionTokensWith(t, end, start)

	// a contributes 30, b contributes its post-reset 20. A sum taken before the
	// delta would give (130+20)-(100+900) < 0 and fall back to 150.
	if want := 50.0; got["alice/acme/rag/gemma"] != want {
		t.Errorf("expected per-replica deltas to sum to %v, got %v", want, got)
	}
}

func TestQueryInferenceDimensionTokens_UserAndWorkloadDisabled(t *testing.T) {
	t.Setenv("INFERENCE_ATTRIBUTION_ENABLED", "true")
	t.Setenv("INFERENCE_ATTRIBUTION_CONFIG_PATH", "")
	t.Setenv("INFERENCE_ATTRIBUTION_INPUT_TOKENS_SERIES", "litellm_input_tokens")
	t.Setenv("INFERENCE_ATTRIBUTION_OUTPUT_TOKENS_SERIES", "litellm_output_tokens")
	t.Setenv("INFERENCE_ATTRIBUTION_INPUT_TOKENS_ESTIMATED_SERIES", "")
	t.Setenv("INFERENCE_ATTRIBUTION_OUTPUT_TOKENS_ESTIMATED_SERIES", "")
	t.Setenv("INFERENCE_ATTRIBUTION_TENANT_LABEL", "team_alias")
	t.Setenv("INFERENCE_ATTRIBUTION_WORKLOAD_LABEL", "")
	t.Setenv("INFERENCE_ATTRIBUTION_USER_LABEL", "")
	t.Setenv("INFERENCE_ATTRIBUTION_MODEL_LABEL", "model")
	t.Setenv("INFERENCE_ATTRIBUTION_NAMESPACE_LABEL", "deployment_namespace")

	querier, client := newRecordingQuerier()

	start := time.Now().Add(-120 * time.Second)
	end := time.Now()

	_, err := querier.QueryInferenceDimensionTokens(start, end).Await()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// 2 series (input, output), each with an end and a start query.
	queries := client.recorded()
	if len(queries) != 4 {
		t.Fatalf("expected 4 queries, got %d: %v", len(queries), queries)
	}

	// Labels are no longer in the query (the delta is per series), so the
	// disabled user/workload labels are checked on the result instead.
	for _, q := range queries {
		if strings.Contains(q, "sum by") {
			t.Errorf("query must not aggregate before the delta is taken: %s", q)
		}
	}
}

// With user and workload labels disabled, the key must carry neither, even when
// the series has such labels.
func TestQueryInferenceDimensionTokens_UserAndWorkloadDisabledKey(t *testing.T) {
	t.Setenv("INFERENCE_ATTRIBUTION_ENABLED", "true")
	t.Setenv("INFERENCE_ATTRIBUTION_CONFIG_PATH", "")
	t.Setenv("INFERENCE_ATTRIBUTION_INPUT_TOKENS_SERIES", "litellm_input_tokens")
	t.Setenv("INFERENCE_ATTRIBUTION_OUTPUT_TOKENS_SERIES", "")
	t.Setenv("INFERENCE_ATTRIBUTION_INPUT_TOKENS_ESTIMATED_SERIES", "")
	t.Setenv("INFERENCE_ATTRIBUTION_OUTPUT_TOKENS_ESTIMATED_SERIES", "")
	t.Setenv("INFERENCE_ATTRIBUTION_TENANT_LABEL", "team_alias")
	t.Setenv("INFERENCE_ATTRIBUTION_WORKLOAD_LABEL", "")
	t.Setenv("INFERENCE_ATTRIBUTION_USER_LABEL", "")
	t.Setenv("INFERENCE_ATTRIBUTION_MODEL_LABEL", "model")
	t.Setenv("INFERENCE_ATTRIBUTION_NAMESPACE_LABEL", "deployment_namespace")

	// Two series differing only in user and workload labels collapse to one key.
	mk := func(user, wl, v string) string {
		return `{"metric":{"end_user":"` + user + `","api_key_alias":"` + wl + `","team_alias":"acme","model":"gemma"},"value":[1,"` + v + `"]}`
	}
	client := &seriesPromClient{end: `[` + mk("alice", "rag", "10") + `,` + mk("bob", "batch", "5") + `]`, start: `[]`}
	cfg := &OpenCostPrometheusConfig{ClusterLabel: "cluster_id"}
	querier := newPrometheusMetricsQuerier(cfg, client, NewContextFactory(client, cfg))

	res, err := querier.QueryInferenceDimensionTokens(time.Now().Add(-120*time.Second), time.Now()).Await()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var keys, total = 0, 0.0
	for _, r := range res {
		for k, v := range r.Values {
			keys++
			total += v.PromptTokens
			if k.UserID != "" || k.WorkloadID != "" {
				t.Errorf("key carries a disabled label: %+v", k)
			}
		}
	}
	if keys != 1 || total != 15 {
		t.Errorf("expected 1 key totalling 15, got %d keys totalling %v", keys, total)
	}
}

// A reset between two samples inside the window must not be lost: 100 -> 180 ->
// 0 -> 300 is 80 + 0 + 300 = 380 new tokens, not 300 - 100 = 200.
func TestQueryInferenceDimensionTokens_MidWindowCounterReset(t *testing.T) {
	end := `[{"metric":{"end_user":"alice","team_alias":"acme","api_key_alias":"rag","model":"gemma","instance":"a:4000"},"values":[[1,"180"],[2,"0"],[3,"300"]]}]`
	start := `[{"metric":{"end_user":"alice","team_alias":"acme","api_key_alias":"rag","model":"gemma","instance":"a:4000"},"value":[1,"100"]}]`
	got := queryDimensionTokensWith(t, end, start)

	if want := 380.0; got["alice/acme/rag/gemma"] != want {
		t.Errorf("expected reset-aware delta %v, got %v", want, got)
	}
}

// Label values containing the join separators must not make two different
// series share an identity (and therefore a start value).
func TestSeriesIdentity_NoCollisionOnSeparators(t *testing.T) {
	a := map[string]interface{}{"tenant_id": "a,user_id=b", "user_id": "c"}
	b := map[string]interface{}{"tenant_id": "a", "user_id": "b,user_id=c"}
	if seriesIdentity(a) == seriesIdentity(b) {
		t.Errorf("distinct label sets share identity %q", seriesIdentity(a))
	}
}

// Estimated tokens come from a separate series, so they must count in the
// totals as well as in the estimated subtotals.
func TestQueryInferenceDimensionTokens_EstimatedCountsInTotals(t *testing.T) {
	t.Setenv("INFERENCE_ATTRIBUTION_ENABLED", "true")
	t.Setenv("INFERENCE_ATTRIBUTION_CONFIG_PATH", "")
	t.Setenv("INFERENCE_ATTRIBUTION_INPUT_TOKENS_SERIES", "")
	t.Setenv("INFERENCE_ATTRIBUTION_OUTPUT_TOKENS_SERIES", "out_total")
	t.Setenv("INFERENCE_ATTRIBUTION_INPUT_TOKENS_ESTIMATED_SERIES", "est_in_total")
	t.Setenv("INFERENCE_ATTRIBUTION_OUTPUT_TOKENS_ESTIMATED_SERIES", "")
	t.Setenv("INFERENCE_ATTRIBUTION_TENANT_LABEL", "team_alias")
	t.Setenv("INFERENCE_ATTRIBUTION_WORKLOAD_LABEL", "")
	t.Setenv("INFERENCE_ATTRIBUTION_USER_LABEL", "")
	t.Setenv("INFERENCE_ATTRIBUTION_MODEL_LABEL", "model")
	t.Setenv("INFERENCE_ATTRIBUTION_NAMESPACE_LABEL", "deployment_namespace")

	client := &seriesPromClient{
		end:   `[{"metric":{"team_alias":"acme","model":"gemma"},"value":[1,"40"]}]`,
		start: `[]`,
	}
	cfg := &OpenCostPrometheusConfig{ClusterLabel: "cluster_id"}
	querier := newPrometheusMetricsQuerier(cfg, client, NewContextFactory(client, cfg))

	res, err := querier.QueryInferenceDimensionTokens(time.Now().Add(-60*time.Second), time.Now()).Await()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var found bool
	for _, r := range res {
		for _, v := range r.Values {
			found = true
			if v.PromptTokens != 40 || v.EstimatedPromptTokens != 40 {
				t.Errorf("estimated input must be in totals and subtotals, got %+v", v)
			}
			if v.CompletionTokens != 40 || v.EstimatedCompletionTokens != 0 {
				t.Errorf("exact output must not be estimated, got %+v", v)
			}
		}
	}
	if !found {
		t.Fatal("no dimension result returned")
	}
}

// boundaryPromClient answers per-series last_over_time queries from fixed
// JSON sample arrays, routing on the query's @ timestamp: queries pinned
// before cutoff get the start samples, queries pinned at or after it get the
// end samples. Both engine-path boundary queries are last_over_time calls,
// so unlike seriesPromClient this fake cannot route on query shape.
type boundaryPromClient struct {
	cutoff time.Time
	end    string
	start  string
}

func (c *boundaryPromClient) URL(ep string, args map[string]string) *url.URL {
	return &url.URL{Scheme: "http", Host: "localhost:9090", Path: ep}
}

func (c *boundaryPromClient) Do(_ context.Context, req *http.Request) (*http.Response, []byte, error) {
	q := req.URL.Query().Get("query")
	result := c.end
	if i := strings.Index(q, "@ "); i >= 0 {
		if ts, err := strconv.ParseInt(strings.TrimRight(q[i+2:], ")"), 10, 64); err == nil && ts < c.cutoff.Unix() {
			result = c.start
		}
	}
	body := []byte(`{"status":"success","data":{"resultType":"vector","result":` + result + `}}`)
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(body))}, body, nil
}

// promptTokensWith runs a prompt-token query over a 60s window against a
// boundaryPromClient and returns the deltas keyed by model:namespace.
func promptTokensWith(t *testing.T, client *boundaryPromClient) map[string]float64 {
	t.Helper()
	cfg := &OpenCostPrometheusConfig{ClusterLabel: "cluster_id"}
	querier := newPrometheusMetricsQuerier(cfg, client, NewContextFactory(client, cfg))

	res, err := querier.QueryInferencePromptTokens(time.Now().Add(-60*time.Second), time.Now()).Await()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	out := map[string]float64{}
	for _, r := range res {
		for k, v := range r.Values {
			out[k] += v
		}
	}
	return out
}

// engineSeries builds a per-pod series sample for the engine counter queries.
func engineSeries(pod, v string) string {
	return `{"metric":{"model_name":"gemma","namespace":"llm-prod","pod":"` + pod + `"},"value":[1,"` + v + `"]}`
}

// The baseline lookback must scale with the window so that scrape intervals
// up to the window duration find their baseline. Regression test: the start
// query's lookback was hardcoded to 2m, so a 5m scrape interval missed the
// baseline and attributed the counter's entire lifetime value to the window.
func TestQueryCounterDelta_BaselineLookbackScalesWithWindow(t *testing.T) {
	querier, client := newRecordingQuerier()

	// Whole-second endpoints so the pinned span is exactly 600s.
	start := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	end := time.Now().Truncate(time.Second)
	if _, err := querier.QueryInferencePromptTokens(start, end).Await(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	queries := client.recorded()
	if len(queries) != 2 {
		t.Fatalf("expected 2 boundary queries, got %d: %v", len(queries), queries)
	}
	for i, q := range queries {
		if !strings.Contains(q, "[600s] @") {
			t.Errorf("boundary query %d lookback want 600s (window-sized), got: %s", i, q)
		}
		if strings.Contains(q, "[120s] @") || strings.Contains(q, "[2m] @") {
			t.Errorf("boundary query %d still uses a hardcoded 2m lookback: %s", i, q)
		}
	}
}

// Deltas are taken per series and then summed per model/namespace.
func TestQueryCounterDelta_PerSeriesDeltaThenSummed(t *testing.T) {
	client := &boundaryPromClient{
		cutoff: time.Now().Add(-30 * time.Second),
		end:    `[` + engineSeries("a", "1000") + `,` + engineSeries("b", "500") + `]`,
		start:  `[` + engineSeries("a", "200") + `,` + engineSeries("b", "500") + `]`,
	}
	got := promptTokensWith(t, client)
	if got["gemma:llm-prod"] != 800 {
		t.Errorf("expected per-series deltas summed to 800, got %v", got)
	}
}

// A replica that died before the window (present only in the start baseline)
// must not corrupt the surviving replica's delta. The old grouped
// sum-then-subtract computed 500 - (10000+300) < 0, fell back to the whole
// end value 500, and overcounted by 300.
func TestQueryCounterDelta_ReplicaChurnDoesNotCorruptDelta(t *testing.T) {
	client := &boundaryPromClient{
		cutoff: time.Now().Add(-30 * time.Second),
		end:    `[` + engineSeries("b", "500") + `]`, // pod a died before the window
		start:  `[` + engineSeries("a", "10000") + `,` + engineSeries("b", "300") + `]`,
	}
	got := promptTokensWith(t, client)
	if got["gemma:llm-prod"] != 200 {
		t.Errorf("expected only the surviving replica's delta 200, got %v", got)
	}
}

// A reset on one series must not cancel another series' growth. The old
// grouped subtraction computed (100+1000) - (900+200) = 0, losing both.
func TestQueryCounterDelta_CounterResetPerSeries(t *testing.T) {
	client := &boundaryPromClient{
		cutoff: time.Now().Add(-30 * time.Second),
		end:    `[` + engineSeries("a", "100") + `,` + engineSeries("b", "1000") + `]`, // a reset, b grew
		start:  `[` + engineSeries("a", "900") + `,` + engineSeries("b", "200") + `]`,
	}
	got := promptTokensWith(t, client)
	if got["gemma:llm-prod"] != 900 { // a: 100 post-reset activity, b: +800
		t.Errorf("expected per-series reset handling to sum to 900, got %v", got)
	}
}

// Dimension-path counterpart of the lookback regression: the start baseline
// query must size its lookback to the window, not the hardcoded 2m.
func TestQueryInferenceDimensionTokens_StartLookbackScalesWithWindow(t *testing.T) {
	t.Setenv("INFERENCE_ATTRIBUTION_ENABLED", "true")
	t.Setenv("INFERENCE_ATTRIBUTION_CONFIG_PATH", "")
	t.Setenv("INFERENCE_ATTRIBUTION_INPUT_TOKENS_SERIES", "custom_input_tokens_total")
	t.Setenv("INFERENCE_ATTRIBUTION_OUTPUT_TOKENS_SERIES", "")
	t.Setenv("INFERENCE_ATTRIBUTION_INPUT_TOKENS_ESTIMATED_SERIES", "")
	t.Setenv("INFERENCE_ATTRIBUTION_OUTPUT_TOKENS_ESTIMATED_SERIES", "")
	t.Setenv("INFERENCE_ATTRIBUTION_TENANT_LABEL", "team")
	t.Setenv("INFERENCE_ATTRIBUTION_MODEL_LABEL", "model_id")
	t.Setenv("INFERENCE_ATTRIBUTION_NAMESPACE_LABEL", "k8s_namespace")

	querier, client := newRecordingQuerier()

	// Whole-second endpoints so the pinned span is exactly 600s.
	start := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	end := time.Now().Truncate(time.Second)
	if _, err := querier.QueryInferenceDimensionTokens(start, end).Await(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	queries := client.recorded()
	if len(queries) != 2 {
		t.Fatalf("expected 2 queries (end + start), got %d: %v", len(queries), queries)
	}
	var starts int
	for _, q := range queries {
		if strings.Contains(q, "[2m] @") {
			t.Errorf("start lookback is still the hardcoded 2m: %s", q)
		}
		if strings.HasPrefix(q, "last_over_time(") {
			starts++
			if !strings.Contains(q, "[600s] @") {
				t.Errorf("start lookback want 600s (window-sized), got: %s", q)
			}
		}
	}
	if starts != 1 {
		t.Errorf("expected 1 start query, got %d", starts)
	}
}

// A reset between boundary samples must not be lost on the engine path
// either: 100 -> 180 -> 0 -> 300 is 80 + 0 + 300 = 380 new tokens, not the
// boundary subtraction 300 - 100 = 200. The engine path now reuses the same
// raw-sample walk as the dimension path.
func TestQueryCounterDelta_MidWindowCounterReset(t *testing.T) {
	end := `{"metric":{"model_name":"gemma","namespace":"llm-prod","pod":"a:4000"},"values":[[1,"180"],[2,"0"],[3,"300"]]}`
	start := `[` + engineSeries("a:4000", "100") + `]`
	client := &boundaryPromClient{
		cutoff: time.Now().Add(-30 * time.Second),
		end:    `[` + end + `]`,
		start:  start,
	}
	got := promptTokensWith(t, client)
	if got["gemma:llm-prod"] != 380 {
		t.Errorf("expected reset-aware engine delta 380, got %v", got)
	}
}

// A producer configured with only estimated-token series (env-var path) is
// valid: the estimated series are queried and count in the attribution
// totals. The env fallback used to require an exact-token series and
// discarded the producer, leaving all of its traffic unmetered.
func TestQueryInferenceDimensionTokens_EstimatedOnlyProducer(t *testing.T) {
	t.Setenv("INFERENCE_ATTRIBUTION_ENABLED", "true")
	t.Setenv("INFERENCE_ATTRIBUTION_CONFIG_PATH", "")
	t.Setenv("INFERENCE_ATTRIBUTION_INPUT_TOKENS_SERIES", "")
	t.Setenv("INFERENCE_ATTRIBUTION_OUTPUT_TOKENS_SERIES", "")
	t.Setenv("INFERENCE_ATTRIBUTION_INPUT_TOKENS_ESTIMATED_SERIES", "est_in_total")
	t.Setenv("INFERENCE_ATTRIBUTION_OUTPUT_TOKENS_ESTIMATED_SERIES", "")
	t.Setenv("INFERENCE_ATTRIBUTION_TENANT_LABEL", "team_alias")
	t.Setenv("INFERENCE_ATTRIBUTION_WORKLOAD_LABEL", "")
	t.Setenv("INFERENCE_ATTRIBUTION_USER_LABEL", "")
	t.Setenv("INFERENCE_ATTRIBUTION_MODEL_LABEL", "model")
	t.Setenv("INFERENCE_ATTRIBUTION_NAMESPACE_LABEL", "deployment_namespace")

	client := &seriesPromClient{
		end:   `[{"metric":{"team_alias":"acme","model":"gemma"},"value":[1,"40"]}]`,
		start: `[]`,
	}
	cfg := &OpenCostPrometheusConfig{ClusterLabel: "cluster_id"}
	querier := newPrometheusMetricsQuerier(cfg, client, NewContextFactory(client, cfg))

	res, err := querier.QueryInferenceDimensionTokens(time.Now().Add(-60*time.Second), time.Now()).Await()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var found bool
	for _, r := range res {
		for _, v := range r.Values {
			found = true
			if v.PromptTokens != 40 || v.EstimatedPromptTokens != 40 {
				t.Errorf("estimated-only producer must be attributed (totals and subtotals), got %+v", v)
			}
		}
	}
	if !found {
		t.Fatal("estimated-only producer was dropped: no dimension result returned")
	}
}

// chunkedPromClient answers the baseline query from a fixed result and each
// raw-sample chunk query from a map keyed by the chunk's end timestamp, so
// tests can exercise the chunked accumulation in queryDimensionSeriesDeltas.
type chunkedPromClient struct {
	baseline string           // result for the last_over_time baseline query
	tier2    string           // result for the longer tier-2 baseline query ("" -> empty)
	chunks   map[int64]string // chunk-end unix seconds -> result
	queries  int
	tier2Qs  int // tier-2 baseline queries seen

	// tier2Lookback is the configured InferenceBaselineLookback (zero: default).
	tier2Lookback time.Duration
	// tier2Queries records every tier-2 query's PromQL.
	tier2Queries []string
}

func (c *chunkedPromClient) lookbackSeconds() int64 {
	cfg := &OpenCostPrometheusConfig{InferenceBaselineLookback: c.tier2Lookback}
	return cfg.baselineLookbackSeconds()
}

func (c *chunkedPromClient) URL(ep string, args map[string]string) *url.URL {
	return &url.URL{Scheme: "http", Host: "localhost:9090", Path: ep}
}

func (c *chunkedPromClient) Do(_ context.Context, req *http.Request) (*http.Response, []byte, error) {
	q := req.URL.Query().Get("query")
	c.queries++
	result := "[]"
	if strings.HasPrefix(q, "last_over_time(") {
		if strings.Contains(q, fmt.Sprintf("[%ds]", c.lookbackSeconds())) {
			c.tier2Qs++
			c.tier2Queries = append(c.tier2Queries, q)
			if c.tier2 != "" {
				result = c.tier2
			}
		} else {
			result = c.baseline
		}
	} else if i := strings.Index(q, "@ "); i >= 0 {
		if ts, err := strconv.ParseInt(strings.TrimRight(q[i+2:], ")"), 10, 64); err == nil {
			if r, ok := c.chunks[ts]; ok {
				result = r
			}
		}
	}
	body := []byte(`{"status":"success","data":{"resultType":"vector","result":` + result + `}}`)
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(body))}, body, nil
}

// Long windows are walked in bounded chunks: the increase accumulates across
// chunks with each series' last sample carried as the next chunk's baseline,
// preserving reset-awareness (a reset inside the first chunk is not lost)
// without downloading the whole window in one query.
func TestQueryCounterDelta_ChunkedRawSamples(t *testing.T) {
	orig := maxRawSampleChunkSeconds
	maxRawSampleChunkSeconds = 3600
	defer func() { maxRawSampleChunkSeconds = orig }()

	// A 3-hour window at 1-hour chunks: one baseline query plus three chunk
	// queries. Baseline 100; chunk 1 holds 180 then a reset to 0; chunks 2
	// and 3 hold 300 and 450. Total increase: 80 + 0 + 300 + 150 = 530.
	start := time.Now().Add(-3 * time.Hour).Truncate(time.Second)
	end := start.Add(3 * time.Hour)

	matrix := func(values string) string {
		return `{"metric":{"model_name":"gemma","namespace":"llm-prod","pod":"a:4000"},"values":[` + values + `]}`
	}
	client := &chunkedPromClient{
		baseline: `[` + engineSeries("a:4000", "100") + `]`,
		chunks: map[int64]string{
			start.Add(1 * time.Hour).Unix(): `[` + matrix(`[1,"180"],[2,"0"]`) + `]`,
			start.Add(2 * time.Hour).Unix(): `[` + matrix(`[1,"300"]`) + `]`,
			start.Add(3 * time.Hour).Unix(): `[` + matrix(`[1,"450"]`) + `]`,
		},
	}

	cfg := &OpenCostPrometheusConfig{ClusterLabel: "cluster_id"}
	querier := newPrometheusMetricsQuerier(cfg, client, NewContextFactory(client, cfg))

	res, err := querier.QueryInferencePromptTokens(start, end).Await()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var got float64
	for _, r := range res {
		got += r.Values["gemma:llm-prod"]
	}
	if got != 530 {
		t.Errorf("chunked delta want 530, got %v", got)
	}
	if client.queries != 4 { // baseline + 3 chunks
		t.Errorf("queries want 4 (baseline + 3 chunks), got %d", client.queries)
	}
}

// The chunk span must come from the pinned integer endpoints, not from
// truncating the fractional duration: with start at X.9s and end at
// (X+60).8s the elapsed time is 59.9s, but the pinned span is
// 1060 - 1000 = 60. The truncated-duration span (59) pinned the only chunk
// at 1059, leaving the increment scraped in (1059, 1060] uncounted.
func TestQueryCounterDelta_SpanFromPinnedEndpoints(t *testing.T) {
	start := time.Unix(1000, 900*int64(time.Millisecond))
	end := time.Unix(1060, 800*int64(time.Millisecond))

	client := &chunkedPromClient{
		baseline: `[` + engineSeries("a:4000", "100") + `]`,
		chunks: map[int64]string{
			// The chunk pinned at 1060 (the endpoint-derived span); the
			// truncated-duration span would query 1059 instead and find
			// nothing.
			1060: `[{"metric":{"model_name":"gemma","namespace":"llm-prod","pod":"a:4000"},"values":[[1,"130"]]}]`,
		},
	}
	cfg := &OpenCostPrometheusConfig{ClusterLabel: "cluster_id"}
	querier := newPrometheusMetricsQuerier(cfg, client, NewContextFactory(client, cfg))

	res, err := querier.QueryInferencePromptTokens(start, end).Await()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var got float64
	for _, r := range res {
		got += r.Values["gemma:llm-prod"]
	}
	if got != 30 {
		t.Errorf("endpoint-derived span must count the final pinned second (baseline 100, sample 130), got %v", got)
	}
}

// A counter that was active long before the window (e.g. keepalive identity with
// large cumulative count 700000) but has no sample in the start lookback must NOT
// be treated as starting from 0: the tier-2 baseline query finds its real
// pre-window value, so only in-window increments count. The old in-window anchor
// lost the increase when the first in-window sample already included it.
func TestQueryDimensionSeriesDeltas_MissingBaselineExistingCounter(t *testing.T) {
	start := time.Now().Add(-5 * time.Minute).Truncate(time.Second)
	end := start.Add(5 * time.Minute)
	series := func(v string) string {
		return `{"metric":{"model_name":"gemma","namespace":"llm-prod","pod":"a:4000"},"value":[1,"` + v + `"]}`
	}

	client := &chunkedPromClient{
		baseline: `[]`, // No baseline sample in the start lookback
		tier2:    `[` + series("699980") + `]`,
		chunks: map[int64]string{
			end.Unix(): `[{"metric":{"model_name":"gemma","namespace":"llm-prod","pod":"a:4000"},"values":[[1,"700000"],[2,"700020"],[3,"700050"]]}]`,
		},
	}
	got := promptTotal(t, client, start, end)
	// Real baseline 699980 -> 700050: increase 70, including the 20 that landed
	// before the first in-window scrape. NOT 700050 (from zero) and NOT 50 (anchor).
	if got != 70 {
		t.Errorf("missing tier-1 baseline, tier-2 found: want 70, got %v", got)
	}
	if client.tier2Qs != 1 {
		t.Errorf("want exactly one tier-2 query for the missing series, got %d", client.tier2Qs)
	}
}

// A series created by an in-window request (LiteLLM exports a counter from its
// first increment, so its first scrape is already non-zero) has no sample in
// the tier-2 lookback either: the baseline is 0 and its first sample is
// in-window activity, even when every in-window sample is flat.
func TestQueryDimensionSeriesDeltas_NewSeriesInWindow(t *testing.T) {
	start := time.Now().Add(-5 * time.Minute).Truncate(time.Second)
	end := start.Add(5 * time.Minute)

	for name, values := range map[string]string{
		"flat samples":  `[1,"654"],[2,"654"],[3,"654"]`,
		"single sample": `[1,"654"]`,
		"growing":       `[1,"654"],[2,"700"]`,
	} {
		want := map[string]float64{"flat samples": 654, "single sample": 654, "growing": 700}[name]
		client := &chunkedPromClient{
			baseline: `[]`,
			chunks: map[int64]string{
				end.Unix(): `[{"metric":{"model_name":"gemma","namespace":"llm-prod","pod":"a:4000"},"values":[` + values + `]}]`,
			},
		}
		if got := promptTotal(t, client, start, end); got != want {
			t.Errorf("%s: new series, want %v, got %v", name, want, got)
		}
	}
}

// An old series whose in-window samples are flat and whose single-sample
// window would have defaulted to 0 under the anchor: the real baseline makes
// the boundary term exact in both shapes.
func TestQueryDimensionSeriesDeltas_MissingBaselineSingleAndFlat(t *testing.T) {
	start := time.Now().Add(-5 * time.Minute).Truncate(time.Second)
	end := start.Add(5 * time.Minute)
	tier2 := `[{"metric":{"model_name":"gemma","namespace":"llm-prod","pod":"a:4000"},"value":[1,"40000"]}]`

	for name, c := range map[string]struct {
		values string
		want   float64
	}{
		"flat, request landed before first scrape": {`[1,"40012"],[2,"40012"]`, 12},
		"single sample, old series":                {`[1,"40012"]`, 12},
		"no movement at all":                       {`[1,"40000"],[2,"40000"]`, 0},
	} {
		client := &chunkedPromClient{
			baseline: `[]`,
			tier2:    tier2,
			chunks: map[int64]string{
				end.Unix(): `[{"metric":{"model_name":"gemma","namespace":"llm-prod","pod":"a:4000"},"values":[` + c.values + `]}]`,
			},
		}
		if got := promptTotal(t, client, start, end); got != c.want {
			t.Errorf("%s: want %v, got %v", name, c.want, got)
		}
	}
}

// A first in-window sample below the tier-2 baseline is a counter reset: the
// post-reset value counts, matching counterIncrease.
func TestQueryDimensionSeriesDeltas_MissingBaselineReset(t *testing.T) {
	start := time.Now().Add(-5 * time.Minute).Truncate(time.Second)
	end := start.Add(5 * time.Minute)
	client := &chunkedPromClient{
		baseline: `[]`,
		tier2:    `[{"metric":{"model_name":"gemma","namespace":"llm-prod","pod":"a:4000"},"value":[1,"1000"]}]`,
		chunks: map[int64]string{
			end.Unix(): `[{"metric":{"model_name":"gemma","namespace":"llm-prod","pod":"a:4000"},"values":[[1,"30"],[2,"50"]]}]`,
		},
	}
	// first 30 < baseline 1000 -> reset: 30 post-reset, plus 20 between samples.
	if got := promptTotal(t, client, start, end); got != 50 {
		t.Errorf("reset before first in-window sample: want 50, got %v", got)
	}
}

// Series that have a tier-1 baseline never trigger the tier-2 query.
func TestQueryDimensionSeriesDeltas_NoTier2WhenBaselinePresent(t *testing.T) {
	start := time.Now().Add(-5 * time.Minute).Truncate(time.Second)
	end := start.Add(5 * time.Minute)
	client := &chunkedPromClient{
		baseline: `[` + engineSeries("a:4000", "100") + `]`,
		chunks: map[int64]string{
			end.Unix(): `[{"metric":{"model_name":"gemma","namespace":"llm-prod","pod":"a:4000"},"values":[[1,"110"],[2,"130"]]}]`,
		},
	}
	if got := promptTotal(t, client, start, end); got != 30 {
		t.Errorf("want 30, got %v", got)
	}
	if client.tier2Qs != 0 {
		t.Errorf("tier-2 query must not run when every series has a baseline, got %d", client.tier2Qs)
	}
}

func promptTotal(t *testing.T, client *chunkedPromClient, start, end time.Time) float64 {
	t.Helper()
	cfg := &OpenCostPrometheusConfig{ClusterLabel: "cluster_id", InferenceBaselineLookback: client.tier2Lookback}
	querier := newPrometheusMetricsQuerier(cfg, client, NewContextFactory(client, cfg))
	res, err := querier.QueryInferencePromptTokens(start, end).Await()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var got float64
	for _, r := range res {
		got += r.Values["gemma:llm-prod"]
	}
	return got
}

// The tier-2 lookback defaults to 24h and follows OpenCostPrometheusConfig.
// InferenceBaselineLookback when set.
func TestQueryDimensionSeriesDeltas_Tier2LookbackConfigurable(t *testing.T) {
	start := time.Now().Add(-5 * time.Minute).Truncate(time.Second)
	end := start.Add(5 * time.Minute)
	chunk := `[{"metric":{"model_name":"gemma","namespace":"llm-prod","pod":"a:4000"},"values":[[1,"10"]]}]`

	for name, c := range map[string]struct {
		lookback time.Duration
		want     string
	}{
		"default":    {0, "[86400s]"},
		"configured": {72 * time.Hour, "[259200s]"},
	} {
		client := &chunkedPromClient{baseline: `[]`, tier2Lookback: c.lookback,
			chunks: map[int64]string{end.Unix(): chunk}}
		promptTotal(t, client, start, end)
		if len(client.tier2Queries) != 1 || !strings.Contains(client.tier2Queries[0], c.want) {
			t.Errorf("%s: want one tier-2 query with %s, got %v", name, c.want, client.tier2Queries)
		}
	}
}
