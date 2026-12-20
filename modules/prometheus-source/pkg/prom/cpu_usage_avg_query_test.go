package prom

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const (
	testCPUUsageSelector = `container_cpu_usage_seconds_total{container!="", container_name!="POD", container!="POD", cluster_id="cluster-one"}`
	testCPUUsageBy       = ` by (container_name, container, pod_name, pod, namespace, node, instance, uid, cluster_id)`
)

func newCPUUsageTestQuerier(resolution int, offset bool) (*PrometheusMetricsQuerier, *recordingPromClient) {
	client := &recordingPromClient{}
	cfg := &OpenCostPrometheusConfig{
		ClusterLabel:          "cluster_id",
		ClusterFilter:         `cluster_id="cluster-one"`,
		DataResolution:        time.Duration(resolution) * time.Minute,
		DataResolutionMinutes: resolution,
		IsOffsetResolution:    offset,
	}
	return newPrometheusMetricsQuerier(cfg, client, NewContextFactory(client, cfg)), client
}

// cpuUsageAvgQuery returns the query QueryCPUUsageAvg sends for the window.
func cpuUsageAvgQuery(t *testing.T, start, end time.Time) string {
	t.Helper()

	querier, client := newCPUUsageTestQuerier(5, false)
	if _, err := querier.QueryCPUUsageAvg(start, end).Await(); err != nil {
		t.Fatalf("query returned error: %v", err)
	}
	queries := client.recorded()
	if len(queries) != 1 {
		t.Fatalf("expected 1 query, got %d: %v", len(queries), queries)
	}
	return queries[0]
}

// TestQueryCPUUsageAvg_Query checks the PromQL used for the CPU usage average
// (#4497). It divides the CPU time between the first and last sample in the
// window by the time between them, using only samples inside the window.
func TestQueryCPUUsageAvg_Query(t *testing.T) {
	end := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)

	want := func(d, windowStart string) string {
		ts := `(timestamp(` + testCPUUsageSelector + `) > ` + windowStart + `)`
		values := `(` + testCPUUsageSelector + ` and ` + ts + `)`
		return `avg(((((max_over_time(` + values + `[` + d + `:1m]) - min_over_time(` + values + `[` + d + `:1m]))` +
			` / ((max_over_time(` + ts + `[` + d + `:1m]) - min_over_time(` + ts + `[` + d + `:1m])) > 0))` +
			` or deriv(` + testCPUUsageSelector + `[` + d + `]))` +
			` unless (resets(` + testCPUUsageSelector + `[` + d + `]) > 0))` +
			` or rate(` + testCPUUsageSelector + `[` + d + `]))` + testCPUUsageBy
	}

	tests := []struct {
		name       string
		start, end time.Time
		resolution int
		offset     bool
		wantQuery  string
	}{
		{
			name:       "1d window",
			start:      end.Add(-24 * time.Hour),
			end:        end,
			resolution: 5,
			wantQuery:  want("1d", "1797638400"),
		},
		{
			// The query does not depend on the resolution or on the
			// Prometheus 3 offset.
			name:       "1d window, 1m resolution, Prometheus 3",
			start:      end.Add(-24 * time.Hour),
			end:        end,
			resolution: 1,
			offset:     true,
			wantQuery:  want("1d", "1797638400"),
		},
		{
			name:       "2m window",
			start:      end.Add(-2 * time.Minute),
			end:        end,
			resolution: 5,
			wantQuery:  want("2m", "1797724680"),
		},
		{
			// The query time and the range are both sent in whole seconds,
			// so the window starts 2m before 00:00:00, not at start.
			name:       "window that is not whole seconds",
			start:      end.Add(-2*time.Minute + 250*time.Millisecond),
			end:        end.Add(750 * time.Millisecond),
			resolution: 5,
			wantQuery:  want("2m", "1797724680"),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			querier, client := newCPUUsageTestQuerier(tc.resolution, tc.offset)
			if _, err := querier.QueryCPUUsageAvg(tc.start, tc.end).Await(); err != nil {
				t.Fatalf("query returned error: %v", err)
			}
			queries := client.recorded()
			if len(queries) != 1 {
				t.Fatalf("expected 1 query, got %d: %v", len(queries), queries)
			}
			if queries[0] != tc.wantQuery {
				t.Errorf("unexpected query\n got: %s\nwant: %s", queries[0], tc.wantQuery)
			}
		})
	}
}

// TestQueryCPUUsageRate_Query checks that the query used by the cost data
// emitter is still rate() over the whole window.
func TestQueryCPUUsageRate_Query(t *testing.T) {
	end := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	want := `avg(rate(` + testCPUUsageSelector + `[1h]))` + testCPUUsageBy

	querier, client := newCPUUsageTestQuerier(5, false)
	if _, err := querier.QueryCPUUsageRate(end.Add(-time.Hour), end).Await(); err != nil {
		t.Fatalf("query returned error: %v", err)
	}
	queries := client.recorded()
	if len(queries) != 1 || queries[0] != want {
		t.Errorf("unexpected queries\n got: %v\nwant: %s", queries, want)
	}
}

// TestQueryCPUUsageAvg_Evaluated runs the query from QueryCPUUsageAvg on
// series with a known CPU usage, using promtool's rule unit tests. promtool
// comes with Prometheus; set PROMTOOL to its path or put it on PATH. The test
// is skipped without it.
func TestQueryCPUUsageAvg_Evaluated(t *testing.T) {
	promtool := os.Getenv("PROMTOOL")
	if promtool == "" {
		var err error
		if promtool, err = exec.LookPath("promtool"); err != nil {
			t.Skip("promtool not found; set PROMTOOL or add it to PATH to run this test")
		}
	}

	const series = `container_cpu_usage_seconds_total{container="c", pod="p", namespace="ns", node="n", instance="n", uid="u", cluster_id="cluster-one"}`
	const labels = `{container="c", pod="p", namespace="ns", node="n", instance="n", uid="u", cluster_id="cluster-one"}`

	tests := []struct {
		name     string
		interval string // time between samples
		values   string // promtool series notation, first sample at time 0
		window   time.Duration
		end      time.Duration
		want     string // "" means no result
	}{
		{
			// 2 cores from 10m to 20m.
			name:     "10m job in a 1h window",
			interval: "1m",
			values:   "_x10 0+120x10 stale",
			window:   time.Hour,
			end:      time.Hour,
			want:     "2",
		},
		{
			name:     "10m job in a 3h window",
			interval: "1m",
			values:   "_x10 0+120x10 stale",
			window:   3 * time.Hour,
			end:      3 * time.Hour,
			want:     "2",
		},
		{
			name:     "10m job in a window that is not on minute boundaries",
			interval: "1m",
			values:   "_x10 0+120x10 stale",
			window:   47*time.Minute + 13*time.Second,
			end:      50*time.Minute + 29*time.Second,
			want:     "2",
		},
		{
			name:     "job that ended before the window",
			interval: "1m",
			values:   "_x10 0+120x10 stale",
			window:   10 * time.Minute,
			end:      40 * time.Minute,
			want:     "",
		},
		{
			// 1 core the whole time, with no samples from 21m to 40m.
			name:     "scrape gap",
			interval: "1m",
			values:   "0+60x20 _x20 2460+60x20",
			window:   time.Hour,
			end:      61 * time.Minute,
			want:     "1",
		},
		{
			// Samples at 30s past each minute and a window from 31m40s, so
			// the first 1m step in the window (32m) would pick up the
			// sample at 31m30s, which is before the window. 2 cores until
			// 31m35s, then idle.
			name:     "idle in the window after a busy sample before it",
			interval: "30s",
			values: samplesAtHalfMinute(42, func(t float64) float64 {
				return 2 * min(t, 31*60+35)
			}),
			window: 10 * time.Minute,
			end:    41*time.Minute + 40*time.Second,
			want:   "0",
		},
		{
			// Same timing, 1 core, with the counter reset at 31m35s:
			// between the sample before the window and the first one in it.
			name:     "counter reset at the window start",
			interval: "30s",
			values: samplesAtHalfMinute(42, func(t float64) float64 {
				if t < 31*60+35 {
					return t
				}
				return t - (31*60 + 35)
			}),
			window: 10 * time.Minute,
			end:    41*time.Minute + 40*time.Second,
			want:   "1",
		},
		{
			// 1 core, with a counter reset inside the window: rate().
			name:     "counter reset in the window",
			interval: "1m",
			values:   "0+60x20 60+60x19",
			window:   30 * time.Minute,
			end:      30 * time.Minute,
			want:     "1",
		},
		{
			// 2 cores for 45s, scraped every 15s.
			name:     "job shorter than a minute",
			interval: "15s",
			values:   "_x40 0+30x3 stale",
			window:   time.Hour,
			end:      time.Hour,
			want:     "2",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			end := time.Unix(0, 0).Add(tc.end)
			query := cpuUsageAvgQuery(t, end.Add(-tc.window), end)

			expSamples := "        exp_samples: []\n"
			if tc.want != "" {
				expSamples = fmt.Sprintf("        exp_samples:\n          - labels: '%s'\n            value: %s\n", labels, tc.want)
			}
			testFile := fmt.Sprintf(`tests:
  - interval: %s
    input_series:
      - series: '%s'
        values: '%s'
    promql_expr_test:
      - expr: '%s'
        eval_time: %s
%s`, tc.interval, series, tc.values, query, durationSeconds(tc.end), expSamples)

			path := filepath.Join(t.TempDir(), "cpu_usage_avg_test.yaml")
			if err := os.WriteFile(path, []byte(testFile), 0o600); err != nil {
				t.Fatalf("writing promtool test file: %v", err)
			}
			out, err := exec.Command(promtool, "test", "rules", path).CombinedOutput()
			if err != nil {
				t.Errorf("promtool failed: %v\n%s", err, strings.TrimSpace(string(out)))
			}
		})
	}
}

// samplesAtHalfMinute returns promtool values for a 30s interval with a sample
// at 30s past each minute, for n minutes. counter gives the value at a time in
// seconds.
func samplesAtHalfMinute(n int, counter func(t float64) float64) string {
	values := make([]string, 0, 2*n)
	for k := 0; k < n; k++ {
		values = append(values, "_", fmt.Sprintf("%g", counter(float64(k*60+30))))
	}
	return strings.Join(values, " ")
}

func durationSeconds(d time.Duration) string {
	return fmt.Sprintf("%ds", int64(d/time.Second))
}
