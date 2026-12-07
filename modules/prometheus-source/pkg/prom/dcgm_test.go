package prom

import (
	"testing"
	"time"
)

func TestDCGMEither(t *testing.T) {
	got := dcgmEither(`avg_over_time(<metric>{container!=""}[1h])`, []string{"NEW", "OLD"})
	want := `avg_over_time(NEW{container!=""}[1h]) or avg_over_time(OLD{container!=""}[1h])`
	if got != want {
		t.Errorf("dcgmEither() = %s, want %s", got, want)
	}
}

// TestDCGMQueries_ReadBothMetricNames checks the full PromQL of every DCGM query.
// Each one must read the metric names of dcgm-exporter 4.9.0 and later as well
// as the older ones, with "or" outside the range functions. With only the old
// names, a cluster running a recent exporter with its default collectors gets no
// GPU usage and no GPU devices, and nothing reports an error.
func TestDCGMQueries_ReadBothMetricNames(t *testing.T) {
	end := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	start := end.Add(-time.Hour)

	tests := []struct {
		name string
		run  func(*PrometheusMetricsQuerier) error
		want string
	}{
		{
			name: "QueryGPUsUsageAvg",
			run: func(q *PrometheusMetricsQuerier) error {
				_, err := q.QueryGPUsUsageAvg(start, end).Await()
				return err
			},
			want: `avg((sum_over_time(DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO{container!=""}[1h]) + sum_over_time(DCGM_FI_PROF_GR_ENGINE_ACTIVE{container!=""}[1h]) or sum_over_time(DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO{container!=""}[1h]) or sum_over_time(DCGM_FI_PROF_GR_ENGINE_ACTIVE{container!=""}[1h])) / (count_over_time(DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO{container!=""}[1h]) + count_over_time(DCGM_FI_PROF_GR_ENGINE_ACTIVE{container!=""}[1h]) or count_over_time(DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO{container!=""}[1h]) or count_over_time(DCGM_FI_PROF_GR_ENGINE_ACTIVE{container!=""}[1h]))) by (container, pod, namespace, pod_uid, cluster_id)`,
		},
		{
			name: "QueryGPUsUsageMax",
			run: func(q *PrometheusMetricsQuerier) error {
				_, err := q.QueryGPUsUsageMax(start, end).Await()
				return err
			},
			want: `max((max_over_time(DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO{container!=""}[1h]) >= max_over_time(DCGM_FI_PROF_GR_ENGINE_ACTIVE{container!=""}[1h]) or max_over_time(DCGM_FI_PROF_GR_ENGINE_ACTIVE{container!=""}[1h]) or max_over_time(DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO{container!=""}[1h]))) by (container, pod, namespace, pod_uid, cluster_id)`,
		},
		{
			name: "QueryDCGMDeviceInfo",
			run: func(q *PrometheusMetricsQuerier) error {
				_, err := q.QueryDCGMDeviceInfo(start, end).Await()
				return err
			},
			want: `avg(avg_over_time(DCGM_FI_DEV_DEC_UTIL_RATIO{cluster_id="k"}[1h]) or avg_over_time(DCGM_FI_DEV_DEC_UTIL{cluster_id="k"}[1h])) by (UUID, device, modelName, Hostname, cluster_id)`,
		},
		{
			name: "QueryDCGMDeviceUptime",
			run: func(q *PrometheusMetricsQuerier) error {
				_, err := q.QueryDCGMDeviceUptime(start, end).Await()
				return err
			},
			want: `avg(DCGM_FI_DEV_DEC_UTIL_RATIO{cluster_id="k"} or DCGM_FI_DEV_DEC_UTIL{cluster_id="k"}) by (UUID, cluster_id)[1h:5m]`,
		},
		{
			name: "QueryDCGMContainerUsageAvg",
			run: func(q *PrometheusMetricsQuerier) error {
				_, err := q.QueryDCGMContainerUsageAvg(start, end).Await()
				return err
			},
			want: `avg((sum_over_time(DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO{container!="", cluster_id="k"}[1h]) + sum_over_time(DCGM_FI_PROF_GR_ENGINE_ACTIVE{container!="", cluster_id="k"}[1h]) or sum_over_time(DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO{container!="", cluster_id="k"}[1h]) or sum_over_time(DCGM_FI_PROF_GR_ENGINE_ACTIVE{container!="", cluster_id="k"}[1h])) / (count_over_time(DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO{container!="", cluster_id="k"}[1h]) + count_over_time(DCGM_FI_PROF_GR_ENGINE_ACTIVE{container!="", cluster_id="k"}[1h]) or count_over_time(DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO{container!="", cluster_id="k"}[1h]) or count_over_time(DCGM_FI_PROF_GR_ENGINE_ACTIVE{container!="", cluster_id="k"}[1h]))) by (UUID, pod_uid, container, cluster_id)`,
		},
		{
			name: "QueryDCGMContainerUsageMax",
			run: func(q *PrometheusMetricsQuerier) error {
				_, err := q.QueryDCGMContainerUsageMax(start, end).Await()
				return err
			},
			want: `max((max_over_time(DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO{container!="", cluster_id="k"}[1h]) >= max_over_time(DCGM_FI_PROF_GR_ENGINE_ACTIVE{container!="", cluster_id="k"}[1h]) or max_over_time(DCGM_FI_PROF_GR_ENGINE_ACTIVE{container!="", cluster_id="k"}[1h]) or max_over_time(DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO{container!="", cluster_id="k"}[1h]))) by (UUID, pod_uid, container, cluster_id)`,
		},
		{
			name: "QueryGPUInfo",
			run: func(q *PrometheusMetricsQuerier) error {
				_, err := q.QueryGPUInfo(start, end).Await()
				return err
			},
			want: `avg(avg_over_time(DCGM_FI_DEV_DEC_UTIL_RATIO{container!="",cluster_id="k"}[1h]) or avg_over_time(DCGM_FI_DEV_DEC_UTIL{container!="",cluster_id="k"}[1h])) by (container, pod, namespace, device, modelName, UUID, pod_uid, cluster_id)`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := &recordingPromClient{}
			cfg := &OpenCostPrometheusConfig{
				ClusterLabel:          "cluster_id",
				ClusterFilter:         `cluster_id="k"`,
				DataResolutionMinutes: 5,
			}
			querier := newPrometheusMetricsQuerier(cfg, client, NewContextFactory(client, cfg))

			if err := tc.run(querier); err != nil {
				t.Fatalf("query returned error: %v", err)
			}

			queries := client.recorded()
			if len(queries) != 1 {
				t.Fatalf("expected 1 query, got %d: %v", len(queries), queries)
			}
			if queries[0] != tc.want {
				t.Errorf("query = %s\nwant    %s", queries[0], tc.want)
			}
		})
	}
}
