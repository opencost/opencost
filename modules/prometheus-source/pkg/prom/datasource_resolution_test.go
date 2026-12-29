package prom

import (
	"testing"
	"time"
)

func TestPrometheusDataSourceQueryResolution(t *testing.T) {
	tests := []struct {
		name string
		cfg  *OpenCostPrometheusConfig
		want time.Duration
	}{
		{
			name: "nil config",
			cfg:  nil,
			want: 0,
		},
		{
			name: "non-whole-minute 90s rounds down to 1m via DataResolutionMinutes",
			cfg: &OpenCostPrometheusConfig{
				DataResolution:        90 * time.Second,
				DataResolutionMinutes: 1,
			},
			want: 1 * time.Minute,
		},
		{
			name: "sub-minute 30s clamps to 1m minimum",
			cfg: &OpenCostPrometheusConfig{
				DataResolution:        30 * time.Second,
				DataResolutionMinutes: 0,
			},
			want: 1 * time.Minute,
		},
		{
			name: "7m resolution preserved",
			cfg: &OpenCostPrometheusConfig{
				DataResolution:        7 * time.Minute,
				DataResolutionMinutes: 7,
			},
			want: 7 * time.Minute,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pds := &PrometheusDataSource{promConfig: tc.cfg}
			if got := pds.QueryResolution(); got != tc.want {
				t.Errorf("QueryResolution() = %v, want %v", got, tc.want)
			}
		})
	}
}
