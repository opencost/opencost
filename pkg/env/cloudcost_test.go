package env

import (
	"testing"

	"github.com/opencost/opencost/core/pkg/env"
)

func TestGetCloudCostConfigPath(t *testing.T) {
	tests := []struct {
		name string
		want string
		pre  func()
	}{
		{
			name: "Ensure the default value is 'cloud-integration.json'",
			want: "/var/configs/cloud-integration.json",
		},
		{
			name: "Ensure the value is 'cloud-integration.json' when CLOUD_COST_CONFIG_PATH is set to ''",
			want: "/test/cloud-integration.json",
			pre: func() {
				env.Set(env.ConfigPathEnvVar, "/test")
			},
		},
	}
	for _, tt := range tests {
		if tt.pre != nil {
			tt.pre()
		}
		t.Run(tt.name, func(t *testing.T) {
			if got := GetCloudCostConfigPath(); got != tt.want {
				t.Errorf("GetCloudCostConfigPath() = %v, want %v", got, tt.want)
			}
		})
	}

}

func TestGetCloudCostIntervals(t *testing.T) {
	getters := []struct {
		name         string
		envVar       string
		get          func() int
		defaultValue int
	}{
		{"GetCloudCostMonthToDateInterval", CloudCostMonthToDateIntervalVar, GetCloudCostMonthToDateInterval, 6},
		{"GetCloudCostRefreshRateHours", CloudCostRefreshRateHoursEnvVar, GetCloudCostRefreshRateHours, 6},
		{"GetCloudCostQueryWindowDays", CloudCostQueryWindowDaysEnvVar, GetCloudCostQueryWindowDays, 7},
	}
	for _, g := range getters {
		tests := []struct {
			name  string
			value string
			want  int
		}{
			{"unset uses default", "", g.defaultValue},
			{"explicit", "3", 3},
			{"garbage uses default", "many", g.defaultValue},
			{"zero uses default", "0", g.defaultValue},
			{"negative uses default", "-2", g.defaultValue},
		}
		for _, tt := range tests {
			t.Run(g.name+"/"+tt.name, func(t *testing.T) {
				t.Setenv(g.envVar, tt.value)
				if got := g.get(); got != tt.want {
					t.Errorf("%s() = %v, want %v", g.name, got, tt.want)
				}
			})
		}
	}
}

func TestGetCloudCostPvRetention(t *testing.T) {
	tests := []struct {
		name string
		want int
		pre  func()
	}{
		{
			name: "Ensure the default value is '2'",
			want: 2,
		},
		{
			name: "Ensure the value is 7 when CLOUD_COST_PVC_RETENTION is set to '7'",
			want: 7,
			pre: func() {
				env.Set(CloudCostPvRetentionEnvVar, "7")
			},
		},
	}
	for _, tt := range tests {
		if tt.pre != nil {
			tt.pre()
		}
		t.Run(tt.name, func(t *testing.T) {
			if got := GetCloudCostPvRetention(); got != tt.want {
				t.Errorf("GetCloudCostPvRetention() = %v, want %v", got, tt.want)
			}
		})
	}
}
