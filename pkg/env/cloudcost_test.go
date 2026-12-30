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

func TestGetCustomCostQueryWindows(t *testing.T) {
	tests := []struct {
		name      string
		days      string
		hours     string
		wantDays  int
		wantHours int
	}{
		{
			name:      "Ensure the defaults are 7 days and 1 hour",
			wantDays:  7,
			wantHours: 1,
		},
		{
			name:      "Ensure CUSTOM_COST_QUERY_WINDOW_DAYS does not change the hourly window",
			days:      "14",
			wantDays:  14,
			wantHours: 1,
		},
		{
			name:      "Ensure CUSTOM_COST_QUERY_WINDOW_HOURS does not change the daily window",
			hours:     "6",
			wantDays:  7,
			wantHours: 6,
		},
		{
			name:      "Ensure each window reads its own value when both are set",
			days:      "14",
			hours:     "6",
			wantDays:  14,
			wantHours: 6,
		},
		{
			name:      "Ensure an invalid CUSTOM_COST_QUERY_WINDOW_HOURS falls back to 1",
			days:      "14",
			hours:     "six",
			wantDays:  14,
			wantHours: 1,
		},
		{
			name:      "Ensure a zero CUSTOM_COST_QUERY_WINDOW_HOURS falls back to 1",
			hours:     "0",
			wantDays:  7,
			wantHours: 1,
		},
		{
			name:      "Ensure a negative CUSTOM_COST_QUERY_WINDOW_HOURS falls back to 1",
			hours:     "-1",
			wantDays:  7,
			wantHours: 1,
		},
		{
			name:      "Ensure an invalid CUSTOM_COST_QUERY_WINDOW_DAYS falls back to 7",
			days:      "seven",
			hours:     "6",
			wantDays:  7,
			wantHours: 6,
		},
		{
			name:      "Ensure a zero CUSTOM_COST_QUERY_WINDOW_DAYS falls back to 7",
			days:      "0",
			wantDays:  7,
			wantHours: 1,
		},
		{
			name:      "Ensure a negative CUSTOM_COST_QUERY_WINDOW_DAYS falls back to 7",
			days:      "-1",
			wantDays:  7,
			wantHours: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// An empty value reads the same as an unset one.
			t.Setenv(CustomCostQueryWindowDaysEnvVar, tt.days)
			t.Setenv(CustomCostQueryWindowHoursEnvVar, tt.hours)

			if got := GetCustomCostQueryWindowDays(); got != tt.wantDays {
				t.Errorf("GetCustomCostQueryWindowDays() = %v, want %v", got, tt.wantDays)
			}
			if got := GetCustomCostQueryWindowHours(); got != tt.wantHours {
				t.Errorf("GetCustomCostQueryWindowHours() = %v, want %v", got, tt.wantHours)
			}
		})
	}
}
