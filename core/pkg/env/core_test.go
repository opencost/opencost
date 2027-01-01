package env

import (
	"testing"
	"time"
)

func TestGetMaxQueryWindow(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  time.Duration
	}{
		{"unset uses default", "", DefaultMaxQueryWindow},
		{"days", "30d", 30 * 24 * time.Hour},
		{"hours", "48h", 48 * time.Hour},
		{"garbage uses default", "forever", DefaultMaxQueryWindow},
		{"zero uses default", "0", DefaultMaxQueryWindow},
		{"negative uses default", "-1h", DefaultMaxQueryWindow},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(MaxQueryWindowEnvVar, tt.value)
			if got := GetMaxQueryWindow(); got != tt.want {
				t.Errorf("GetMaxQueryWindow() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestGetMaxQuerySteps(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  int
	}{
		{"unset uses default", "", DefaultMaxQuerySteps},
		{"explicit", "50", 50},
		{"garbage uses default", "many", DefaultMaxQuerySteps},
		{"zero uses default", "0", DefaultMaxQuerySteps},
		{"negative uses default", "-5", DefaultMaxQuerySteps},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(MaxQueryStepsEnvVar, tt.value)
			if got := GetMaxQuerySteps(); got != tt.want {
				t.Errorf("GetMaxQuerySteps() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestGetMaxDecompressedBytes(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  int64
	}{
		{"unset uses default", "", DefaultMaxDecompressedBytes},
		{"explicit", "1048576", 1048576},
		{"garbage uses default", "lots", DefaultMaxDecompressedBytes},
		{"zero uses default", "0", DefaultMaxDecompressedBytes},
		{"negative uses default", "-1", DefaultMaxDecompressedBytes},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(MaxDecompressedBytesEnvVar, tt.value)
			if got := GetMaxDecompressedBytes(); got != tt.want {
				t.Errorf("GetMaxDecompressedBytes() = %v, want %v", got, tt.want)
			}
		})
	}
}
