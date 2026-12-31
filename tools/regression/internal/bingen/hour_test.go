package bingen

import (
	"testing"
	"time"
)

// Source: test_validators.py NativeTargetHourTest.test_target_leaves_setup_time_and_stays_inside_the_replayed_day.
func TestTargetHourStart(t *testing.T) {
	utc := time.UTC
	cases := []struct {
		now  time.Time
		want time.Time
		ok   bool
	}{
		{time.Date(2026, 12, 16, 10, 5, 0, 0, utc), time.Date(2026, 12, 16, 11, 0, 0, 0, utc), true},
		{time.Date(2026, 12, 16, 10, 49, 59, 0, utc), time.Date(2026, 12, 16, 11, 0, 0, 0, utc), true},
		{time.Date(2026, 12, 16, 10, 50, 1, 0, utc), time.Date(2026, 12, 16, 12, 0, 0, 0, utc), true},
		{time.Date(2026, 12, 16, 0, 5, 0, 0, utc), time.Date(2026, 12, 16, 1, 0, 0, 0, utc), true},
		{time.Date(2026, 12, 16, 21, 49, 0, 0, utc), time.Date(2026, 12, 16, 22, 0, 0, 0, utc), true},
		{time.Date(2026, 12, 16, 21, 51, 0, 0, utc), time.Time{}, false},
		{time.Date(2026, 12, 16, 22, 30, 0, 0, utc), time.Time{}, false},
		{time.Date(2026, 12, 16, 23, 15, 0, 0, utc), time.Time{}, false},
		{time.Date(2026, 12, 16, 23, 59, 0, 0, utc), time.Time{}, false},
	}
	for _, tc := range cases {
		got, ok := TargetHourStart(tc.now)
		if ok != tc.ok || !got.Equal(tc.want) {
			t.Errorf("TargetHourStart(%s) = %s, %v; want %s, %v", tc.now, got, ok, tc.want, tc.ok)
		}
	}
}
