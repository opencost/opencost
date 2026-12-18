package bingen

import "time"

// SetupMargin is the time the native check needs before the observed hour begins.
const SetupMargin = 10 * time.Minute

// TargetHourStart is the start of the hour the native check observes.
// It reports false when no suitable hour remains in now's UTC day.
//
// Setup must finish before the hour begins, so a start inside the last SetupMargin
// of an hour skips that hour. The replay covers one UTC day, so the target stays on
// now's UTC day. The first hour has no earlier history to initialize from, and the
// 23:00 hour ends at midnight, when newly exported windows extend beyond the replay.
func TargetHourStart(now time.Time) (time.Time, bool) {
	now = now.UTC()
	start := now.Truncate(time.Hour).Add(time.Hour)
	for start.Sub(now) < SetupMargin {
		start = start.Add(time.Hour)
	}
	if start.Year() != now.Year() || start.YearDay() != now.YearDay() || start.Hour() == 23 {
		return time.Time{}, false
	}
	return start, true
}
