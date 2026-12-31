package opencost

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/opencost/opencost/core/pkg/util/timeutil"

	"github.com/opencost/opencost/core/pkg/env"
)

const (
	ThanosEnabledEnvVarName = "THANOS_ENABLED"
	UtcOffsetEnvVarName     = "UTC_OFFSET"
)

func TestWeeklyRounding(t *testing.T) {
	for _, loc := range []*time.Location{
		time.UTC,
		time.FixedZone("IST", 5*3600+30*60),
		time.FixedZone("MST", -7*3600),
	} {
		t.Run(loc.String(), func(t *testing.T) {
			start := time.Date(2024, time.March, 10, 0, 0, 0, 0, loc)
			input := start.Add(30 * time.Minute)
			if got := RoundBack(input, timeutil.Week); got != start {
				t.Errorf("RoundBack = %v, want %v", got, start)
			}
			if got := RoundForward(start, timeutil.Week); got != start {
				t.Errorf("RoundForward at boundary = %v, want %v", got, start)
			}
		})
	}
}

func TestWeeklyRoundingAcrossDST(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Skip(err)
	}
	input := time.Date(2024, time.March, 11, 12, 0, 0, 0, loc)
	want := time.Date(2024, time.March, 17, 0, 0, 0, 0, loc)
	if got := RoundForward(input, timeutil.Week); got != want {
		t.Errorf("RoundForward = %v, want %v", got, want)
	}
}

func TestWeeklyRoundingSkippedMidnight(t *testing.T) {
	loc, err := time.LoadLocation("America/Santiago")
	if err != nil {
		t.Skip(err)
	}
	// On September 8 the clock jumps from Saturday 23:59:59 to Sunday 01:00.
	start := time.Date(2024, time.September, 8, 1, 0, 0, 0, loc)
	late := time.Date(2024, time.September, 14, 23, 30, 0, 0, loc)
	next := time.Date(2024, time.September, 15, 0, 0, 0, 0, loc)
	if got := RoundBack(late, timeutil.Week); !got.Equal(start) {
		t.Errorf("RoundBack = %v, want %v", got, start)
	}
	if got := RoundForward(late, timeutil.Week); !got.Equal(next) {
		t.Errorf("RoundForward = %v, want %v", got, next)
	}
	for _, input := range []time.Time{start.Add(-time.Minute), start} {
		if got := RoundForward(input, timeutil.Week); !got.Equal(start) {
			t.Errorf("RoundForward(%v) = %v, want %v", input, got, start)
		}
	}
}

func TestWeeklyRoundingRepeatedMidnight(t *testing.T) {
	loc, err := time.LoadLocation("Asia/Chita")
	if err != nil {
		t.Skip(err)
	}
	// On October 26 the clock moved from 02:00 +10 back to 00:00 +08.
	first := time.Date(2014, time.October, 25, 14, 0, 0, 0, time.UTC).In(loc)
	second := first.Add(2 * time.Hour)
	for _, input := range []time.Time{first.Add(30 * time.Minute), second} {
		if got := RoundBack(input, timeutil.Week); !got.Equal(first) {
			t.Errorf("RoundBack(%v) = %v, want %v", input, got, first)
		}
	}
	for _, input := range []time.Time{first.Add(-time.Minute), first} {
		if got := RoundForward(input, timeutil.Week); !got.Equal(first) {
			t.Errorf("RoundForward(%v) = %v, want %v", input, got, first)
		}
	}
}

func TestWeeklyRoundingRollbackIntoSaturday(t *testing.T) {
	loc, err := time.LoadLocation("America/St_Johns")
	if err != nil {
		t.Skip(err)
	}
	// On November 1, 2009, 00:01 became 23:01 on the preceding Saturday.
	first := time.Date(2009, time.November, 1, 2, 30, 0, 0, time.UTC).In(loc)
	previous := time.Date(2009, time.October, 25, 0, 0, 0, 0, loc)
	next := time.Date(2009, time.November, 8, 0, 0, 0, 0, loc)
	for _, tc := range []struct {
		input, back, forward time.Time
	}{
		{first.Add(-30 * time.Minute), previous, first}, // first Saturday 23:30
		{first, first, first},
		{first.Add(30 * time.Minute), first, next}, // repeated Saturday 23:30
		{first.Add(time.Hour), first, next},        // repeated Sunday midnight
	} {
		if got := RoundBack(tc.input, timeutil.Week); !got.Equal(tc.back) {
			t.Errorf("RoundBack(%v) = %v, want %v", tc.input, got, tc.back)
		}
		if got := RoundForward(tc.input, timeutil.Week); !got.Equal(tc.forward) {
			t.Errorf("RoundForward(%v) = %v, want %v", tc.input, got, tc.forward)
		}
	}
}

func TestRoundBack(t *testing.T) {
	boulder := time.FixedZone("Boulder", -7*60*60)
	beijing := time.FixedZone("Beijing", 8*60*60)

	to := time.Date(2020, time.January, 1, 0, 0, 0, 0, boulder)
	tb := RoundBack(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 1, 0, 0, 0, 0, boulder)) {
		t.Fatalf("RoundBack: expected 2020-01-01T00:00:00-07:00; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 0, 0, 1, 0, boulder)
	tb = RoundBack(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 1, 0, 0, 0, 0, boulder)) {
		t.Fatalf("RoundBack: expected 2020-01-01T00:00:00-07:00; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 12, 37, 48, 0, boulder)
	tb = RoundBack(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 1, 0, 0, 0, 0, boulder)) {
		t.Fatalf("RoundBack: expected 2020-01-01T00:00:00-07:00; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 23, 37, 48, 0, boulder)
	tb = RoundBack(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 1, 0, 0, 0, 0, boulder)) {
		t.Fatalf("RoundBack: expected 2020-01-01T00:00:00-07:00; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 0, 0, 0, 0, beijing)
	tb = RoundBack(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 1, 0, 0, 0, 0, beijing)) {
		t.Fatalf("RoundBack: expected 2020-01-01T00:00:00+08:00; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 0, 0, 1, 0, beijing)
	tb = RoundBack(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 1, 0, 0, 0, 0, beijing)) {
		t.Fatalf("RoundBack: expected 2020-01-01T00:00:00+08:00; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 12, 37, 48, 0, beijing)
	tb = RoundBack(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 1, 0, 0, 0, 0, beijing)) {
		t.Fatalf("RoundBack: expected 2020-01-01T00:00:00+08:00; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 23, 59, 59, 0, beijing)
	tb = RoundBack(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 1, 0, 0, 0, 0, beijing)) {
		t.Fatalf("RoundBack: expected 2020-01-01T00:00:00+08:00; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC)
	tb = RoundBack(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("RoundBack: expected 2020-01-01T00:00:00Z; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 0, 0, 1, 0, time.UTC)
	tb = RoundBack(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("RoundBack: expected 2020-01-01T00:00:00Z; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 12, 37, 48, 0, time.UTC)
	tb = RoundBack(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("RoundBack: expected 2020-01-01T00:00:00Z; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 23, 59, 0, 0, time.UTC)
	tb = RoundBack(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("RoundBack: expected 2020-01-01T00:00:00Z; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 23, 59, 0, 0, time.UTC)
	tb = RoundBack(to, timeutil.Week)
	if !tb.Equal(time.Date(2019, time.December, 29, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("RoundForward: expected 2019-12-29T00:00:00Z; actual %s", tb)
	}
}

func TestRoundForward(t *testing.T) {
	boulder := time.FixedZone("Boulder", -7*60*60)
	beijing := time.FixedZone("Beijing", 8*60*60)

	to := time.Date(2020, time.January, 1, 0, 0, 0, 0, boulder)
	tb := RoundForward(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 1, 0, 0, 0, 0, boulder)) {
		t.Fatalf("RoundForward: expected 2020-01-01T00:00:00-07:00; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 0, 0, 1, 0, boulder)
	tb = RoundForward(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 2, 0, 0, 0, 0, boulder)) {
		t.Fatalf("RoundForward: expected 2020-01-02T00:00:00-07:00; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 12, 37, 48, 0, boulder)
	tb = RoundForward(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 2, 0, 0, 0, 0, boulder)) {
		t.Fatalf("RoundForward: expected 2020-01-02T00:00:00-07:00; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 23, 37, 48, 0, boulder)
	tb = RoundForward(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 2, 0, 0, 0, 0, boulder)) {
		t.Fatalf("RoundForward: expected 2020-01-02T00:00:00-07:00; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 0, 0, 0, 0, beijing)
	tb = RoundForward(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 1, 0, 0, 0, 0, beijing)) {
		t.Fatalf("RoundForward: expected 2020-01-01T00:00:00+08:00; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 0, 0, 1, 0, beijing)
	tb = RoundForward(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 2, 0, 0, 0, 0, beijing)) {
		t.Fatalf("RoundForward: expected 2020-01-02T00:00:00+08:00; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 12, 37, 48, 0, beijing)
	tb = RoundForward(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 2, 0, 0, 0, 0, beijing)) {
		t.Fatalf("RoundForward: expected 2020-01-02T00:00:00+08:00; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 23, 59, 59, 0, beijing)
	tb = RoundForward(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 2, 0, 0, 0, 0, beijing)) {
		t.Fatalf("RoundForward: expected 2020-01-02T00:00:00+08:00; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC)
	tb = RoundForward(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("RoundForward: expected 2020-01-01T00:00:00Z; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 0, 0, 1, 0, time.UTC)
	tb = RoundForward(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 2, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("RoundForward: expected 2020-01-02T00:00:00Z; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 12, 37, 48, 0, time.UTC)
	tb = RoundForward(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 2, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("RoundForward: expected 2020-01-02T00:00:00Z; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 23, 59, 0, 0, time.UTC)
	tb = RoundForward(to, 24*time.Hour)
	if !tb.Equal(time.Date(2020, time.January, 2, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("RoundForward: expected 2020-01-02T00:00:00Z; actual %s", tb)
	}

	to = time.Date(2020, time.January, 1, 23, 59, 0, 0, time.UTC)
	tb = RoundForward(to, timeutil.Week)
	if !tb.Equal(time.Date(2020, time.January, 5, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("RoundForward: expected 2020-01-05T00:00:00Z; actual %s", tb)
	}

	to = time.Date(2020, time.January, 5, 23, 59, 0, 0, time.UTC)
	tb = RoundForward(to, timeutil.Week)
	if !tb.Equal(time.Date(2020, time.January, 12, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("RoundForward: expected 2020-01-05T00:00:00Z; actual %s", tb)
	}

	to = time.Date(2020, time.January, 5, 0, 0, 0, 0, time.UTC)
	tb = RoundForward(to, timeutil.Week)
	if !tb.Equal(time.Date(2020, time.January, 5, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("RoundForward: expected 2020-01-05T00:00:00Z; actual %s", tb)
	}
}

func TestParseWindowUTC(t *testing.T) {
	now := time.Now().UTC()

	// "today" should span Now() and not produce an error
	today, err := ParseWindowUTC("today")
	if err != nil {
		t.Fatalf(`unexpected error parsing "today": %s`, err)
	}
	if today.Duration().Hours() != 24 {
		t.Fatalf(`expect: window "today" to have duration 24 hour; actual: %f hours`, today.Duration().Hours())
	}
	if !today.Contains(time.Now().UTC()) {
		t.Fatalf(`expect: window "today" to contain now; actual: %s`, today)
	}

	// "yesterday" should span Now() and not produce an error
	yesterday, err := ParseWindowUTC("yesterday")
	if err != nil {
		t.Fatalf(`unexpected error parsing "yesterday": %s`, err)
	}
	if yesterday.Duration().Hours() != 24 {
		t.Fatalf(`expect: window "yesterday" to have duration 24 hour; actual: %f hours`, yesterday.Duration().Hours())
	}
	if !yesterday.End().Before(time.Now().UTC()) {
		t.Fatalf(`expect: window "yesterday" to end before now; actual: %s ends after %s`, yesterday, time.Now().UTC())
	}

	week, err := ParseWindowUTC("week")
	hoursThisWeek := float64(time.Now().UTC().Weekday()) * 24.0
	if err != nil {
		t.Fatalf(`unexpected error parsing "week": %s`, err)
	}
	if week.Duration().Hours() < hoursThisWeek {
		t.Fatalf(`expect: window "week" to have at least %f hours; actual: %f hours`, hoursThisWeek, week.Duration().Hours())
	}
	if week.End().After(time.Now().UTC()) {
		t.Fatalf(`expect: window "week" to end before now; actual: %s ends after %s`, week, time.Now().UTC())
	}

	month, err := ParseWindowUTC("month")
	hoursThisMonth := float64(time.Now().UTC().Day()) * 24.0
	if err != nil {
		t.Fatalf(`unexpected error parsing "month": %s`, err)
	}
	if month.Duration().Hours() > hoursThisMonth || month.Duration().Hours() < (hoursThisMonth-24.0) {
		t.Fatalf(`expect: window "month" to have approximately %f hours; actual: %f hours`, hoursThisMonth, month.Duration().Hours())
	}

	// this test fails periodically if execution is so fast that time.Now() during the condition
	// check is the same as the end of the current month time computed by ParseWindowUTC
	// so we add one nanosecond to sure time.Now() is later than when invoked earlier
	if !month.End().Before(time.Now().UTC().Add(time.Nanosecond)) {
		t.Fatalf(`expect: window "month" to end before now; actual: %s ends after %s`, month, time.Now().UTC())
	}

	lastweek, err := ParseWindowUTC("lastweek")
	if err != nil {
		t.Fatalf(`unexpected error parsing "lastweek": %s`, err)
	}

	// Verify lastweek window spans exactly 7 days
	if lastweek.Duration().Hours() != 7*24 {
		t.Fatalf(`expect: window "lastweek" to have duration 7 days; actual: %f hours`, lastweek.Duration().Hours())
	}

	// Verify lastweek starts on a Sunday (weekday 0)
	if lastweek.Start().Weekday() != time.Sunday {
		t.Fatalf(`expect: window "lastweek" to start on Sunday; actual: %s starts on %s`, lastweek, lastweek.Start().Weekday())
	}

	// Verify lastweek ends on a Saturday (should be 7 days after start)
	expectedEnd := lastweek.Start().Add(7 * 24 * time.Hour)
	if !lastweek.End().Equal(expectedEnd) {
		t.Fatalf(`expect: window "lastweek" to end 7 days after start; actual: start %s, end %s`, lastweek.Start(), lastweek.End())
	}

	// Verify lastweek ends before now
	if !lastweek.End().Before(time.Now().UTC()) {
		t.Fatalf(`expect: window "lastweek" to end before now; actual: %s ends after %s`, lastweek, time.Now().UTC())
	}

	lastmonth, err := ParseWindowUTC("lastmonth")
	monthMinHours := float64(24 * 28)
	monthMaxHours := float64(24 * 31)
	firstOfMonth := now.Truncate(time.Hour * 24).Add(-24 * time.Hour * time.Duration(now.Day()-1))
	if err != nil {
		t.Fatalf(`unexpected error parsing "lastmonth": %s`, err)
	}
	if lastmonth.Duration().Hours() > monthMaxHours || lastmonth.Duration().Hours() < monthMinHours {
		t.Fatalf(`expect: window "lastmonth" to have approximately %f hours; actual: %f hours`, hoursThisMonth, lastmonth.Duration().Hours())
	}
	if !lastmonth.End().Equal(firstOfMonth) {
		t.Fatalf(`expect: window "lastmonth" to end on the first of the current month; actual: %s doesn't end on %s`, lastmonth, firstOfMonth)
	}

	ago12h := time.Now().UTC().Add(-12 * time.Hour)
	ago24h := time.Now().UTC().Add(-24 * time.Hour)
	ago36h := time.Now().UTC().Add(-36 * time.Hour)
	ago60h := time.Now().UTC().Add(-60 * time.Hour)

	// "24h" should have 24 hour duration and not produce an error
	dur24h, err := ParseWindowUTC("24h")
	if err != nil {
		t.Fatalf(`unexpected error parsing "24h": %s`, err)
	}
	if dur24h.Duration().Hours() != 24 {
		t.Fatalf(`expect: window "24h" to have duration 24 hour; actual: %f hours`, dur24h.Duration().Hours())
	}
	if !dur24h.Contains(ago12h) {
		t.Fatalf(`expect: window "24h" to contain 12 hours ago; actual: %s doesn't contain %s`, dur24h, ago12h)
	}
	if dur24h.Contains(ago36h) {
		t.Fatalf(`expect: window "24h" to not contain 36 hours ago; actual: %s contains %s`, dur24h, ago36h)
	}

	// "2d" should have 2 day duration and not produce an error
	dur2d, err := ParseWindowUTC("2d")
	if err != nil {
		t.Fatalf(`unexpected error parsing "2d": %s`, err)
	}
	if dur2d.Duration().Hours() != 48 {
		t.Fatalf(`expect: window "2d" to have duration 48 hour; actual: %f hours`, dur2d.Duration().Hours())
	}
	if !dur2d.Contains(ago24h) {
		t.Fatalf(`expect: window "2d" to contain 24 hours ago; actual: %s doesn't contain %s`, dur2d, ago24h)
	}
	if dur2d.Contains(ago60h) {
		t.Fatalf(`expect: window "2d" to not contain 60 hours ago; actual: %s contains %s`, dur2d, ago60h)
	}

	// "24h offset 14h" should have 24 hour duration and not produce an error
	dur24hOff14h, err := ParseWindowUTC("24h offset 14h")
	if err != nil {
		t.Fatalf(`unexpected error parsing "24h offset 14h": %s`, err)
	}
	if dur24hOff14h.Duration().Hours() != 24 {
		t.Fatalf(`expect: window "24h offset 14h" to have duration 24 hour; actual: %f hours`, dur24hOff14h.Duration().Hours())
	}
	if dur24hOff14h.Contains(ago12h) {
		t.Fatalf(`expect: window "24h offset 14h" not to contain 12 hours ago; actual: %s contains %s`, dur24hOff14h, ago12h)
	}
	if !dur24hOff14h.Contains(ago36h) {
		t.Fatalf(`expect: window "24h offset 14h" to contain 36 hours ago; actual: %s does not contain %s`, dur24hOff14h, ago36h)
	}

	april152020, _ := time.Parse(time.RFC3339, "2020-04-15T00:00:00Z")
	april102020, _ := time.Parse(time.RFC3339, "2020-04-10T00:00:00Z")
	april052020, _ := time.Parse(time.RFC3339, "2020-04-05T00:00:00Z")

	// "2020-04-08T00:00:00Z,2020-04-12T00:00:00Z" should have 96 hour duration and not produce an error
	april8to12, err := ParseWindowUTC("2020-04-08T00:00:00Z,2020-04-12T00:00:00Z")
	if err != nil {
		t.Fatalf(`unexpected error parsing "2020-04-08T00:00:00Z,2020-04-12T00:00:00Z": %s`, err)
	}
	if april8to12.Duration().Hours() != 96 {
		t.Fatalf(`expect: window %s to have duration 96 hour; actual: %f hours`, april8to12, april8to12.Duration().Hours())
	}
	if !april8to12.Contains(april102020) {
		t.Fatalf(`expect: window April 8-12 to contain April 10; actual: %s doesn't contain %s`, april8to12, april102020)
	}
	if april8to12.Contains(april052020) {
		t.Fatalf(`expect: window April 8-12 to not contain April 5; actual: %s contains %s`, april8to12, april052020)
	}
	if april8to12.Contains(april152020) {
		t.Fatalf(`expect: window April 8-12 to not contain April 15; actual: %s contains %s`, april8to12, april152020)
	}

	march152020, _ := time.Parse(time.RFC3339, "2020-03-15T00:00:00Z")
	march102020, _ := time.Parse(time.RFC3339, "2020-03-10T00:00:00Z")
	march052020, _ := time.Parse(time.RFC3339, "2020-03-05T00:00:00Z")

	// "1583712000,1583884800" should have 48 hour duration and not produce an error
	march9to11, err := ParseWindowUTC("1583712000,1583884800")
	if err != nil {
		t.Fatalf(`unexpected error parsing "2020-04-08T00:00:00Z,2020-04-12T00:00:00Z": %s`, err)
	}
	if march9to11.Duration().Hours() != 48 {
		t.Fatalf(`expect: window %s to have duration 48 hour; actual: %f hours`, march9to11, march9to11.Duration().Hours())
	}
	if !march9to11.Contains(march102020) {
		t.Fatalf(`expect: window March 9-11 to contain March 10; actual: %s doesn't contain %s`, march9to11, march102020)
	}
	if march9to11.Contains(march052020) {
		t.Fatalf(`expect: window March 9-11 to not contain March 5; actual: %s contains %s`, march9to11, march052020)
	}
	if march9to11.Contains(march152020) {
		t.Fatalf(`expect: window March 9-11 to not contain March 15; actual: %s contains %s`, march9to11, march152020)
	}
}

func BenchmarkParseWindowUTC(b *testing.B) {
	for n := 0; n < b.N; n++ {
		_, err := ParseWindowUTC("2020-04-08T00:00:00Z,2020-04-12T00:00:00Z")
		if err != nil {
			b.Fatalf("error running benchmark: %s", err.Error())
		}
	}
}

func TestParseWindowWithOffsetString(t *testing.T) {
	// ParseWindowWithOffsetString should equal ParseWindowUTC when location == "UTC"
	// for all window string formats

	todayUTC, err := ParseWindowUTC("today")
	if err != nil {
		t.Fatalf(`unexpected error parsing "today": %s`, err)
	}
	todayTZ, err := ParseWindowWithOffsetString("today", "UTC")
	if err != nil {
		t.Fatalf(`unexpected error parsing "today": %s`, err)
	}
	if !todayUTC.ApproximatelyEqual(todayTZ, time.Millisecond) {
		t.Fatalf(`expect: window "today" UTC to equal "today" with timezone "UTC"; actual: %s not equal %s`, todayUTC, todayTZ)
	}

	yesterdayUTC, err := ParseWindowUTC("yesterday")
	if err != nil {
		t.Fatalf(`unexpected error parsing "yesterday": %s`, err)
	}
	yesterdayTZ, err := ParseWindowWithOffsetString("yesterday", "UTC")
	if err != nil {
		t.Fatalf(`unexpected error parsing "yesterday": %s`, err)
	}
	if !yesterdayUTC.ApproximatelyEqual(yesterdayTZ, time.Millisecond) {
		t.Fatalf(`expect: window "yesterday" UTC to equal "yesterday" with timezone "UTC"; actual: %s not equal %s`, yesterdayUTC, yesterdayTZ)
	}

	weekUTC, err := ParseWindowUTC("week")
	if err != nil {
		t.Fatalf(`unexpected error parsing "week": %s`, err)
	}
	weekTZ, err := ParseWindowWithOffsetString("week", "UTC")
	if err != nil {
		t.Fatalf(`unexpected error parsing "week": %s`, err)
	}
	if !weekUTC.ApproximatelyEqual(weekTZ, time.Millisecond) {
		t.Fatalf(`expect: window "week" UTC to equal "week" with timezone "UTC"; actual: %s not equal %s`, weekUTC, weekTZ)
	}

	monthUTC, err := ParseWindowUTC("month")
	if err != nil {
		t.Fatalf(`unexpected error parsing "month": %s`, err)
	}
	monthTZ, err := ParseWindowWithOffsetString("month", "UTC")
	if err != nil {
		t.Fatalf(`unexpected error parsing "month": %s`, err)
	}
	if !monthUTC.ApproximatelyEqual(monthTZ, time.Millisecond) {
		t.Fatalf(`expect: window "month" UTC to equal "month" with timezone "UTC"; actual: %s not equal %s`, monthUTC, monthTZ)
	}

	lastweekUTC, err := ParseWindowUTC("lastweek")
	if err != nil {
		t.Fatalf(`unexpected error parsing "lastweek": %s`, err)
	}
	lastweekTZ, err := ParseWindowWithOffsetString("lastweek", "UTC")
	if err != nil {
		t.Fatalf(`unexpected error parsing "lastweek": %s`, err)
	}
	if !lastweekUTC.ApproximatelyEqual(lastweekTZ, time.Millisecond) {
		t.Fatalf(`expect: window "lastweek" UTC to equal "lastweek" with timezone "UTC"; actual: %s not equal %s`, lastweekUTC, lastweekTZ)
	}

	lastmonthUTC, err := ParseWindowUTC("lastmonth")
	if err != nil {
		t.Fatalf(`unexpected error parsing "lastmonth": %s`, err)
	}
	lastmonthTZ, err := ParseWindowWithOffsetString("lastmonth", "UTC")
	if err != nil {
		t.Fatalf(`unexpected error parsing "lastmonth": %s`, err)
	}
	if !lastmonthUTC.ApproximatelyEqual(lastmonthTZ, time.Millisecond) {
		t.Fatalf(`expect: window "lastmonth" UTC to equal "lastmonth" with timezone "UTC"; actual: %s not equal %s`, lastmonthUTC, lastmonthTZ)
	}

	dur10mUTC, err := ParseWindowUTC("10m")
	if err != nil {
		t.Fatalf(`unexpected error parsing "10m": %s`, err)
	}
	dur10mTZ, err := ParseWindowWithOffsetString("10m", "UTC")
	if err != nil {
		t.Fatalf(`unexpected error parsing "10m": %s`, err)
	}
	if !dur10mUTC.ApproximatelyEqual(dur10mTZ, time.Millisecond) {
		t.Fatalf(`expect: window "10m" UTC to equal "10m" with timezone "UTC"; actual: %s not equal %s`, dur10mUTC, dur10mTZ)
	}

	dur24hUTC, err := ParseWindowUTC("24h")
	if err != nil {
		t.Fatalf(`unexpected error parsing "24h": %s`, err)
	}
	dur24hTZ, err := ParseWindowWithOffsetString("24h", "UTC")
	if err != nil {
		t.Fatalf(`unexpected error parsing "24h": %s`, err)
	}
	if !dur24hUTC.ApproximatelyEqual(dur24hTZ, time.Millisecond) {
		t.Fatalf(`expect: window "24h" UTC to equal "24h" with timezone "UTC"; actual: %s not equal %s`, dur24hUTC, dur24hTZ)
	}

	dur37dUTC, err := ParseWindowUTC("37d")
	if err != nil {
		t.Fatalf(`unexpected error parsing "37d": %s`, err)
	}
	dur37dTZ, err := ParseWindowWithOffsetString("37d", "UTC")
	if err != nil {
		t.Fatalf(`unexpected error parsing "37d": %s`, err)
	}
	if !dur37dUTC.ApproximatelyEqual(dur37dTZ, time.Millisecond) {
		t.Fatalf(`expect: window "37d" UTC to equal "37d" with timezone "UTC"; actual: %s not equal %s`, dur37dUTC, dur37dTZ)
	}

	// ParseWindowWithOffsetString should be the correct relative to ParseWindowUTC; i.e.
	// - for durations, the times should match, but the representations should differ
	//   by the number of hours offset
	// - for words like "today" and "yesterday", the times may not match, in which
	//   case, for example, "today" UTC-08:00 might equal "yesterday" UTC

	// fmtWindow only compares date and time to the minute, not second or
	// timezone. Helper for comparing timezone shifted windows.
	fmtWindow := func(w Window) string {
		s := "nil"
		if w.start != nil {
			s = w.start.Format("2006-01-02T15:04")
		}

		e := "nil"
		if w.end != nil {
			e = w.end.Format("2006-01-02T15:04")
		}
		return fmt.Sprintf("[%s, %s]", s, e)
	}

	// Test UTC-08:00 (California), UTC+03:00 (Moscow), UTC+12:00 (New Zealand), and UTC itself
	for _, offsetHrs := range []int{-8, 3, 12, 0} {
		offStr := fmt.Sprintf("+%02d:00", offsetHrs)
		if offsetHrs < 0 {
			offStr = fmt.Sprintf("-%02d:00", -offsetHrs)
		}
		off := time.Duration(offsetHrs) * time.Hour

		dur10mTZ, err = ParseWindowWithOffsetString("10m", offStr)
		if err != nil {
			t.Fatalf(`unexpected error parsing "10m": %s`, err)
		}
		if !dur10mTZ.ApproximatelyEqual(dur10mUTC, time.Second) {
			t.Fatalf(`expect: window "10m" UTC to equal "10m" with timezone "%s"; actual: %s not equal %s`, offStr, dur10mUTC, dur10mTZ)
		}
		if fmtWindow(dur10mTZ.Shift(-off)) != fmtWindow(dur10mUTC) {
			t.Fatalf(`expect: date, hour, and minute of window "10m" UTC to equal that of "10m" %s shifted by %s; actual: %s not equal %s`, offStr, off, fmtWindow(dur10mUTC), fmtWindow(dur10mTZ.Shift(-off)))
		}

		dur24hTZ, err = ParseWindowWithOffsetString("24h", offStr)
		if err != nil {
			t.Fatalf(`unexpected error parsing "24h": %s`, err)
		}
		if !dur24hTZ.ApproximatelyEqual(dur24hUTC, time.Second) {
			t.Fatalf(`expect: window "24h" UTC to equal "24h" with timezone "%s"; actual: %s not equal %s`, offStr, dur24hUTC, dur24hTZ)
		}
		if fmtWindow(dur24hTZ.Shift(-off)) != fmtWindow(dur24hUTC) {
			t.Fatalf(`expect: date, hour, and minute of window "24h" UTC to equal that of "24h" %s shifted by %s; actual: %s not equal %s`, offStr, off, fmtWindow(dur24hUTC), fmtWindow(dur24hTZ.Shift(-off)))
		}

		dur37dTZ, err = ParseWindowWithOffsetString("37d", offStr)
		if err != nil {
			t.Fatalf(`unexpected error parsing "37d": %s`, err)
		}
		if !dur37dTZ.ApproximatelyEqual(dur37dUTC, time.Second) {
			t.Fatalf(`expect: window "37d" UTC to equal "37d" with timezone "%s"; actual: %s not equal %s`, offStr, dur37dUTC, dur37dTZ)
		}
		if fmtWindow(dur37dTZ.Shift(-off)) != fmtWindow(dur37dUTC) {
			t.Fatalf(`expect: date, hour, and minute of window "37d" UTC to equal that of "37d" %s shifted by %s; actual: %s not equal %s`, offStr, off, fmtWindow(dur37dUTC), fmtWindow(dur37dTZ.Shift(-off)))
		}

		// "today" and "yesterday" should comply with the current day in each
		// respective timezone, depending on if it is ahead of, equal to, or
		// behind UTC at the given moment.

		todayTZ, err = ParseWindowWithOffsetString("today", offStr)
		if err != nil {
			t.Fatalf(`unexpected error parsing "today": %s`, err)
		}

		yesterdayTZ, err = ParseWindowWithOffsetString("yesterday", offStr)
		if err != nil {
			t.Fatalf(`unexpected error parsing "yesterday": %s`, err)
		}

		hoursSinceYesterdayUTC := time.Now().UTC().Sub(time.Now().UTC().Truncate(24.0 * time.Hour)).Hours()
		hoursUntilTomorrowUTC := 24.0 - hoursSinceYesterdayUTC
		aheadOfUTC := float64(offsetHrs)-hoursUntilTomorrowUTC > 0
		behindUTC := float64(offsetHrs)+hoursSinceYesterdayUTC < 0

		// yesterday in this timezone should equal today UTC
		if aheadOfUTC {
			if fmtWindow(yesterdayTZ) != fmtWindow(todayUTC) {
				t.Fatalf(`expect: window "today" UTC to equal "yesterday" with timezone "%s"; actual: %s not equal %s`, offStr, yesterdayTZ, todayUTC)
			}
		}

		// today in this timezone should equal yesterday UTC
		if behindUTC {
			if fmtWindow(todayTZ) != fmtWindow(yesterdayUTC) {
				t.Fatalf(`expect: window "today" UTC to equal "yesterday" with timezone "%s"; actual: %s not equal %s`, offStr, todayTZ, yesterdayUTC)
			}
		}

		// today in this timezone should equal today UTC, likewise for yesterday
		if !aheadOfUTC && !behindUTC {
			if fmtWindow(todayTZ) != fmtWindow(todayUTC) {
				t.Fatalf(`expect: window "today" UTC to equal "today" with timezone "%s"; actual: %s not equal %s`, offStr, todayTZ, todayUTC)
			}
			// yesterday in this timezone should equal yesterday UTC
			if fmtWindow(yesterdayTZ) != fmtWindow(yesterdayUTC) {
				t.Fatalf(`expect: window "yesterday" UTC to equal "yesterday" with timezone "%s"; actual: %s not equal %s`, offStr, yesterdayTZ, yesterdayUTC)
			}
		}
	}

}

func TestWindow_DurationOffsetStrings(t *testing.T) {
	w, err := ParseWindowUTC("1d")
	if err != nil {
		t.Fatalf(`unexpected error parsing "1d": %s`, err)
	}
	dur, off := w.DurationOffsetStrings()
	if dur != "1d" {
		t.Fatalf(`expect: window to be "1d"; actual: "%s"`, dur)
	}
	if off != "" {
		t.Fatalf(`expect: offset to be ""; actual: "%s"`, off)
	}

	w, err = ParseWindowUTC("3h")
	if err != nil {
		t.Fatalf(`unexpected error parsing "1d": %s`, err)
	}
	dur, off = w.DurationOffsetStrings()
	if dur != "3h" {
		t.Fatalf(`expect: window to be "3h"; actual: "%s"`, dur)
	}
	if off != "" {
		t.Fatalf(`expect: offset to be ""; actual: "%s"`, off)
	}

	w, err = ParseWindowUTC("10m")
	if err != nil {
		t.Fatalf(`unexpected error parsing "1d": %s`, err)
	}
	dur, off = w.DurationOffsetStrings()
	if dur != "10m" {
		t.Fatalf(`expect: window to be "10m"; actual: "%s"`, dur)
	}
	if off != "" {
		t.Fatalf(`expect: offset to be ""; actual: "%s"`, off)
	}

	w, err = ParseWindowUTC("1589448338,1589534798")
	if err != nil {
		t.Fatalf(`unexpected error parsing "1589448338,1589534798": %s`, err)
	}
	dur, off = w.DurationOffsetStrings()
	if dur != "1441m" {
		t.Fatalf(`expect: window to be "1441m"; actual: "%s"`, dur)
	}
	if off == "" {
		t.Fatalf(`expect: offset to not be ""; actual: "%s"`, off)
	}

	w, err = ParseWindowUTC("yesterday")
	if err != nil {
		t.Fatalf(`unexpected error parsing "1589448338,1589534798": %s`, err)
	}
	dur, _ = w.DurationOffsetStrings()
	if dur != "1d" {
		t.Fatalf(`expect: window to be "1d"; actual: "%s"`, dur)
	}
}

func TestParse_Window(t *testing.T) {
	now := time.Date(2024, time.May, 3, 8, 1, 4, 6, time.UTC)
	win, err := parseWindow("2h", now)
	if err != nil {
		t.Fatalf(`unexpected error parsing "2h": %s`, err)
	}

	expectedStart := time.Date(2024, time.May, 3, 7, 0, 0, 0, time.UTC)
	expectedEnd := time.Date(2024, time.May, 3, 9, 0, 0, 0, time.UTC)

	if !win.start.Equal(expectedStart) {
		t.Fatalf(`expect: window start to be %s; actual: %s`, expectedStart, win.start)
	}
	if !win.end.Equal(expectedEnd) {
		t.Fatalf(`expect: window end to be %s; actual: %s`, expectedEnd, win.end)
	}

	win, err = parseWindow("3d", now)
	if err != nil {
		t.Fatalf(`unexpected error parsing "3d": %s`, err)
	}

	expectedStart = time.Date(2024, time.May, 1, 0, 0, 0, 0, time.UTC)
	expectedEnd = time.Date(2024, time.May, 4, 0, 0, 0, 0, time.UTC)

	if !win.start.Equal(expectedStart) {
		t.Fatalf(`expect: window start to be %s; actual: %s`, expectedStart, win.start)
	}
	if !win.end.Equal(expectedEnd) {
		t.Fatalf(`expect: window end to be %s; actual: %s`, expectedEnd, win.end)
	}
}

// Every unit accepted by the offset part of a "<duration> offset <offset>"
// window must shift the end of the window back by exactly that much time.
func TestParse_WindowDurationOffset(t *testing.T) {
	now := time.Date(2024, time.May, 3, 8, 1, 4, 6, time.UTC)

	testCases := []struct {
		window        string
		expectedStart time.Time
		expectedEnd   time.Time
	}{
		{
			window:        "1d offset 30m",
			expectedStart: now.Add(-24*time.Hour - 30*time.Minute),
			expectedEnd:   now.Add(-30 * time.Minute),
		},
		{
			window:        "1d offset 2h",
			expectedStart: now.Add(-24*time.Hour - 2*time.Hour),
			expectedEnd:   now.Add(-2 * time.Hour),
		},
		{
			window:        "1d offset 3d",
			expectedStart: now.Add(-24*time.Hour - 3*24*time.Hour),
			expectedEnd:   now.Add(-3 * 24 * time.Hour),
		},
		{
			window:        "1d offset 1w",
			expectedStart: now.Add(-24*time.Hour - 7*24*time.Hour),
			expectedEnd:   now.Add(-7 * 24 * time.Hour),
		},
		{
			window:        "1w offset 2w",
			expectedStart: now.Add(-7*24*time.Hour - 14*24*time.Hour),
			expectedEnd:   now.Add(-14 * 24 * time.Hour),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.window, func(t *testing.T) {
			win, err := parseWindow(tc.window, now)
			if err != nil {
				t.Fatalf(`unexpected error parsing "%s": %s`, tc.window, err)
			}
			if !win.start.Equal(tc.expectedStart) {
				t.Errorf(`expect: window start to be %s; actual: %s`, tc.expectedStart, win.start)
			}
			if !win.end.Equal(tc.expectedEnd) {
				t.Errorf(`expect: window end to be %s; actual: %s`, tc.expectedEnd, win.end)
			}
		})
	}
}

func TestWindow_Duration(t *testing.T) {
	// Set-up and tear-down
	thanosEnabled := env.GetBool(ThanosEnabledEnvVarName, false)
	defer env.SetBool(ThanosEnabledEnvVarName, thanosEnabled)

	// Test for Prometheus (env.IsThanosEnabled() == false)
	env.SetBool(ThanosEnabledEnvVarName, false)
	if env.GetBool(ThanosEnabledEnvVarName, false) {
		t.Fatalf("expected env.IsThanosEnabled() == false")
	}

	now := time.Now().UTC()
	w, err := parseWindow("1d", now)
	if err != nil {
		t.Fatalf(`unexpected error parsing "1d": %s`, err)
	}
	if w.Duration() != 24*time.Hour {
		t.Fatalf(`expect: window to be 24 hours; actual: %s`, w.Duration())
	}

	w, err = ParseWindowUTC("2h")
	if err != nil {
		t.Fatalf(`unexpected error parsing "2h": %s`, err)
	}

	if w.Duration().String() != "2h0m0s" {
		t.Fatalf(`expect: window to be "2h"; actual: "%s"`, w.Duration().String())
	}
	w, err = ParseWindowUTC("10m")
	if err != nil {
		t.Fatalf(`unexpected error parsing "10m": %s`, err)
	}

	if w.Duration().String() != "10m0s" {
		t.Fatalf(`expect: window to be "10m"; actual: "%s"`, w.Duration().String())
	}

	w, err = ParseWindowUTC("1589448338,1589534798")
	if err != nil {
		t.Fatalf(`unexpected error parsing "1589448338,1589534798": %s`, err)
	}
	if w.Duration().String() != "24h1m0s" {
		t.Fatalf(`expect: window to be "24h1m0s"; actual: "%s"`, w.Duration().String())
	}

	w, err = ParseWindowUTC("yesterday")
	if err != nil {
		t.Fatalf(`unexpected error parsing "yesterday": %s`, err)
	}
	if w.Duration().String() != "24h0m0s" {
		t.Fatalf(`expect: window to be "24h0m0s"; actual: "%s"`, w.Duration().String())
	}

}

func TestWindow_Overlaps(t *testing.T) {
	t1 := time.Now().Round(time.Hour)
	t2 := t1.Add(time.Hour)
	t3 := t1.Add(30 * time.Minute)
	t4 := t1.Add(90 * time.Minute)
	t5 := t1.Add(2 * time.Hour)

	cases := []struct {
		window1  Window
		window2  Window
		expected bool
	}{
		{
			window1:  NewClosedWindow(t1, t2),
			window2:  NewClosedWindow(t3, t4),
			expected: true, // Overlapping windows
		},
		{
			window1:  NewClosedWindow(t1, t2),
			window2:  NewClosedWindow(t4, t5),
			expected: false, // Non-overlapping windows
		},
		{
			window1:  NewClosedWindow(t1, t5),
			window2:  NewClosedWindow(t2, t4),
			expected: true, // One window completely inside another
		},
		{
			window1:  NewWindow(nil, &t2),
			window2:  NewClosedWindow(t3, t4),
			expected: true, // Open window overlapping with closed window
		},
		{
			window1:  NewWindow(&t1, nil),
			window2:  NewClosedWindow(t2, t3),
			expected: true, // Open window overlapping with closed window
		},
		{
			window1:  NewWindow(nil, nil),
			window2:  NewClosedWindow(t1, t2),
			expected: true, // Completely open window overlaps any window
		},
	}

	for _, c := range cases {
		result := c.window1.Overlaps(c.window2)
		if result != c.expected {
			t.Errorf("Overlaps %s with %s, expected %v but got %v", c.window1, c.window2, c.expected, result)
		}
	}
}

func TestWindow_Contains(t *testing.T) {
	t1 := time.Now().Round(time.Hour)
	t2 := t1.Add(time.Hour)
	t3 := t1.Add(30 * time.Minute)
	t4 := t1.Add(2 * time.Hour)

	cases := []struct {
		window   Window
		time     time.Time
		expected bool
	}{
		{
			window:   NewClosedWindow(t1, t2),
			time:     t3,
			expected: true, // Time inside window
		},
		{
			window:   NewClosedWindow(t1, t2),
			time:     t4,
			expected: false, // Time after window
		},
		{
			window:   NewClosedWindow(t1, t2),
			time:     t1,
			expected: true, // Time at start of window
		},
		{
			window:   NewClosedWindow(t1, t2),
			time:     t2,
			expected: true, // Time at end of window (inclusive)
		},
		{
			window:   NewWindow(nil, &t2),
			time:     t1,
			expected: true, // Time in open-start window
		},
		{
			window:   NewWindow(&t1, nil),
			time:     t4,
			expected: true, // Time in open-end window
		},
	}

	for _, c := range cases {
		result := c.window.Contains(c.time)
		if result != c.expected {
			t.Errorf("Contains %s with %s, expected %v but got %v", c.window, c.time, c.expected, result)
		}
	}
}

func TestWindow_End(t *testing.T) {
	t1 := time.Now().Round(time.Hour)
	t2 := t1.Add(time.Hour)

	// Test closed window
	closedWindow := NewClosedWindow(t1, t2)
	end := closedWindow.End()
	if end == nil {
		t.Fatalf("Expected end time, got nil")
	}
	if !end.Equal(t2) {
		t.Errorf("Expected end time %s, got %s", t2, *end)
	}

	// Test open-end window
	openEndWindow := NewWindow(&t1, nil)
	end = openEndWindow.End()
	if end != nil {
		t.Errorf("Expected nil end time, got %s", *end)
	}
}

func TestWindow_Equal(t *testing.T) {
	t1 := time.Now().Round(time.Hour)
	t2 := t1.Add(time.Hour)

	cases := []struct {
		window1  Window
		window2  Window
		expected bool
	}{
		{
			window1:  NewClosedWindow(t1, t2),
			window2:  NewClosedWindow(t1, t2),
			expected: true, // Identical windows
		},
		{
			window1:  NewClosedWindow(t1, t2),
			window2:  NewClosedWindow(t1, t1.Add(30*time.Minute)),
			expected: false, // Different end times
		},
		{
			window1:  NewWindow(&t1, nil),
			window2:  NewWindow(&t1, nil),
			expected: true, // Identical open-end windows
		},
		{
			window1:  NewWindow(nil, &t2),
			window2:  NewWindow(&t1, &t2),
			expected: false, // Different start times (nil vs specific)
		},
		{
			window1:  NewWindow(nil, nil),
			window2:  NewWindow(nil, nil),
			expected: true, // Identical fully open windows
		},
	}

	for _, c := range cases {
		result := c.window1.Equal(c.window2)
		if result != c.expected {
			t.Errorf("Equal %s with %s, expected %v but got %v", c.window1, c.window2, c.expected, result)
		}
	}
}

func TestWindow_ExpandStart(t *testing.T) {
	t1 := time.Now().Round(time.Hour)
	t2 := t1.Add(time.Hour)
	t3 := t1.Add(-30 * time.Minute)

	cases := []struct {
		window   Window
		newStart time.Time
		expected Window
	}{
		{
			window:   NewClosedWindow(t1, t2),
			newStart: t3,
			expected: NewClosedWindow(t3, t2), // Earlier start time
		},
		{
			window:   NewClosedWindow(t1, t2),
			newStart: t1.Add(30 * time.Minute),
			expected: NewClosedWindow(t1, t2), // Later start time, should not change
		},
		{
			window:   NewWindow(nil, &t2),
			newStart: t3,
			expected: NewClosedWindow(t3, t2), // Set start time for open window
		},
	}

	for _, c := range cases {
		result := c.window.ExpandStart(c.newStart)
		if !result.Equal(c.expected) {
			t.Errorf("ExpandStart %s with %s, expected %s but got %s", c.window, c.newStart, c.expected, result)
		}
	}
}

func TestWindow_ExpandEnd(t *testing.T) {
	t1 := time.Now().Round(time.Hour)
	t2 := t1.Add(time.Hour)
	t3 := t1.Add(2 * time.Hour)

	cases := []struct {
		window   Window
		newEnd   time.Time
		expected Window
	}{
		{
			window:   NewClosedWindow(t1, t2),
			newEnd:   t3,
			expected: NewClosedWindow(t1, t3), // Later end time
		},
		{
			window:   NewClosedWindow(t1, t2),
			newEnd:   t1.Add(30 * time.Minute),
			expected: NewClosedWindow(t1, t2), // Earlier end time, should not change
		},
		{
			window:   NewWindow(&t1, nil),
			newEnd:   t3,
			expected: NewClosedWindow(t1, t3), // Set end time for open window
		},
	}

	for _, c := range cases {
		result := c.window.ExpandEnd(c.newEnd)
		if !result.Equal(c.expected) {
			t.Errorf("ExpandEnd %s with %s, expected %s but got %s", c.window, c.newEnd, c.expected, result)
		}
	}
}

func TestWindow_Expand(t *testing.T) {

	t1 := time.Now().Round(time.Hour)
	t2 := t1.Add(34 * time.Minute)
	t3 := t1.Add(50 * time.Minute)
	t4 := t1.Add(84 * time.Minute)

	cases := []struct {
		windowToExpand Window
		windowArgument Window

		expected Window
	}{
		{
			windowToExpand: NewClosedWindow(t1, t2),
			windowArgument: NewClosedWindow(t3, t4),

			expected: NewClosedWindow(t1, t4),
		},
		{
			windowToExpand: NewClosedWindow(t3, t4),
			windowArgument: NewClosedWindow(t1, t2),

			expected: NewClosedWindow(t1, t4),
		},
		{
			windowToExpand: NewClosedWindow(t1, t3),
			windowArgument: NewClosedWindow(t2, t4),

			expected: NewClosedWindow(t1, t4),
		},
		{
			windowToExpand: NewClosedWindow(t2, t4),
			windowArgument: NewClosedWindow(t1, t3),

			expected: NewClosedWindow(t1, t4),
		},
		{
			windowToExpand: Window{},
			windowArgument: NewClosedWindow(t1, t2),

			expected: NewClosedWindow(t1, t2),
		},
		{
			windowToExpand: NewWindow(nil, &t2),
			windowArgument: NewWindow(nil, &t3),

			expected: NewWindow(nil, &t3),
		},
		{
			windowToExpand: NewWindow(&t2, nil),
			windowArgument: NewWindow(&t1, nil),

			expected: NewWindow(&t1, nil),
		},
	}

	for _, c := range cases {
		result := c.windowToExpand.Expand(c.windowArgument)
		if !result.Equal(c.expected) {
			t.Errorf("Expand %s with %s, expected %s but got %s", c.windowToExpand, c.windowArgument, c.expected, result)
		}
	}
}

func TestWindow_Start(t *testing.T) {
	t1 := time.Now().Round(time.Hour)
	t2 := t1.Add(time.Hour)

	// Test closed window
	closedWindow := NewClosedWindow(t1, t2)
	if closedWindow.Start() == nil {
		t.Errorf("Start() should not return nil for closed window")
	}
	if !closedWindow.Start().Equal(t1) {
		t.Errorf("Start() = %s, expected %s", closedWindow.Start(), t1)
	}

	// Test open-start window
	openStartWindow := NewWindow(nil, &t2)
	if openStartWindow.Start() != nil {
		t.Errorf("Start() should return nil for open-start window, got %s", openStartWindow.Start())
	}

	// Test open-end window
	openEndWindow := NewWindow(&t1, nil)
	if openEndWindow.Start() == nil {
		t.Errorf("Start() should not return nil for open-end window")
	}
	if !openEndWindow.Start().Equal(t1) {
		t.Errorf("Start() = %s, expected %s", openEndWindow.Start(), t1)
	}

	// Test fully open window
	fullyOpenWindow := NewWindow(nil, nil)
	if fullyOpenWindow.Start() != nil {
		t.Errorf("Start() should return nil for fully open window, got %s", fullyOpenWindow.Start())
	}
}

func TestWindow_String(t *testing.T) {
	t1 := time.Date(2023, 1, 1, 12, 30, 45, 0, time.UTC)
	t2 := t1.Add(time.Hour)

	// Test closed window
	closedWindow := NewClosedWindow(t1, t2)
	expected := "[2023-01-01T12:30:45+0000, 2023-01-01T13:30:45+0000)"
	if closedWindow.String() != expected {
		t.Errorf("String() = %s, expected %s", closedWindow.String(), expected)
	}

	// Test open-start window
	openStartWindow := NewWindow(nil, &t2)
	expected = "[nil, 2023-01-01T13:30:45+0000)"
	if openStartWindow.String() != expected {
		t.Errorf("String() = %s, expected %s", openStartWindow.String(), expected)
	}

	// Test open-end window
	openEndWindow := NewWindow(&t1, nil)
	expected = "[2023-01-01T12:30:45+0000, nil)"
	if openEndWindow.String() != expected {
		t.Errorf("String() = %s, expected %s", openEndWindow.String(), expected)
	}

	// Test fully open window
	fullyOpenWindow := NewWindow(nil, nil)
	expected = "[nil, nil)"
	if fullyOpenWindow.String() != expected {
		t.Errorf("String() = %s, expected %s", fullyOpenWindow.String(), expected)
	}
}

func TestWindow_GetPercentInWindow(t *testing.T) {
	dayStart := time.Date(2022, 12, 6, 0, 0, 0, 0, time.UTC)
	dayEnd := dayStart.Add(timeutil.Day)
	window := NewClosedWindow(dayStart, dayEnd)

	testcases := map[string]struct {
		window    Window
		itemStart time.Time
		itemEnd   time.Time
		expected  float64
	}{
		"matching start/matching end": {
			window:    window,
			itemStart: dayStart,
			itemEnd:   dayEnd,
			expected:  1.0,
		},
		"matching start/contained end": {
			window:    window,
			itemStart: dayStart,
			itemEnd:   dayEnd.Add(-time.Hour * 6),
			expected:  1.0,
		},
		"contained start/matching end": {
			window:    window,
			itemStart: dayStart.Add(time.Hour * 6),
			itemEnd:   dayEnd,
			expected:  1.0,
		},
		"contained start/contained end": {
			window:    window,
			itemStart: dayStart.Add(time.Hour * 6),
			itemEnd:   dayEnd.Add(-time.Hour * 6),
			expected:  1.0,
		},
		"before start/contained end": {
			window:    window,
			itemStart: dayStart.Add(-time.Hour * 12),
			itemEnd:   dayEnd.Add(-time.Hour * 12),
			expected:  0.5,
		},
		"before start/before end": {
			window:    window,
			itemStart: dayStart.Add(-time.Hour * 24),
			itemEnd:   dayEnd.Add(-time.Hour * 24),
			expected:  0.0,
		},
		"contained start/after end": {
			window:    window,
			itemStart: dayStart.Add(time.Hour * 12),
			itemEnd:   dayEnd.Add(time.Hour * 12),
			expected:  0.5,
		},
		"after start/after end": {
			window:    window,
			itemStart: dayStart.Add(time.Hour * 24),
			itemEnd:   dayEnd.Add(time.Hour * 24),
			expected:  0.0,
		},
		"before start/after end": {
			window:    window,
			itemStart: dayStart.Add(-time.Hour * 12),
			itemEnd:   dayEnd.Add(time.Hour * 12),
			expected:  0.5,
		},
	}
	for name, tc := range testcases {
		t.Run(name, func(t *testing.T) {
			thatWindow := NewWindow(&tc.itemStart, &tc.itemEnd)
			if actual := tc.window.GetPercentInWindow(thatWindow); actual != tc.expected {
				t.Errorf("GetPercentInWindow() = %v, want %v", actual, tc.expected)
			}
		})
	}
}

func TestWindow_GetWindows(t *testing.T) {
	dayStart := time.Date(2022, 12, 6, 0, 0, 0, 0, time.UTC)
	dayEnd := dayStart.Add(timeutil.Day)
	loc, _ := time.LoadLocation("America/Vancouver")
	testCases := map[string]struct {
		start       time.Time
		end         time.Time
		windowSize  time.Duration
		expected    []Window
		expectedErr bool
	}{
		"mismatching tz": {
			start:       dayStart,
			end:         dayEnd.In(loc),
			windowSize:  time.Hour,
			expected:    nil,
			expectedErr: true,
		},
		"hour windows over 1 hours": {
			start:      dayStart,
			end:        dayStart.Add(time.Hour),
			windowSize: time.Hour,
			expected: []Window{
				NewClosedWindow(dayStart, dayStart.Add(time.Hour)),
			},
			expectedErr: false,
		},
		"hour windows over 3 hours": {
			start:      dayStart,
			end:        dayStart.Add(time.Hour * 3),
			windowSize: time.Hour,
			expected: []Window{
				NewClosedWindow(dayStart, dayStart.Add(time.Hour)),
				NewClosedWindow(dayStart.Add(time.Hour), dayStart.Add(time.Hour*2)),
				NewClosedWindow(dayStart.Add(time.Hour*2), dayStart.Add(time.Hour*3)),
			},
			expectedErr: false,
		},
		"hour windows off hour grid": {
			start:       dayStart.Add(time.Minute),
			end:         dayEnd.Add(time.Minute),
			windowSize:  time.Hour,
			expected:    nil,
			expectedErr: true,
		},
		"hour windows range not divisible by hour": {
			start:       dayStart,
			end:         dayStart.Add(time.Minute * 90),
			windowSize:  time.Hour,
			expected:    nil,
			expectedErr: true,
		},
		"day windows over 1 day": {
			start:      dayStart,
			end:        dayEnd,
			windowSize: timeutil.Day,
			expected: []Window{
				NewClosedWindow(dayStart, dayEnd),
			},
			expectedErr: false,
		},
		"day windows over 3 days": {
			start:      dayStart,
			end:        dayStart.Add(timeutil.Day * 3),
			windowSize: timeutil.Day,
			expected: []Window{
				NewClosedWindow(dayStart, dayStart.Add(timeutil.Day)),
				NewClosedWindow(dayStart.Add(timeutil.Day), dayStart.Add(timeutil.Day*2)),
				NewClosedWindow(dayStart.Add(timeutil.Day*2), dayStart.Add(timeutil.Day*3)),
			},
			expectedErr: false,
		},
		"day windows off day grid": {
			start:       dayStart.Add(time.Hour),
			end:         dayEnd.Add(time.Hour),
			windowSize:  timeutil.Day,
			expected:    nil,
			expectedErr: true,
		},
		"day windows range not divisible by day": {
			start:       dayStart,
			end:         dayEnd.Add(time.Hour),
			windowSize:  timeutil.Day,
			expected:    nil,
			expectedErr: true,
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			actual, err := GetWindows(tc.start, tc.end, tc.windowSize)
			if (err != nil) != tc.expectedErr {
				t.Errorf("GetWindows() error = %v, expectedErr %v", err, tc.expectedErr)
				return
			}
			if len(tc.expected) != len(actual) {
				t.Errorf("GetWindows() []window has incorrect length expected: %d, actual: %d", len(tc.expected), len(actual))
			}
			for i, actualWindow := range actual {
				expectedWindow := tc.expected[i]
				if !actualWindow.Equal(expectedWindow) {
					t.Errorf("GetWindow() window at index %d were not equal expected: %s, actual %s", i, expectedWindow.String(), actualWindow)
				}
			}
		})
	}
}

func TestWindow_GetWindowsForQueryWindow(t *testing.T) {
	dayStart := time.Date(2022, 12, 6, 0, 0, 0, 0, time.UTC)
	dayEnd := dayStart.Add(timeutil.Day)
	loc, _ := time.LoadLocation("America/Vancouver")
	testCases := map[string]struct {
		start       time.Time
		end         time.Time
		windowSize  time.Duration
		expected    []Window
		expectedErr bool
	}{
		"mismatching tz": {
			start:       dayStart,
			end:         dayEnd.In(loc),
			windowSize:  time.Hour,
			expected:    nil,
			expectedErr: true,
		},
		"hour windows over 1 hours": {
			start:      dayStart,
			end:        dayStart.Add(time.Hour),
			windowSize: time.Hour,
			expected: []Window{
				NewClosedWindow(dayStart, dayStart.Add(time.Hour)),
			},
			expectedErr: false,
		},
		"hour windows over 3 hours": {
			start:      dayStart,
			end:        dayStart.Add(time.Hour * 3),
			windowSize: time.Hour,
			expected: []Window{
				NewClosedWindow(dayStart, dayStart.Add(time.Hour)),
				NewClosedWindow(dayStart.Add(time.Hour), dayStart.Add(time.Hour*2)),
				NewClosedWindow(dayStart.Add(time.Hour*2), dayStart.Add(time.Hour*3)),
			},
			expectedErr: false,
		},
		"hour windows off hour grid": {
			start:      dayStart.Add(time.Minute),
			end:        dayStart.Add(time.Minute * 61),
			windowSize: time.Hour,
			expected: []Window{
				NewClosedWindow(dayStart.Add(time.Minute), dayStart.Add(time.Minute*61)),
			},
			expectedErr: false,
		},
		"hour windows range not divisible by hour": {
			start:      dayStart,
			end:        dayStart.Add(time.Minute * 90),
			windowSize: time.Hour,
			expected: []Window{
				NewClosedWindow(dayStart, dayStart.Add(time.Hour)),
				NewClosedWindow(dayStart.Add(time.Hour), dayStart.Add(time.Minute*90)),
			},
			expectedErr: false,
		},
		"day windows over 1 day": {
			start:      dayStart,
			end:        dayEnd,
			windowSize: timeutil.Day,
			expected: []Window{
				NewClosedWindow(dayStart, dayEnd),
			},
			expectedErr: false,
		},
		"day windows over 3 days": {
			start:      dayStart,
			end:        dayStart.Add(timeutil.Day * 3),
			windowSize: timeutil.Day,
			expected: []Window{
				NewClosedWindow(dayStart, dayStart.Add(timeutil.Day)),
				NewClosedWindow(dayStart.Add(timeutil.Day), dayStart.Add(timeutil.Day*2)),
				NewClosedWindow(dayStart.Add(timeutil.Day*2), dayStart.Add(timeutil.Day*3)),
			},
			expectedErr: false,
		},
		"day windows off day grid": {
			start:      dayStart.Add(time.Hour),
			end:        dayEnd.Add(time.Hour),
			windowSize: timeutil.Day,
			expected: []Window{
				NewClosedWindow(dayStart.Add(time.Hour), dayEnd.Add(time.Hour)),
			},
			expectedErr: false,
		},
		"day windows range not divisible by day": {
			start:      dayStart,
			end:        dayEnd.Add(time.Hour),
			windowSize: timeutil.Day,
			expected: []Window{
				NewClosedWindow(dayStart, dayEnd),
				NewClosedWindow(dayEnd, dayEnd.Add(time.Hour)),
			},
			expectedErr: false,
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			actual, err := GetWindowsForQueryWindow(tc.start, tc.end, tc.windowSize)
			if (err != nil) != tc.expectedErr {
				t.Errorf("GetWindowsForQueryWindow() error = %v, expectedErr %v", err, tc.expectedErr)
				return
			}
			if len(tc.expected) != len(actual) {
				t.Errorf("GetWindowsForQueryWindow() []window has incorrect length expected: %d, actual: %d", len(tc.expected), len(actual))
			}
			for i, actualWindow := range actual {
				expectedWindow := tc.expected[i]
				if !actualWindow.Equal(expectedWindow) {
					t.Errorf("GetWindowsForQueryWindow() window at index %d were not equal expected: %s, actual %s", i, expectedWindow.String(), actualWindow)
				}
			}
		})
	}
}

func TestMarshalUnmarshal(t *testing.T) {
	t1 := time.Date(2023, 03, 11, 01, 29, 15, 0, time.UTC)
	t2 := t1.Add(8 * time.Minute)
	cases := []struct {
		w Window
	}{
		{
			w: NewClosedWindow(t1, t2),
		},
		{
			w: NewWindow(&t1, nil),
		},
		{
			w: NewWindow(nil, &t2),
		},
		{
			w: NewWindow(nil, nil),
		},
	}

	for _, c := range cases {
		name := c.w.String()
		t.Run(name, func(t *testing.T) {
			marshaled, err := json.Marshal(c.w)
			if err != nil {
				t.Fatalf("marshaling: %s", err)
			}

			var unmarshaledW Window
			err = json.Unmarshal(marshaled, &unmarshaledW)
			if err != nil {
				t.Fatalf("unmarshaling: %s", err)
			}

			if diff := cmp.Diff(c.w, unmarshaledW); len(diff) > 0 {
				t.Errorf("%s", diff)
			}
		})
	}
}

func TestBoundaryErrorIs(t *testing.T) {
	baseError := &BoundaryError{Message: "cde"}
	singleWrapError := fmt.Errorf("wrap: %w", &BoundaryError{Message: "abc"})

	if errors.Is(singleWrapError, baseError) {
		t.Logf("Single wrap success")
	} else {
		t.Errorf("Single wrap failure: %s != %s", baseError, singleWrapError)
	}

	multiWrapError := fmt.Errorf("wrap: %w", &BoundaryError{Message: "abc"})
	multiWrapError = fmt.Errorf("wrap x2: %w", multiWrapError)
	multiWrapError = fmt.Errorf("wrap x3: %w", multiWrapError)

	if errors.Is(multiWrapError, baseError) {
		t.Logf("Multi wrap success")
	} else {
		t.Errorf("Multi wrap failure: %s != %s", baseError, multiWrapError)
	}
}
func TestWindowGetWeeklyWindows(t *testing.T) {
	testCases := []struct {
		name     string
		start    time.Time
		end      time.Time
		expected []Window
	}{
		{
			name:  "Single week",
			start: time.Date(2024, 9, 1, 0, 0, 0, 0, time.UTC),
			end:   time.Date(2024, 9, 8, 0, 0, 0, 0, time.UTC),
			expected: []Window{
				NewClosedWindow(
					time.Date(2024, 9, 1, 0, 0, 0, 0, time.UTC),
					time.Date(2024, 9, 8, 0, 0, 0, 0, time.UTC),
				),
			},
		},
		{
			name:  "Multiple weeks",
			start: time.Date(2024, 10, 6, 0, 0, 0, 0, time.UTC),
			end:   time.Date(2024, 10, 20, 0, 0, 0, 0, time.UTC),
			expected: []Window{
				NewClosedWindow(
					time.Date(2024, 10, 6, 0, 0, 0, 0, time.UTC),
					time.Date(2024, 10, 13, 0, 0, 0, 0, time.UTC),
				),
				NewClosedWindow(
					time.Date(2024, 10, 13, 0, 0, 0, 0, time.UTC),
					time.Date(2024, 10, 20, 0, 0, 0, 0, time.UTC),
				),
			},
		},
		{
			name:  "Partial starting week",
			start: time.Date(2024, 10, 1, 0, 0, 0, 0, time.UTC),
			end:   time.Date(2024, 10, 13, 0, 0, 0, 0, time.UTC),
			expected: []Window{
				NewClosedWindow(
					time.Date(2024, 9, 29, 0, 0, 0, 0, time.UTC),
					time.Date(2024, 10, 6, 0, 0, 0, 0, time.UTC),
				),
				NewClosedWindow(
					time.Date(2024, 10, 6, 0, 0, 0, 0, time.UTC),
					time.Date(2024, 10, 13, 0, 0, 0, 0, time.UTC),
				),
			},
		},
		{
			name:  "Partial ending week",
			start: time.Date(2024, 10, 6, 0, 0, 0, 0, time.UTC),
			end:   time.Date(2024, 10, 7, 0, 0, 0, 0, time.UTC),
			expected: []Window{
				NewClosedWindow(
					time.Date(2024, 10, 6, 0, 0, 0, 0, time.UTC),
					time.Date(2024, 10, 13, 0, 0, 0, 0, time.UTC),
				),
			},
		},
		{
			name:  "multiple weeks, partial start and end",
			start: time.Date(2024, 10, 1, 0, 0, 0, 0, time.UTC),
			end:   time.Date(2024, 11, 21, 0, 0, 0, 0, time.UTC),
			expected: []Window{
				NewClosedWindow(
					time.Date(2024, 9, 29, 0, 0, 0, 0, time.UTC),
					time.Date(2024, 10, 6, 0, 0, 0, 0, time.UTC),
				),
				NewClosedWindow(
					time.Date(2024, 10, 6, 0, 0, 0, 0, time.UTC),
					time.Date(2024, 10, 13, 0, 0, 0, 0, time.UTC),
				),
				NewClosedWindow(
					time.Date(2024, 10, 13, 0, 0, 0, 0, time.UTC),
					time.Date(2024, 10, 20, 0, 0, 0, 0, time.UTC),
				),
				NewClosedWindow(
					time.Date(2024, 10, 20, 0, 0, 0, 0, time.UTC),
					time.Date(2024, 10, 27, 0, 0, 0, 0, time.UTC),
				),
				NewClosedWindow(
					time.Date(2024, 10, 27, 0, 0, 0, 0, time.UTC),
					time.Date(2024, 11, 3, 0, 0, 0, 0, time.UTC),
				),
				NewClosedWindow(
					time.Date(2024, 11, 3, 0, 0, 0, 0, time.UTC),
					time.Date(2024, 11, 10, 0, 0, 0, 0, time.UTC),
				),
				NewClosedWindow(
					time.Date(2024, 11, 10, 0, 0, 0, 0, time.UTC),
					time.Date(2024, 11, 17, 0, 0, 0, 0, time.UTC),
				),
				NewClosedWindow(
					time.Date(2024, 11, 17, 0, 0, 0, 0, time.UTC),
					time.Date(2024, 11, 24, 0, 0, 0, 0, time.UTC),
				),
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			w := NewClosedWindow(tc.start, tc.end)
			actual := w.getWeeklyWindows()
			if len(actual) != len(tc.expected) {
				t.Fatalf("expected %d windows, got %d", len(tc.expected), len(actual))
			}
			for i, expectedWindow := range tc.expected {
				if !actual[i].Equal(expectedWindow) {
					t.Errorf("expected window %s, got %s", expectedWindow, actual[i])
				}
			}
		})
	}
}

func TestWindow_getWeeklyWindows_partialWeekAfterSundayMidnight(t *testing.T) {
	w := NewClosedWindow(
		time.Date(2026, 4, 5, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 4, 19, 0, 30, 0, 0, time.UTC),
	)

	expected := []Window{
		NewClosedWindow(
			time.Date(2026, 4, 5, 0, 0, 0, 0, time.UTC),
			time.Date(2026, 4, 12, 0, 0, 0, 0, time.UTC),
		),
		NewClosedWindow(
			time.Date(2026, 4, 12, 0, 0, 0, 0, time.UTC),
			time.Date(2026, 4, 19, 0, 0, 0, 0, time.UTC),
		),
		NewClosedWindow(
			time.Date(2026, 4, 19, 0, 0, 0, 0, time.UTC),
			time.Date(2026, 4, 26, 0, 0, 0, 0, time.UTC),
		),
	}

	actual := w.getWeeklyWindows()
	if len(actual) != len(expected) {
		t.Fatalf("expected %d windows, got %d", len(expected), len(actual))
	}
	for i, expectedWindow := range expected {
		if !actual[i].Equal(expectedWindow) {
			t.Errorf("expected window %s, got %s", expectedWindow, actual[i])
		}
	}
}

func TestWindow_ValidateQueryBounds(t *testing.T) {
	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	closed := func(d time.Duration) Window { return NewClosedWindow(start, start.Add(d)) }
	day := 24 * time.Hour

	t.Setenv(env.MaxQueryWindowEnvVar, "30d")
	t.Setenv(env.MaxQueryStepsEnvVar, "100")

	end := start.Add(day)
	tests := []struct {
		name    string
		window  Window
		step    time.Duration
		wantErr bool
	}{
		{"1d no step", closed(day), 0, false},
		{"exactly max window", closed(30 * day), 0, false},
		{"over max window", closed(30*day + time.Second), 0, true},
		{"open end", NewWindow(&start, nil), 0, true},
		{"open start", NewWindow(nil, &end), 0, true},
		{"empty window", NewWindow(nil, nil), 0, true},
		{"negative window", NewClosedWindow(end, start), 0, true},
		{"exactly max steps", closed(100 * time.Hour), time.Hour, false},
		{"partial last step rounds up past max", closed(100*time.Hour + time.Minute), time.Hour, true},
		{"one step per day", closed(30 * day), day, false},
		{"tiny step", closed(day), time.Nanosecond, true},
		{"step larger than window", closed(day), 7 * day, false},
		{"oversized step on a short window", closed(time.Hour), 1000 * day, true},
		{"step just over max window", closed(day), 30*day + time.Second, true},
		{"step exactly max window", closed(day), 30 * day, false},
		{"oversized step on an empty window computes nothing", closed(0), 1000 * day, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.window.ValidateQueryBounds(tt.step)
			if (err != nil) != tt.wantErr {
				t.Fatalf("ValidateQueryBounds() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestParseWindowUTCRejectsInvalidRFC3339Windows(t *testing.T) {
	cases := []string{
		"2020-13-01T00:00:00Z,2020-04-03T00:00:00Z",
		"2024-02-30T00:00:00Z,2024-03-01T00:00:00Z",
		"2020-04-01T24:00:00Z,2020-04-03T00:00:00Z",
		"junk2020-04-01T00:00:00Z,2020-04-03T00:00:00Z",
		"2020-04-01T00:00:00Z,2020-04-03T00:00:00Zjunk",
		"2020-04-01T00:00:00Z,2020-04-03T00:00:00Z,2020-04-05T00:00:00Z",
	}

	for _, window := range cases {
		t.Run(window, func(t *testing.T) {
			parsed, err := ParseWindowUTC(window)
			if err == nil {
				t.Fatalf("expected an error for window %q, got %s", window, parsed)
			}
		})
	}
}

func TestWindow_ValidateQueryBounds_Defaults(t *testing.T) {
	t.Setenv(env.MaxQueryWindowEnvVar, "")
	t.Setenv(env.MaxQueryStepsEnvVar, "")
	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

	if err := NewClosedWindow(start, start.Add(365*24*time.Hour)).ValidateQueryBounds(time.Hour); err != nil {
		t.Errorf("one year of hourly steps should be allowed by default: %v", err)
	}
	if err := NewClosedWindow(start, start.Add(400*24*time.Hour)).ValidateQueryBounds(24 * time.Hour); err == nil {
		t.Error("400d window should exceed the default maximum")
	}
}
