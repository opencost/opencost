package opencost

import (
	"testing"
	"time"
)

// fuzzWindowNow is a fixed "now", so that relative windows parse the same way on every run.
var fuzzWindowNow = time.Date(2024, time.March, 15, 13, 45, 30, 0, time.UTC)

var fuzzWindowSeeds = []string{
	"today", "yesterday", "week", "lastweek", "month", "lastmonth",
	"45m", "24h", "7d", "2w", "0d", "99999999999999999999d",
	"7d offset 1d", "45m offset 15m", "1w offset 2w",
	"1586822400,1586908800", "1586822400-1586908800", "1586908800,1586822400",
	"2020-04-01T00:00:00Z,2020-04-03T00:00:00Z",
	"2020-04-01T00:00:00+05:30,2020-04-03T00:00:00-07:00",
	"2020-04-01T00:00:00Z,2020-02-30T00:00:00Z",
	"", ",", "today,yesterday", "1d offset", "-1d",
}

func FuzzParseWindowFixedNow(f *testing.F) {
	for _, s := range fuzzWindowSeeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, s string) {
		for _, now := range []time.Time{fuzzWindowNow, fuzzWindowNow.In(time.FixedZone("", -7*60*60))} {
			w, err := parseWindow(s, now)
			if err != nil {
				continue
			}
			_ = w.String()
			if !w.IsOpen() {
				_ = w.Duration()
				_ = w.Hours()
			}
		}
	})
}

func FuzzParseWindowOffsetString(f *testing.F) {
	for _, s := range fuzzWindowSeeds {
		for _, offset := range []string{"", "UTC", "-07:00", "+05:30", "+99:99"} {
			f.Add(s, offset)
		}
	}

	f.Fuzz(func(t *testing.T, s, offset string) {
		w, err := ParseWindowWithOffsetString(s, offset)
		if err != nil {
			return
		}
		_ = w.String()
	})
}
