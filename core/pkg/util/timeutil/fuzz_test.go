package timeutil

import (
	"testing"
)

func FuzzParseDuration(f *testing.F) {
	for _, s := range []string{
		"0", "1s", "-1.5h", "2h45m", "300ms", "1us", "1µs", "1μs", "10ns",
		"1d", "7d", "2w", "1.5d", "offset 1h", " 24h ", "+5m", "",
		"1", "1x", ".", "-.d", "9223372036854775807ns", "9223372036854775808ns",
		"106751d", "106752d", "15250w", "1e3s",
	} {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, s string) {
		d, err := ParseDuration(s)
		if err != nil {
			return
		}
		_ = DurationString(d)
		_ = FormatStoreResolution(d)
	})
}

func FuzzParseUTCOffset(f *testing.F) {
	for _, s := range []string{
		"", "+00:00", "-07:00", "+01:30", "+14:00", "-12:00", "+99:99", "07:00", "+7:00", "UTC", "+00:00:00",
	} {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, s string) {
		_, _ = ParseUTCOffset(s)
	})
}
