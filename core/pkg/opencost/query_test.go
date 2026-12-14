package opencost

import (
	"testing"
)

func TestParseAccumulate(t *testing.T) {
	tests := []struct {
		input string
		want  AccumulateOption
	}{
		{"all", AccumulateOptionAll},
		{"true", AccumulateOptionAll},
		{"hour", AccumulateOptionHour},
		{"day", AccumulateOptionDay},
		{"week", AccumulateOptionWeek},
		{"month", AccumulateOptionMonth},
		{"quarter", AccumulateOptionQuarter},
		{"", AccumulateOptionNone},
		{"unknown", AccumulateOptionNone},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			got := ParseAccumulate(tt.input)
			if got != tt.want {
				t.Errorf("ParseAccumulate(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}
