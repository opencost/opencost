package formatutil

import (
	"math"
	"testing"
)

func TestFloat64ToResponse(t *testing.T) {
	tests := []struct {
		name     string
		input    float64
		wantNil  bool
		expected float64
	}{
		{"positive", 1.5, false, 1.5},
		{"negative", -2.5, false, -2.5},
		{"zero", 0, false, 0},
		{"NaN", math.NaN(), true, 0},
		{"positive infinity", math.Inf(1), true, 0},
		{"negative infinity", math.Inf(-1), true, 0},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result := Float64ToResponse(test.input)
			if test.wantNil {
				if result != nil {
					t.Errorf("Expected nil, got %v", *result)
				}
				return
			}
			if result == nil {
				t.Fatalf("Expected %v, got nil", test.expected)
			}
			if *result != test.expected {
				t.Errorf("Expected %v, got %v", test.expected, *result)
			}
		})
	}
}

func TestStripWhitespace(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{"empty string", "", ""},
		{"nothing to strip", "abc", "abc"},
		{"spaces", "a b c", "abc"},
		{"tabs", "a\tb\tc", "abc"},
		{"newlines", "a\nb\nc", "abc"},
		{"mixed", " a\tb\nc ", "abc"},
		{"only whitespace", " \t\n ", ""},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result := StripWhitespace(test.input)
			if result != test.expected {
				t.Errorf("Expected %q, got %q", test.expected, result)
			}
		})
	}
}
