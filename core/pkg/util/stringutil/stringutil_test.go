package stringutil

import (
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"
)

const letters = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"

func TestRandSeq(t *testing.T) {
	for _, n := range []int{0, 1, 16, 100} {
		result := RandSeq(n)
		if len(result) != n {
			t.Errorf("Expected length %d, got %d", n, len(result))
		}
		for _, r := range result {
			if !strings.ContainsRune(letters, r) {
				t.Errorf("Unexpected character %q in %q", r, result)
			}
		}
	}
}

func TestRandSeqWith(t *testing.T) {
	first := RandSeqWith(rand.New(rand.NewSource(1)), 32)
	second := RandSeqWith(rand.New(rand.NewSource(1)), 32)
	if first != second {
		t.Errorf("Expected the same seed to give the same string, got %q and %q", first, second)
	}
	if len(first) != 32 {
		t.Errorf("Expected length 32, got %d", len(first))
	}
	for _, r := range first {
		if !strings.ContainsRune(letters, r) {
			t.Errorf("Unexpected character %q in %q", r, first)
		}
	}
}

func TestFormatBytes(t *testing.T) {
	tests := []struct {
		name     string
		input    int64
		expected string
	}{
		{"zero", 0, "0B"},
		{"bytes", 500, "500B"},
		{"kibibytes", 1536, "1.50KiB"},
		{"mebibytes", 3 * MiB, "3.00MiB"},
		{"gibibytes", 2 * GiB, "2.00GiB"},
		{"tebibytes", 5 * TiB, "5.00TiB"},
		{"rounds to two decimals", MiB + MiB/3, "1.33MiB"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result := FormatBytes(test.input)
			if result != test.expected {
				t.Errorf("Expected %q, got %q", test.expected, result)
			}
		})
	}
}

func TestFormatUTCOffset(t *testing.T) {
	tests := []struct {
		name     string
		input    time.Duration
		expected string
	}{
		{"UTC", 0, "+00:00"},
		{"half hour ahead", 5*time.Hour + 30*time.Minute, "+05:30"},
		{"whole hours behind", -7 * time.Hour, "-07:00"},
		{"half hour behind", -(3*time.Hour + 30*time.Minute), "-03:30"},
		{"minutes only", 45 * time.Minute, "+00:45"},
		{"large offset", 14 * time.Hour, "+14:00"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result := FormatUTCOffset(test.input)
			if result != test.expected {
				t.Errorf("Expected %q, got %q", test.expected, result)
			}
		})
	}
}

func TestStringSlicesEqual(t *testing.T) {
	tests := []struct {
		name     string
		left     []string
		right    []string
		expected bool
	}{
		{"both nil", nil, nil, true},
		{"nil and empty", nil, []string{}, true},
		{"same order", []string{"a", "b"}, []string{"a", "b"}, true},
		{"different order", []string{"a", "b", "c"}, []string{"c", "a", "b"}, true},
		{"duplicates in different order", []string{"a", "b", "a"}, []string{"a", "a", "b"}, true},
		{"different lengths", []string{"a"}, []string{"a", "b"}, false},
		{"different elements", []string{"a", "b"}, []string{"a", "c"}, false},
		{"different duplicate counts", []string{"a", "a", "b"}, []string{"a", "b", "b"}, false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result := StringSlicesEqual(test.left, test.right)
			if result != test.expected {
				t.Errorf("Expected %v, got %v", test.expected, result)
			}
		})
	}
}

func TestDeleteEmptyStringsFromArray(t *testing.T) {
	tests := []struct {
		name     string
		input    []string
		expected []string
	}{
		{"nil input", nil, nil},
		{"no empty strings", []string{"a", "b"}, []string{"a", "b"}},
		{"removes empty strings", []string{"a", "", "b", ""}, []string{"a", "b"}},
		{"only empty strings", []string{"", ""}, nil},
		{"keeps whitespace-only strings", []string{" ", "a"}, []string{" ", "a"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result := DeleteEmptyStringsFromArray(test.input)
			if !slices.Equal(result, test.expected) {
				t.Errorf("Expected %q, got %q", test.expected, result)
			}
		})
	}
}
