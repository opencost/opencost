package ast

import (
	"strings"
	"testing"
)

func testParser() FilterParser {
	return NewFilterParser([]*Field{
		NewField("namespace"),
		NewField("cluster"),
		NewMapField("label"),
	})
}

// nested wraps a comparison in the given number of parentheses, e.g. ((namespace:"a")).
func nested(depth int) string {
	return strings.Repeat("(", depth) + `namespace:"a"` + strings.Repeat(")", depth)
}

func TestParse_Depth(t *testing.T) {
	p := testParser()

	// Nesting up to the limit parses.
	for _, depth := range []int{0, 1, 5, MaxFilterDepth} {
		if _, err := p.Parse(nested(depth)); err != nil {
			t.Errorf("depth %d: unexpected error: %v", depth, err)
		}
	}

	// Nesting past the limit fails with a depth error, including pathological input.
	for _, depth := range []int{MaxFilterDepth + 1, MaxFilterDepth + 100, 10000} {
		_, err := p.Parse(nested(depth))
		if err == nil {
			t.Errorf("depth %d: expected an error", depth)
			continue
		}
		if !strings.Contains(err.Error(), "maximum depth") {
			t.Errorf("depth %d: error %q does not mention the depth limit", depth, err)
		}
	}
}

func TestParse_DepthInGroupOperandPosition(t *testing.T) {
	// the recursion for operands after a group operator is separate from the leading one
	deep := strings.Repeat("(", MaxFilterDepth+1) + `cluster:"b"` + strings.Repeat(")", MaxFilterDepth+1)
	_, err := testParser().Parse(`namespace:"a"+` + deep)
	if err == nil || !strings.Contains(err.Error(), "maximum depth") {
		t.Errorf("expected a depth error, got %v", err)
	}
}

func TestParse_Length(t *testing.T) {
	p := testParser()

	// A long but valid filter at the limit parses: pad the value to reach MaxFilterLength exactly.
	prefix, suffix := `namespace:"`, `"`
	atLimit := prefix + strings.Repeat("a", MaxFilterLength-len(prefix)-len(suffix)) + suffix
	if len(atLimit) != MaxFilterLength {
		t.Fatalf("test setup: len = %d", len(atLimit))
	}
	if _, err := p.Parse(atLimit); err != nil {
		t.Errorf("filter of exactly MaxFilterLength bytes: unexpected error: %v", err)
	}

	_, err := p.Parse(atLimit + "a")
	if err == nil || !strings.Contains(err.Error(), "maximum") {
		t.Errorf("filter one byte over the limit: expected a length error, got %v", err)
	}

	// The length check happens before lexing, so garbage over the limit is rejected cheaply.
	if _, err := p.Parse(strings.Repeat("(", MaxFilterLength+1)); err == nil {
		t.Error("expected an error for an oversized filter")
	}
}

func TestParse_NormalFiltersStillParse(t *testing.T) {
	p := testParser()
	for _, f := range []string{
		``,
		`namespace:"a"`,
		`namespace:"a"+cluster:"b"`,
		`namespace:"a","b"|cluster:"c"`,
		`(namespace:"a"|namespace:"b")+label[app]:"x"`,
	} {
		if _, err := p.Parse(f); err != nil {
			t.Errorf("Parse(%q): %v", f, err)
		}
	}
}
