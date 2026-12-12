package ast

import (
	"errors"
	"strings"
	"testing"

	"github.com/hashicorp/go-multierror"
)

func testParser() FilterParser {
	return NewFilterParser([]*Field{
		NewField("namespace"),
		NewField("cluster"),
		NewSliceField("services"),
		NewMapField("label"),
	})
}

func TestParseConsumesTheWholeFilter(t *testing.T) {
	cases := []struct {
		name  string
		input string
	}{
		{
			name:  "comparison followed by another comparison",
			input: `namespace:"a" cluster:"b"`,
		},
		{
			name:  "group followed by another comparison",
			input: `(namespace:"a") cluster:"b"`,
		},
		{
			name:  "comparison followed by a bare token",
			input: `namespace:"a" foo`,
		},
		{
			name:  "keyed map access followed by a bare token",
			input: `label[app]:"a" foo`,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tree, err := testParser().Parse(c.input)
			if err == nil {
				t.Fatalf("Expected a parse error for %q, got a tree: %s", c.input, ToPreOrderString(tree))
			}
			if !strings.Contains(err.Error(), "unexpected token after a complete filter") {
				t.Fatalf("Expected the leftover token to be reported, got: %s", err)
			}

			var multiErr *multierror.Error
			if !errors.As(err, &multiErr) || len(multiErr.Errors) != 1 {
				t.Fatalf("Expected one error in the multierror result, got: %s", err)
			}
		})
	}
}

func TestParseAcceptsCompleteFilters(t *testing.T) {
	cases := []string{
		``,
		`namespace:"a"`,
		`namespace:"a"+cluster:"b"`,
		`(namespace:"a")`,
		`(namespace:"a" | cluster:"b")+services~:"foo"`,
	}

	for _, input := range cases {
		if _, err := testParser().Parse(input); err != nil {
			t.Fatalf("Unexpected parse error for %q: %s", input, err)
		}
	}
}
