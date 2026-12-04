package text

import (
	"testing"

	"github.com/opencost/opencost/core/pkg/filter/allocation"
	"github.com/opencost/opencost/core/pkg/filter/ast"
	"github.com/opencost/opencost/core/pkg/filter/transform"
)

// no compiler passes applied for comparisons
var allocCompiler = NewTextCompiler()

// This can be used to determine the rewritten filter after filters.
var _allocCompilerWithPasses = NewTextCompiler(
	transform.PrometheusKeySanitizePass(),
	transform.UnallocatedReplacementPass(),
)

// AST parser for allocation syntax
var allocParser ast.FilterParser = allocation.NewAllocationFilterParser()

func TestMultiValueMerge(t *testing.T) {
	// Tests multi-value comparison operation merges
	cases := []struct {
		name     string
		filter   string
		expected string
	}{
		{
			"or of positives merges",
			`namespace:"a" | namespace:"b"`,
			`namespace:"a","b"`,
		},
		{
			"and of negations merges",
			`node!:"a" + node!:"b"`,
			`node!:"a","b"`,
		},
		{
			"and of positives does not merge",
			`namespace:"a" + namespace:"b"`,
			`namespace:"a" + namespace:"b"`,
		},
		{
			"or of negations does not merge",
			`node!:"a" | node!:"b"`,
			`node!:"a" | node!:"b"`,
		},
		{
			"mixed does not merge",
			`namespace:"a" | namespace!:"b"`,
			`namespace:"a" | namespace!:"b"`,
		},
		{
			"nested groups collapse",
			`(namespace:"kubecost" | namespace:"foo") + (node!:"testa" + node!:"testb")`,
			`namespace:"kubecost","foo" + node!:"testa","testb"`,
		},
		{
			"negated multi-value keeps all values",
			`node!:"x" + node!:"y","z"`,
			`node!:"x","y","z"`,
		},
		{
			"positive multi-value keeps all values",
			`namespace:"a" | (namespace:"b" | namespace:"c")`,
			`namespace:"a","b","c"`,
		},
		{
			"positive multi-value nested-parens keeps all values",
			`namespace:"a" | (namespace:"b" | (namespace:"c" | namespace:"d"))`,
			`namespace:"a","b","c","d"`,
		},
		{
			"multi-value or with negated and",
			`namespace:"test" | (namespace!:"foo" + namespace!:"bar")`,
			`namespace:"test" | namespace!:"foo","bar"`,
		},
		{
			"positive multi-value in and does not merge",
			`namespace:"a","b" + namespace:"c"`,
			`namespace:"a","b" + namespace:"c"`,
		},
		{
			"negated multi-value in or does not merge",
			`node!:"a","b" | node!:"c"`,
			`node!:"a","b" | node!:"c"`,
		},
		{
			"duplicate values are dropped",
			`namespace:"a","b" | namespace:"b","c" | namespace:"a"`,
			`namespace:"a","b","c"`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			result := compileFilter(t, tc.filter)
			if result != tc.expected {
				t.Fatalf("compiling %s\nexpected: %s\n     got: %s", tc.filter, tc.expected, result)
			}

			// compiled text result is deterministic!
			if again := compileFilter(t, result); again != result {
				t.Fatalf("recompiling %s\nexpected: %s\n     got: %s", result, result, again)
			}
		})
	}
}

func compileFilter(t *testing.T, filter string) string {
	t.Helper()

	tree, err := allocParser.Parse(filter)
	if err != nil {
		t.Fatalf("parsing %s: %s", filter, err)
	}

	result, err := allocCompiler.Compile(tree)
	if err != nil {
		t.Fatalf("compiling %s: %s", filter, err)
	}
	return result
}

func TestThings(t *testing.T) {
	filter := `namespace:"kubecost" + label[app]:"cost_analyzer" + annotation[a1]:"b2" + cluster:"cluster-one" + node!:"node-123","node-456" + controllerName:"kubecost-cost-analyzer","kubecost-prometheus-server" + controllerKind!:"daemonset","statefulset","job" + container!:"123-abc_foo" + pod!:"aaaaaaaaaaaaaaaaaaaaaaaaa" + services!~:"abc123"`

	tree, err := allocParser.Parse(filter)
	if err != nil {
		t.Fatalf("Unexpected parse error: %s", err)
	}
	t.Logf("%s", ast.ToPreOrderString(tree))

	result, err := allocCompiler.Compile(tree)
	t.Logf("Result: %s", result)

	if result != filter {
		t.Fatalf("Expected original filter:\n%s\nto match string compiled filter:\n%s\n", filter, result)
	}
}
