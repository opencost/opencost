package ast

import (
	"testing"
)

// The fuzz targets in this file are self-contained, so that tools which build them outside
// of "go test" do not need the package's other test files.

// fuzzFields mirrors the kinds of fields the allocation filter uses: plain, nilable, alias,
// slice and map fields.
var fuzzFields = []*Field{
	NewField("cluster"),
	NewField("node"),
	NewField("namespace"),
	NewField("controllerName", FieldAttributeNilable),
	NewField("controllerKind", FieldAttributeNilable),
	NewField("container"),
	NewField("pod"),
	NewAliasField("department"),
	NewSliceField("services"),
	NewMapField("label"),
	NewMapField("annotation"),
}

var fuzzFilterSeeds = []string{
	``,
	`namespace:"kubecost"`,
	`cluster:"cluster-one"+namespace:"kubecost"+(controllerKind!:"daemonset","deployment")+controllerName:"kubecost-network-costs"+container:"kubecost-network-costs"`,
	`label[app]:"cost-analyzer"`,
	`label[app]!:"a","b"`,
	`annotation[team]:"x" + label[env]:"prod"`,
	`namespace~:"kube"|namespace<~:"open"|namespace~>:"cost"`,
	`namespace!~:"x"+namespace!<~:"y"+namespace!~>:"z"`,
	`services~:"frontend"`,
	`department:"engineering"`,
	`controllerName:""`,
	`((namespace:"a"|namespace:"b")+cluster:"c")`,
	`namespace:"a" | cluster:"b" + node:"c"`,
	`(namespace:"a"`,
	`namespace:"a")`,
	`namespace:"unterminated`,
	`label[unterminated`,
	`unknown:"a"`,
	`namespace:"ü-ñ-日本"`,
	"namespace:\"a\"\t+\n\rcluster:\"b\"",
}

func FuzzLex(f *testing.F) {
	for _, s := range fuzzFilterSeeds {
		f.Add(s)
	}

	fields, mapFields := fieldsToMaps(fuzzFields)

	f.Fuzz(func(t *testing.T, raw string) {
		tokens, _ := lex(raw, fields, mapFields)
		if len(tokens) == 0 || tokens[len(tokens)-1].kind != eof {
			t.Fatalf("lex(%q): token stream does not end with eof: %v", raw, tokens)
		}
	})
}

func FuzzParse(f *testing.F) {
	for _, s := range fuzzFilterSeeds {
		f.Add(s)
	}

	p := NewFilterParser(fuzzFields)

	f.Fuzz(func(t *testing.T, raw string) {
		tree, err := p.Parse(raw)
		if err != nil {
			return
		}
		if tree == nil {
			t.Fatalf("Parse(%q) returned neither a tree nor an error", raw)
		}

		// Walk the tree the way consumers of the parser do.
		_ = ToPreOrderString(tree)
		_ = ToPreOrderShortString(tree)
		_ = Fields(Clone(tree))
	})
}
