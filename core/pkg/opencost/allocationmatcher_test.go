package opencost

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	afilter "github.com/opencost/opencost/core/pkg/filter/allocation"
	"github.com/opencost/opencost/core/pkg/filter/ast"
	"github.com/opencost/opencost/core/pkg/filter/ops"
)

func TestAliasPass(t *testing.T) {
	labelConfig := &LabelConfig{
		DepartmentLabel:  "keydepartment",
		EnvironmentLabel: "keyenvironment",
		OwnerLabel:       "keyowner",
		ProductLabel:     "keyproduct",
		TeamLabel:        "keyteam",
	}

	cases := []struct {
		name     string
		input    ast.FilterNode
		expected ast.FilterNode
	}{
		{
			name: "department equal",
			input: &ast.EqualOp{
				Left: ast.Identifier{
					Field: ast.NewAliasField(afilter.AliasDepartment),
				},
				Right: "x",
			},
			expected: ops.Or(
				ops.And(
					ops.Contains(afilter.FieldLabel, "keydepartment"),
					ops.Eq(ops.WithKey(afilter.FieldLabel, "keydepartment"), "x"),
				),
				ops.And(
					ops.Not(ops.Contains(afilter.FieldLabel, "keydepartment")),
					ops.And(
						ops.Contains(afilter.FieldAnnotation, "keydepartment"),
						ops.Eq(ops.WithKey(afilter.FieldAnnotation, "keydepartment"), "x"),
					),
				),
			),
		},
	}

	for _, c := range cases {
		pass := NewAllocationAliasPass(*labelConfig)

		t.Run(c.name, func(t *testing.T) {
			result, err := pass.Exec(c.input)
			if err != nil {
				t.Fatalf("unexpected error: %s", err)
			}

			if diff := cmp.Diff(c.expected, result); len(diff) > 0 {
				t.Errorf("diff: %s", diff)
			}
		})
	}
}

func TestAllocationMatcher_CommaSeparatedAliasLabels(t *testing.T) {
	labelConfig := &LabelConfig{
		DepartmentLabel: "dept1, dept2, app.kubernetes.io/dept",
	}

	parser := afilter.NewAllocationFilterParser()
	compiler := NewAllocationMatchCompiler(labelConfig)

	cases := []struct {
		name         string
		filterString string
		alloc        *Allocation
		expected     bool
	}{
		{
			name:         "matches first alias label key",
			filterString: `department:"eng"`,
			alloc: &Allocation{
				Properties: &AllocationProperties{
					Labels: AllocationLabels{"dept1": "eng"},
				},
			},
			expected: true,
		},
		{
			name:         "matches second alias label key",
			filterString: `department:"eng"`,
			alloc: &Allocation{
				Properties: &AllocationProperties{
					Labels: AllocationLabels{"dept2": "eng"},
				},
			},
			expected: true,
		},
		{
			name:         "matches sanitized third alias label key",
			filterString: `department:"eng"`,
			alloc: &Allocation{
				Properties: &AllocationProperties{
					Labels: AllocationLabels{"app_kubernetes_io_dept": "eng"},
				},
			},
			expected: true,
		},
		{
			name:         "matches annotation fallback on second key",
			filterString: `department:"eng"`,
			alloc: &Allocation{
				Properties: &AllocationProperties{
					Annotations: AllocationAnnotations{"dept2": "eng"},
				},
			},
			expected: true,
		},
		{
			name:         "does not match non-matching value",
			filterString: `department:"eng"`,
			alloc: &Allocation{
				Properties: &AllocationProperties{
					Labels: AllocationLabels{"dept1": "sales"},
				},
			},
			expected: false,
		},
		{
			name:         "unallocated matches when all alias keys absent",
			filterString: `department:"__unallocated__"`,
			alloc: &Allocation{
				Properties: &AllocationProperties{
					Labels: AllocationLabels{"other": "val"},
				},
			},
			expected: true,
		},
		{
			name:         "unallocated does not match when one alias key is set",
			filterString: `department:"__unallocated__"`,
			alloc: &Allocation{
				Properties: &AllocationProperties{
					Labels: AllocationLabels{"dept1": "eng"},
				},
			},
			expected: false,
		},
		{
			name:         "not-unallocated matches when one alias key is set",
			filterString: `department!:"__unallocated__"`,
			alloc: &Allocation{
				Properties: &AllocationProperties{
					Labels: AllocationLabels{"dept2": "eng"},
				},
			},
			expected: true,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			filterNode, err := parser.Parse(c.filterString)
			if err != nil {
				t.Fatalf("parse %q: %v", c.filterString, err)
			}
			matcher, err := compiler.Compile(filterNode)
			if err != nil {
				t.Fatalf("compile %q: %v", c.filterString, err)
			}
			if got := matcher.Matches(c.alloc); got != c.expected {
				t.Errorf("filter %q on labels=%v annotations=%v (GenerateKey=%q): got %t, want %t",
					c.filterString,
					c.alloc.Properties.Labels,
					c.alloc.Properties.Annotations,
					c.alloc.Properties.GenerateKey([]string{AllocationDepartmentProp}, labelConfig),
					got, c.expected,
				)
			}
		})
	}
}
