package costmodel

import (
	"errors"
	"math"
	"net/url"
	"slices"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/filter/allocation"
	"github.com/opencost/opencost/core/pkg/filter/ast"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/util/httputil"
	"github.com/opencost/opencost/pkg/env"
)

// Each mock unit allocation costs 6.0 (CPU, GPU, RAM, PV, network and load
// balancer cost of 1.0 each), which makes the expected shares easy to follow.
const unitAllocationCost = 6.0

type mockAlloc struct {
	namespace string
	pod       string
	labels    map[string]string
}

// sharingTestRange builds a one-hour AllocationSetRange with:
//
//	team-a:     2 pods  = 12.0
//	team-b:     1 pod   =  6.0
//	monitoring: 1 pod   =  6.0 (shared namespace in the tests)
//	tools:      1 pod   =  6.0 with label team=platform (shared label in the tests)
func sharingTestRange(t *testing.T) *opencost.AllocationSetRange {
	t.Helper()

	start := time.Now().UTC().Truncate(time.Hour).Add(-48 * time.Hour)
	as := opencost.NewAllocationSet(start, start.Add(time.Hour))

	for _, m := range []mockAlloc{
		{namespace: "team-a", pod: "a1"},
		{namespace: "team-a", pod: "a2"},
		{namespace: "team-b", pod: "b1"},
		{namespace: "monitoring", pod: "prometheus"},
		{namespace: "tools", pod: "argocd", labels: map[string]string{"team": "platform"}},
	} {
		props := &opencost.AllocationProperties{
			Cluster:        "cluster1",
			Node:           "node1",
			Namespace:      m.namespace,
			ControllerKind: "deployment",
			Controller:     m.pod,
			Pod:            m.pod,
			Container:      "main",
			Labels:         m.labels,
		}
		name := "cluster1/node1/" + m.namespace + "/" + m.pod + "/main"
		as.Set(opencost.NewMockUnitAllocation(name, start, time.Hour, props))
	}

	return opencost.NewAllocationSetRange(as)
}

func aggregateForTest(t *testing.T, sharing *AllocationSharingOptions, filter string) map[string]*opencost.Allocation {
	t.Helper()
	return aggregateByForTest(t, []string{"namespace"}, sharing, filter)
}

func aggregateByForTest(t *testing.T, aggregate []string, sharing *AllocationSharingOptions, filter string) map[string]*opencost.Allocation {
	t.Helper()

	var filterNode ast.FilterNode
	var filterMatcher opencost.AllocationMatcher
	if filter != "" {
		var err error
		filterNode, err = allocation.NewAllocationFilterParser().Parse(filter)
		if err != nil {
			t.Fatalf("parsing filter: %v", err)
		}
		filterMatcher, err = opencost.NewAllocationMatchCompiler(nil).Compile(filterNode)
		if err != nil {
			t.Fatalf("compiling filter: %v", err)
		}
	}

	opts := &opencost.AllocationAggregationOptions{ShareIdle: opencost.ShareNone}
	asr, err := filterAndAggregateAllocations(sharingTestRange(t), aggregate, opts, filterNode, filterMatcher, sharing)
	if err != nil {
		t.Fatalf("filterAndAggregateAllocations: %v", err)
	}
	if len(asr.Allocations) != 1 {
		t.Fatalf("expected 1 allocation set, got %d", len(asr.Allocations))
	}
	return asr.Allocations[0].Allocations
}

func assertCost(t *testing.T, allocs map[string]*opencost.Allocation, name string, wantTotal, wantShared float64) {
	t.Helper()

	alloc, ok := allocs[name]
	if !ok {
		t.Fatalf("missing allocation %q; have %v", name, allocationNames(allocs))
	}
	if !approxEqual(alloc.TotalCost(), wantTotal) {
		t.Errorf("%s: total cost = %.4f, want %.4f", name, alloc.TotalCost(), wantTotal)
	}
	if !approxEqual(alloc.SharedCost, wantShared) {
		t.Errorf("%s: shared cost = %.4f, want %.4f", name, alloc.SharedCost, wantShared)
	}
}

func allocationNames(allocs map[string]*opencost.Allocation) []string {
	names := make([]string, 0, len(allocs))
	for name := range allocs {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func approxEqual(a, b float64) bool {
	return math.Abs(a-b) < 1e-6
}

func totalCost(allocs map[string]*opencost.Allocation) float64 {
	total := 0.0
	for _, alloc := range allocs {
		total += alloc.TotalCost()
	}
	return total
}

func TestFilterAndAggregate_NoSharing_Unchanged(t *testing.T) {
	allocs := aggregateForTest(t, nil, "")

	assertCost(t, allocs, "team-a", 2*unitAllocationCost, 0)
	assertCost(t, allocs, "team-b", unitAllocationCost, 0)
	assertCost(t, allocs, "monitoring", unitAllocationCost, 0)
	assertCost(t, allocs, "tools", unitAllocationCost, 0)
}

func TestFilterAndAggregate_SharedNamespace_Weighted(t *testing.T) {
	sharing := &AllocationSharingOptions{
		Namespaces: []string{"monitoring"},
		Split:      opencost.ShareWeighted,
	}
	allocs := aggregateForTest(t, sharing, "")

	if _, ok := allocs["monitoring"]; ok {
		t.Fatalf("shared namespace must not be reported on its own; have %v", allocationNames(allocs))
	}

	// monitoring (6.0) is split by cost: team-a 12/24, team-b 6/24, tools 6/24.
	assertCost(t, allocs, "team-a", 12+3, 3)
	assertCost(t, allocs, "team-b", 6+1.5, 1.5)
	assertCost(t, allocs, "tools", 6+1.5, 1.5)

	// Sharing moves cost around; it must not create or lose any.
	if got := totalCost(allocs); !approxEqual(got, 5*unitAllocationCost) {
		t.Errorf("total cost = %.4f, want %.4f", got, 5*unitAllocationCost)
	}
}

func TestFilterAndAggregate_SharedNamespace_Even(t *testing.T) {
	sharing := &AllocationSharingOptions{
		Namespaces: []string{"monitoring"},
		Split:      opencost.ShareEven,
	}
	allocs := aggregateForTest(t, sharing, "")

	assertCost(t, allocs, "team-a", 12+2, 2)
	assertCost(t, allocs, "team-b", 6+2, 2)
	assertCost(t, allocs, "tools", 6+2, 2)
}

func TestFilterAndAggregate_SharedNamespaceAndLabel(t *testing.T) {
	sharing := &AllocationSharingOptions{
		Namespaces: []string{"monitoring"},
		Labels:     map[string][]string{"team": {"platform"}},
		Split:      opencost.ShareWeighted,
	}
	allocs := aggregateForTest(t, sharing, "")

	if len(allocs) != 2 {
		t.Fatalf("expected only team-a and team-b, got %v", allocationNames(allocs))
	}

	// monitoring + tools (12.0) split 12:6 between team-a and team-b.
	assertCost(t, allocs, "team-a", 12+8, 8)
	assertCost(t, allocs, "team-b", 6+4, 4)
}

func TestFilterAndAggregate_SharedOverhead(t *testing.T) {
	sharing := &AllocationSharingOptions{
		Namespaces:      []string{"monitoring", "tools"},
		Split:           opencost.ShareWeighted,
		MonthlyOverhead: 3 * hoursPerMonth, // 3.0 per hour, the window is one hour
	}
	allocs := aggregateForTest(t, sharing, "")

	// Shared workloads (12.0) plus overhead (3.0) split 12:6.
	assertCost(t, allocs, "team-a", 12+10, 10)
	assertCost(t, allocs, "team-b", 6+5, 5)
}

func TestFilterAndAggregate_FilterKeepsSharedCost(t *testing.T) {
	sharing := &AllocationSharingOptions{
		Namespaces: []string{"monitoring"},
		Split:      opencost.ShareWeighted,
	}

	// Filtering to one team must give it the same shared cost as in the
	// unfiltered result, not all of it and not none of it.
	allocs := aggregateForTest(t, sharing, `namespace:"team-b"`)

	if len(allocs) != 1 {
		t.Fatalf("expected only team-b, got %v", allocationNames(allocs))
	}
	assertCost(t, allocs, "team-b", 6+1.5, 1.5)
}

func TestFilterAndAggregate_FilterKeepsSharedCost_Even(t *testing.T) {
	sharing := &AllocationSharingOptions{
		Namespaces: []string{"monitoring"},
		Split:      opencost.ShareEven,
	}

	// Unfiltered, monitoring (6.0) is split evenly over team-a, team-b and
	// tools: 2.0 each. Filtering to team-b must keep that 2.0; it must not
	// grow because the filtered groups were counted as one.
	allocs := aggregateForTest(t, sharing, `namespace:"team-b"`)

	if len(allocs) != 1 {
		t.Fatalf("expected only team-b, got %v", allocationNames(allocs))
	}
	assertCost(t, allocs, "team-b", 6+2, 2)
}

func TestFilterAndAggregate_SharingWithoutAggregation(t *testing.T) {
	sharing := &AllocationSharingOptions{
		Namespaces: []string{"monitoring"},
		Split:      opencost.ShareWeighted,
	}

	// No aggregation (as the MCP server passes when "aggregate" is empty)
	// must not merge the recipients into one allocation: it falls back to the
	// default container-level aggregation.
	allocs := aggregateByForTest(t, nil, sharing, "")

	want := []string{
		"cluster1/node1/team-a/a1/main",
		"cluster1/node1/team-a/a2/main",
		"cluster1/node1/team-b/b1/main",
		"cluster1/node1/tools/argocd/main",
	}
	if got := allocationNames(allocs); !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}

	// monitoring (6.0) split equally over four equal containers.
	for _, name := range want {
		assertCost(t, allocs, name, 6+1.5, 1.5)
	}
}

func TestFilterAndAggregate_FilterWithoutSharing(t *testing.T) {
	allocs := aggregateForTest(t, nil, `namespace:"team-b"`)

	if len(allocs) != 1 {
		t.Fatalf("expected only team-b, got %v", allocationNames(allocs))
	}
	assertCost(t, allocs, "team-b", unitAllocationCost, 0)
}

func TestFilterAndAggregate_SharedCostBreakdown(t *testing.T) {
	sharing := &AllocationSharingOptions{
		Namespaces:       []string{"monitoring"},
		Split:            opencost.ShareWeighted,
		IncludeBreakdown: true,
	}
	allocs := aggregateForTest(t, sharing, "")

	breakdown := allocs["team-a"].SharedCostBreakdown
	entry, ok := breakdown["monitoring"]
	if !ok {
		t.Fatalf("expected a shared cost breakdown entry for monitoring, got %v", breakdown)
	}
	if !approxEqual(entry.TotalCost, 3) {
		t.Errorf("monitoring breakdown for team-a = %.4f, want 3", entry.TotalCost)
	}
}

func TestAllocationSharingOptions_IsEnabled(t *testing.T) {
	var nilOpts *AllocationSharingOptions
	if nilOpts.IsEnabled() {
		t.Error("nil options must not be enabled")
	}
	if (&AllocationSharingOptions{Split: opencost.ShareEven}).IsEnabled() {
		t.Error("a split alone must not enable sharing")
	}
	for _, opts := range []*AllocationSharingOptions{
		{Namespaces: []string{"monitoring"}},
		{Labels: map[string][]string{"team": {"platform"}}},
		{MonthlyOverhead: 100},
	} {
		if !opts.IsEnabled() {
			t.Errorf("%+v should be enabled", opts)
		}
	}
}

func TestParseShareSplit(t *testing.T) {
	for input, want := range map[string]string{
		"":          opencost.ShareWeighted,
		"weighted":  opencost.ShareWeighted,
		" Weighted": opencost.ShareWeighted,
		"even":      opencost.ShareEven,
		"EVEN":      opencost.ShareEven,
	} {
		got, err := parseShareSplit(input)
		if err != nil {
			t.Errorf("parseShareSplit(%q): unexpected error %v", input, err)
			continue
		}
		if got != want {
			t.Errorf("parseShareSplit(%q) = %q, want %q", input, got, want)
		}
	}

	if _, err := parseShareSplit("proportional"); err == nil {
		t.Error("expected an error for an unknown split")
	}
}

func TestParseSharedNamespaces(t *testing.T) {
	got := parseSharedNamespaces(" kube-system, monitoring,,kube-system ,")
	want := []string{"kube-system", "monitoring"}
	if !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
	if got := parseSharedNamespaces(""); got != nil {
		t.Errorf("empty input: got %v, want nil", got)
	}
}

func TestParseSharedLabels(t *testing.T) {
	got, err := parseSharedLabels("team:platform, team=infra,app:argocd,team:platform")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !slices.Equal(got["team"], []string{"platform", "infra"}) {
		t.Errorf("team = %v", got["team"])
	}
	if !slices.Equal(got["app"], []string{"argocd"}) {
		t.Errorf("app = %v", got["app"])
	}

	for _, bad := range []string{"team", "team:", ":platform"} {
		if _, err := parseSharedLabels(bad); err == nil {
			t.Errorf("expected an error for %q", bad)
		}
	}

	if got, err := parseSharedLabels(" "); err != nil || got != nil {
		t.Errorf("blank input: got %v, %v; want nil, nil", got, err)
	}
}

func TestParseSharedOverhead(t *testing.T) {
	if got, err := parseSharedOverhead("1500.5"); err != nil || got != 1500.5 {
		t.Errorf("got %v, %v; want 1500.5, nil", got, err)
	}
	if got, err := parseSharedOverhead(""); err != nil || got != 0 {
		t.Errorf("empty: got %v, %v; want 0, nil", got, err)
	}
	for _, bad := range []string{"abc", "-1", "NaN", "nan", "Inf", "+Inf", "-Inf", "infinity"} {
		if _, err := parseSharedOverhead(bad); err == nil {
			t.Errorf("expected an error for %q", bad)
		}
	}
}

func TestDefaultAllocationSharingOptions_FromEnv(t *testing.T) {
	t.Setenv(env.SharedNamespacesEnvVar, "kube-system,monitoring")
	t.Setenv(env.SharedLabelsEnvVar, "team:platform")
	t.Setenv(env.SharedOverheadEnvVar, "1460")
	t.Setenv(env.ShareSplitEnvVar, "even")

	opts, err := DefaultAllocationSharingOptions()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !slices.Equal(opts.Namespaces, []string{"kube-system", "monitoring"}) {
		t.Errorf("namespaces = %v", opts.Namespaces)
	}
	if !slices.Equal(opts.Labels["team"], []string{"platform"}) {
		t.Errorf("labels = %v", opts.Labels)
	}
	if opts.MonthlyOverhead != 1460 {
		t.Errorf("overhead = %v", opts.MonthlyOverhead)
	}
	if opts.Split != opencost.ShareEven {
		t.Errorf("split = %v", opts.Split)
	}
}

func TestDefaultAllocationSharingOptions_Unset(t *testing.T) {
	t.Setenv(env.SharedNamespacesEnvVar, "")
	t.Setenv(env.SharedLabelsEnvVar, "")
	t.Setenv(env.SharedOverheadEnvVar, "")
	t.Setenv(env.ShareSplitEnvVar, "")

	opts, err := DefaultAllocationSharingOptions()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if opts.IsEnabled() {
		t.Errorf("sharing must be off by default, got %+v", opts)
	}
}

func TestDefaultAllocationSharingOptions_Invalid(t *testing.T) {
	t.Setenv(env.SharedOverheadEnvVar, "lots")
	if _, err := DefaultAllocationSharingOptions(); err == nil {
		t.Error("expected an error for an invalid SHARED_OVERHEAD")
	}
}

func TestParseAllocationSharingFromQuery(t *testing.T) {
	defaults := &AllocationSharingOptions{
		Namespaces:      []string{"kube-system"},
		Labels:          map[string][]string{"team": {"platform"}},
		Split:           opencost.ShareWeighted,
		MonthlyOverhead: 100,
	}

	t.Run("defaults are kept without parameters", func(t *testing.T) {
		opts, err := ParseAllocationSharingFromQuery(httputil.NewQueryParams(url.Values{}), defaults)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !slices.Equal(opts.Namespaces, defaults.Namespaces) || opts.MonthlyOverhead != 100 || opts.Split != opencost.ShareWeighted {
			t.Errorf("got %+v, want the defaults", opts)
		}
	})

	t.Run("parameters override the defaults", func(t *testing.T) {
		q := url.Values{}
		q.Set("shareNamespaces", "monitoring,ingress-nginx")
		q.Set("shareLabels", "app:argocd")
		q.Set("shareCost", "250")
		q.Set("shareSplit", "even")
		q.Set("includeSharedCostBreakdown", "true")

		opts, err := ParseAllocationSharingFromQuery(httputil.NewQueryParams(q), defaults)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !slices.Equal(opts.Namespaces, []string{"monitoring", "ingress-nginx"}) {
			t.Errorf("namespaces = %v", opts.Namespaces)
		}
		if len(opts.Labels) != 1 || !slices.Equal(opts.Labels["app"], []string{"argocd"}) {
			t.Errorf("labels = %v", opts.Labels)
		}
		if opts.MonthlyOverhead != 250 || opts.Split != opencost.ShareEven || !opts.IncludeBreakdown {
			t.Errorf("got %+v", opts)
		}
	})

	t.Run("empty parameters switch defaults off", func(t *testing.T) {
		q := url.Values{}
		q.Set("shareNamespaces", "")
		q.Set("shareLabels", "")
		q.Set("shareCost", "")

		opts, err := ParseAllocationSharingFromQuery(httputil.NewQueryParams(q), defaults)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if opts.IsEnabled() {
			t.Errorf("expected sharing to be off, got %+v", opts)
		}
	})

	t.Run("shared cost breakdown values", func(t *testing.T) {
		for value, want := range map[string]bool{"true": true, "1": true, "false": false, "0": false, "": false} {
			q := url.Values{}
			q.Set("includeSharedCostBreakdown", value)
			opts, err := ParseAllocationSharingFromQuery(httputil.NewQueryParams(q), defaults)
			if err != nil {
				t.Errorf("%q: unexpected error: %v", value, err)
				continue
			}
			if opts.IncludeBreakdown != want {
				t.Errorf("%q: IncludeBreakdown = %v, want %v", value, opts.IncludeBreakdown, want)
			}
		}
	})

	t.Run("defaults are not mutated", func(t *testing.T) {
		q := url.Values{}
		q.Set("shareNamespaces", "monitoring")
		if _, err := ParseAllocationSharingFromQuery(httputil.NewQueryParams(q), defaults); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !slices.Equal(defaults.Namespaces, []string{"kube-system"}) {
			t.Errorf("defaults were mutated: %v", defaults.Namespaces)
		}
	})

	for name, q := range map[string]url.Values{
		"bad split":     {"shareSplit": {"random"}},
		"bad cost":      {"shareCost": {"-5"}},
		"NaN cost":      {"shareCost": {"NaN"}},
		"Inf cost":      {"shareCost": {"Inf"}},
		"bad breakdown": {"includeSharedCostBreakdown": {"tru"}},
		"bad labels":    {"shareLabels": {"platform"}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ParseAllocationSharingFromQuery(httputil.NewQueryParams(q), defaults)
			if !errors.Is(err, ErrBadRequest) {
				t.Errorf("expected ErrBadRequest, got %v", err)
			}
		})
	}
}
