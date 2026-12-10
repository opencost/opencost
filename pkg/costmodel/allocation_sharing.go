package costmodel

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/opencost/opencost/core/pkg/filter/allocation"
	"github.com/opencost/opencost/core/pkg/filter/ast"
	"github.com/opencost/opencost/core/pkg/filter/ops"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/util/mapper"
	"github.com/opencost/opencost/pkg/env"
)

// hoursPerMonth converts a monthly shared overhead into the hourly cost that
// the allocation engine distributes. 730 = 365 * 24 / 12.
const hoursPerMonth = 730.0

// sharedOverheadName is the name of the allocation that carries a fixed
// shared overhead cost (it is suffixed with opencost.SharedSuffix).
const sharedOverheadName = "overhead"

// Query parameter names. They match the names used by the Kubecost allocation
// API so existing reports and users can reuse them.
const (
	shareNamespacesParam            = "shareNamespaces"
	shareLabelsParam                = "shareLabels"
	shareSplitParam                 = "shareSplit"
	shareCostParam                  = "shareCost"
	includeSharedCostBreakdownParam = "includeSharedCostBreakdown"
)

// AllocationSharingOptions describes costs that belong to shared workloads
// (for example monitoring, ingress or the platform team's tooling) and should
// be distributed over the tenants instead of being reported on their own.
//
// Allocations matching Namespaces or Labels are removed from the results and
// their cost is added to the remaining aggregated allocations, together with
// an optional fixed MonthlyOverhead. Split decides how: proportionally to each
// aggregation's own cost (weighted) or in equal parts (even).
type AllocationSharingOptions struct {
	// Namespaces whose allocations are shared.
	Namespaces []string
	// Labels whose allocations are shared, as label key -> accepted values.
	// Keys use the same (sanitized) form as allocation label filters.
	Labels map[string][]string
	// Split is opencost.ShareWeighted or opencost.ShareEven.
	Split string
	// MonthlyOverhead is a fixed cost per month that is distributed like the
	// shared workloads, e.g. a platform team's effort or licences.
	MonthlyOverhead float64
	// IncludeBreakdown adds a SharedCostBreakdown to every allocation that
	// shows which shared namespace, label or overhead the shared cost came from.
	IncludeBreakdown bool
}

// IsEnabled reports whether any shared cost is configured.
func (o *AllocationSharingOptions) IsEnabled() bool {
	if o == nil {
		return false
	}
	return len(o.Namespaces) > 0 || len(o.Labels) > 0 || o.MonthlyOverhead > 0
}

// shareFilter returns a filter that matches every allocation that belongs to a
// shared namespace or carries a shared label value, or nil if there is none.
func (o *AllocationSharingOptions) shareFilter() ast.FilterNode {
	if o == nil {
		return nil
	}

	var nodes []ast.FilterNode
	for _, ns := range o.Namespaces {
		nodes = append(nodes, ops.Eq(allocation.FieldNamespace, ns))
	}

	// Iterate keys in order so the filter is deterministic.
	keys := make([]string, 0, len(o.Labels))
	for key := range o.Labels {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, key := range keys {
		for _, value := range o.Labels[key] {
			nodes = append(nodes, ops.Eq(ops.WithKey(allocation.FieldLabel, key), value))
		}
	}

	switch len(nodes) {
	case 0:
		return nil
	case 1:
		return nodes[0]
	default:
		return ops.Or(nodes[0], nodes[1], nodes[2:]...)
	}
}

// applyTo sets the sharing fields of the given aggregation options.
func (o *AllocationSharingOptions) applyTo(opts *opencost.AllocationAggregationOptions) {
	if !o.IsEnabled() || opts == nil {
		return
	}

	opts.Share = o.shareFilter()
	opts.SharedNamespaces = slices.Clone(o.Namespaces)
	if len(o.Labels) > 0 {
		opts.SharedLabels = make(map[string][]string, len(o.Labels))
		for key, values := range o.Labels {
			opts.SharedLabels[key] = slices.Clone(values)
		}
	}
	opts.ShareSplit = o.Split
	if opts.ShareSplit == "" {
		opts.ShareSplit = opencost.ShareWeighted
	}
	if o.MonthlyOverhead > 0 {
		opts.SharedHourlyCosts = map[string]float64{
			sharedOverheadName: o.MonthlyOverhead / hoursPerMonth,
		}
	}
	opts.IncludeSharedCostBreakdown = o.IncludeBreakdown
}

// parseShareSplit converts the user-facing split names into the engine's
// constants. An empty value means weighted, which matches Kubecost.
func parseShareSplit(value string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "", "weighted":
		return opencost.ShareWeighted, nil
	case "even":
		return opencost.ShareEven, nil
	default:
		return "", fmt.Errorf("invalid share split %q: must be \"weighted\" or \"even\"", value)
	}
}

// parseSharedNamespaces splits a comma-separated namespace list, dropping
// blanks and duplicates.
func parseSharedNamespaces(value string) []string {
	var namespaces []string
	for _, ns := range strings.Split(value, ",") {
		ns = strings.TrimSpace(ns)
		if ns != "" && !slices.Contains(namespaces, ns) {
			namespaces = append(namespaces, ns)
		}
	}
	return namespaces
}

// parseSharedLabels parses a comma-separated list of label selectors in the
// form "key:value" (also accepted: "key=value"). Several values for the same
// key are combined.
func parseSharedLabels(value string) (map[string][]string, error) {
	labels := map[string][]string{}
	for _, item := range strings.Split(value, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		key, val, ok := strings.Cut(item, ":")
		if !ok {
			key, val, ok = strings.Cut(item, "=")
		}
		key, val = strings.TrimSpace(key), strings.TrimSpace(val)
		if !ok || key == "" || val == "" {
			return nil, fmt.Errorf("invalid shared label %q: expected \"key:value\"", item)
		}
		if !slices.Contains(labels[key], val) {
			labels[key] = append(labels[key], val)
		}
	}
	if len(labels) == 0 {
		return nil, nil
	}
	return labels, nil
}

// parseSharedOverhead parses a non-negative monthly cost.
func parseSharedOverhead(value string) (float64, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, nil
	}
	cost, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid shared cost %q: %w", value, err)
	}
	// ParseFloat accepts "NaN" and "Inf", which would silently disable the
	// overhead or turn every cost into a non-finite value.
	if math.IsNaN(cost) || math.IsInf(cost, 0) {
		return 0, fmt.Errorf("invalid shared cost %q: must be a finite number", value)
	}
	if cost < 0 {
		return 0, fmt.Errorf("invalid shared cost %q: must not be negative", value)
	}
	return cost, nil
}

// DefaultAllocationSharingOptions returns the sharing configured through the
// SHARED_NAMESPACES, SHARED_LABELS, SHARED_OVERHEAD and SHARE_SPLIT
// environment variables. Invalid values are returned as an error so that a
// misconfiguration is visible instead of silently ignored.
func DefaultAllocationSharingOptions() (*AllocationSharingOptions, error) {
	opts := &AllocationSharingOptions{
		Namespaces: parseSharedNamespaces(env.GetSharedNamespaces()),
	}

	var err error
	if opts.Labels, err = parseSharedLabels(env.GetSharedLabels()); err != nil {
		return nil, fmt.Errorf("%s: %w", env.SharedLabelsEnvVar, err)
	}
	if opts.MonthlyOverhead, err = parseSharedOverhead(env.GetSharedOverhead()); err != nil {
		return nil, fmt.Errorf("%s: %w", env.SharedOverheadEnvVar, err)
	}
	if opts.Split, err = parseShareSplit(env.GetShareSplit()); err != nil {
		return nil, fmt.Errorf("%s: %w", env.ShareSplitEnvVar, err)
	}
	return opts, nil
}

// ParseAllocationSharingFromQuery returns the sharing options for an
// allocation request. Every parameter that is present in the query replaces
// the matching default, so a request can also switch a default off, e.g. with
// an empty "shareNamespaces=". Invalid values wrap ErrBadRequest.
func ParseAllocationSharingFromQuery(qp mapper.PrimitiveMapReader, defaults *AllocationSharingOptions) (*AllocationSharingOptions, error) {
	opts := &AllocationSharingOptions{}
	if defaults != nil {
		*opts = *defaults
		opts.Namespaces = slices.Clone(defaults.Namespaces)
		if defaults.Labels != nil {
			opts.Labels = make(map[string][]string, len(defaults.Labels))
			for key, values := range defaults.Labels {
				opts.Labels[key] = slices.Clone(values)
			}
		}
	}

	if qp.Has(shareNamespacesParam) {
		opts.Namespaces = parseSharedNamespaces(qp.Get(shareNamespacesParam, ""))
	}
	if qp.Has(shareLabelsParam) {
		labels, err := parseSharedLabels(qp.Get(shareLabelsParam, ""))
		if err != nil {
			return nil, fmt.Errorf("%w - invalid '%s' parameter: %w", ErrBadRequest, shareLabelsParam, err)
		}
		opts.Labels = labels
	}
	if qp.Has(shareCostParam) {
		cost, err := parseSharedOverhead(qp.Get(shareCostParam, ""))
		if err != nil {
			return nil, fmt.Errorf("%w - invalid '%s' parameter: %w", ErrBadRequest, shareCostParam, err)
		}
		opts.MonthlyOverhead = cost
	}
	if qp.Has(shareSplitParam) {
		split, err := parseShareSplit(qp.Get(shareSplitParam, ""))
		if err != nil {
			return nil, fmt.Errorf("%w - invalid '%s' parameter: %w", ErrBadRequest, shareSplitParam, err)
		}
		opts.Split = split
	}
	if qp.Has(includeSharedCostBreakdownParam) {
		// Parse explicitly: GetBool would silently turn a typo such as "tru"
		// into false. An empty value turns the breakdown off, like the other
		// sharing parameters.
		value := strings.TrimSpace(qp.Get(includeSharedCostBreakdownParam, ""))
		breakdown := false
		if value != "" {
			var err error
			if breakdown, err = strconv.ParseBool(value); err != nil {
				return nil, fmt.Errorf("%w - invalid '%s' parameter: %w", ErrBadRequest, includeSharedCostBreakdownParam, err)
			}
		}
		opts.IncludeBreakdown = breakdown
	}

	return opts, nil
}
