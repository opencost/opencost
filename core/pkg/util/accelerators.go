package util

import (
	"regexp"
	"strings"

	v1 "k8s.io/api/core/v1"
)

// AcceleratorResourceNames are the extended resource names that device plugins
// from vendors other than NVIDIA use to advertise accelerators. They are counted
// as GPUs alongside "nvidia.com/gpu", which is handled separately because of GPU
// sharing. Only device-level names are listed, so a node that also advertises
// per-core resources (for example "aws.amazon.com/neuroncore") is not counted
// twice.
//
// Each name is a distinct device (a device is bound to one driver, so for
// example an Intel GPU is exposed as either "gpu.intel.com/i915" or
// "gpu.intel.com/xe", never both). Counts are therefore summed across names.
var AcceleratorResourceNames = []string{
	"amd.com/gpu",
	"gpu.intel.com/i915",
	"gpu.intel.com/xe",
	"google.com/tpu",
	"aws.amazon.com/neuron",
}

var nonAlphanumeric = regexp.MustCompile(`[^a-zA-Z0-9_]`)

// SanitizeResourceName returns the form of a Kubernetes resource name that
// kube-state-metrics uses for label values ("amd.com/gpu" becomes "amd_com_gpu").
func SanitizeResourceName(name string) string {
	return nonAlphanumeric.ReplaceAllString(name, "_")
}

// IsAcceleratorResourceName reports whether name is one of
// AcceleratorResourceNames, in its Kubernetes form ("amd.com/gpu") or in the
// sanitized form kube-state-metrics uses for labels ("amd_com_gpu").
func IsAcceleratorResourceName(name string) bool {
	for _, n := range AcceleratorResourceNames {
		if name == n || name == SanitizeResourceName(n) {
			return true
		}
	}
	return false
}

// ResourceNameRegex returns a PromQL regex alternation that matches one
// resource name in both its Kubernetes and its sanitized label forms, for
// example `amd_com_gpu|amd[.]com/gpu`.
func ResourceNameRegex(name string) string {
	return SanitizeResourceName(name) + "|" + strings.ReplaceAll(name, ".", "[.]")
}

// AcceleratorCapacity returns the total number of accelerators in a node's
// capacity (or allocatable) list, summed across AcceleratorResourceNames. The
// second result is false when none of the names has a non-zero quantity.
func AcceleratorCapacity(resources v1.ResourceList) (float64, bool) {
	total := 0.0
	found := false
	for _, name := range AcceleratorResourceNames {
		if q, ok := resources[v1.ResourceName(name)]; ok && q.Value() != 0 {
			total += float64(q.Value())
			found = true
		}
	}
	return total, found
}

// AcceleratorRequest returns the total number of accelerators a container
// requests, summed across AcceleratorResourceNames. For each name the request
// is used, falling back to the limit when no request is set (Kubernetes
// defaults the request of an extended resource to its limit). The second
// result is false when the container neither requests nor limits any of the
// names.
func AcceleratorRequest(requests, limits v1.ResourceList) (float64, bool) {
	total := 0.0
	found := false
	for _, name := range AcceleratorResourceNames {
		rn := v1.ResourceName(name)
		if q, ok := requests[rn]; ok {
			total += q.AsApproximateFloat64()
			found = true
		} else if q, ok := limits[rn]; ok {
			total += q.AsApproximateFloat64()
			found = true
		}
	}
	return total, found
}
