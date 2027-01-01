// Package migutil recognises NVIDIA MIG device resources, as advertised by the
// NVIDIA device plugin with MIG_STRATEGY=mixed, and works out what share of a
// physical GPU each one is.
package migutil

import (
	"regexp"
	"strconv"
	"strings"

	v1 "k8s.io/api/core/v1"
)

// migResourcePattern matches the Kubernetes resource names of MIG devices, such
// as "nvidia.com/mig-3g.40gb". An optional compute instance prefix
// ("1c.3g.40gb") and profile suffixes such as "+me", "-me", "+me.all" or "+gfx"
// are allowed.
var migResourcePattern = regexp.MustCompile(`^nvidia\.com/mig-(?:(\d+)c\.)?(\d+)g\.(\d+)gb`)

// Profile is the compute part of a MIG profile name.
type Profile struct {
	// ComputeSlices is the number of compute slices of the device: the "c"
	// count for compute instance profiles, otherwise the "g" count.
	ComputeSlices int
	// GPUInstanceSlices is the "g" count of the profile.
	GPUInstanceSlices int
	// MemoryGB is the memory size in the profile name.
	MemoryGB int
}

// ParseResource returns the profile of a MIG resource name and true, or false
// if the name is not a MIG resource.
func ParseResource(name string) (Profile, bool) {
	m := migResourcePattern.FindStringSubmatch(name)
	if m == nil {
		return Profile{}, false
	}
	g, _ := strconv.Atoi(m[2])
	mem, _ := strconv.Atoi(m[3])
	c := g
	if m[1] != "" {
		c, _ = strconv.Atoi(m[1])
	}
	if g <= 0 || c <= 0 {
		return Profile{}, false
	}
	return Profile{ComputeSlices: c, GPUInstanceSlices: g, MemoryGB: mem}, true
}

// IsMIGResource reports whether name is a MIG resource name.
func IsMIGResource(name string) bool {
	_, ok := ParseResource(name)
	return ok
}

// GPUProductLabel is the node label GPU Feature Discovery sets to the GPU model.
const GPUProductLabel = "nvidia.com/gpu.product"

// DefaultComputeSlices is the number of compute slices of a full GPU on the
// GPUs with the most MIG support (A100, H100, H200, B200, B300, GB200, GB300),
// per the NVIDIA MIG user guide.
const DefaultComputeSlices = 7

// computeSlicesByProduct lists the GPUs whose full GPU has fewer compute
// slices, keyed by a substring of the nvidia.com/gpu.product label value.
// Source: "Supported MIG Profiles" in the NVIDIA MIG user guide.
var computeSlicesByProduct = []struct {
	match  string
	slices int
}{
	{"A30", 4},
	{"RTX-PRO-6000", 4},
	{"RTX-PRO-5000", 2},
	{"RTX-PRO-4500", 2},
}

// ComputeSlicesForProduct returns the number of compute slices of a full GPU
// for a nvidia.com/gpu.product label value, or DefaultComputeSlices when the
// product is unknown.
func ComputeSlicesForProduct(product string) int {
	p := strings.ToUpper(strings.ReplaceAll(product, " ", "-"))
	for _, e := range computeSlicesByProduct {
		if strings.Contains(p, e.match) {
			return e.slices
		}
	}
	return DefaultComputeSlices
}

// GPUFraction returns the share of a physical GPU that one device of the MIG
// resource name represents, as its compute slices over the compute slices of
// the full GPU. It returns false if name is not a MIG resource.
func GPUFraction(name, product string) (float64, bool) {
	p, ok := ParseResource(name)
	if !ok {
		return 0, false
	}
	total := ComputeSlicesForProduct(product)
	f := float64(p.ComputeSlices) / float64(total)
	if f > 1 {
		f = 1
	}
	return f, true
}

// HasMIGResource reports whether a resource list has a MIG device resource.
func HasMIGResource(resources v1.ResourceList) bool {
	for name := range resources {
		if IsMIGResource(string(name)) {
			return true
		}
	}
	return false
}

// Replicas returns how many times each device of a MIG resource is advertised
// when GPU Feature Discovery shares it with time-slicing, read from the node's
// "<resource>.replicas" label, or 1 when it is not shared. A resource renamed
// with the default ".shared" suffix is looked up under its original name,
// which is the name GFD uses for the labels.
func Replicas(name string, nodeLabels map[string]string) int {
	base := strings.TrimSuffix(name, ".shared")
	if v, ok := nodeLabels[base+".replicas"]; ok {
		if r, err := strconv.Atoi(v); err == nil && r > 1 {
			return r
		}
	}
	return 1
}

// GPUShare returns the share of a physical GPU that a container's MIG devices
// represent, on a node with the given labels: the sum over its MIG resources of
// the device count times the GPU fraction of the profile, divided by the
// time-slicing replicas of the profile. The GPU model is read from the
// nvidia.com/gpu.product label. Requests are used when they have MIG
// resources, otherwise limits, as for nvidia.com/gpu. The second value is
// false when neither has MIG resources.
func GPUShare(requests, limits v1.ResourceList, nodeLabels map[string]string) (float64, bool) {
	resources := requests
	if !HasMIGResource(requests) {
		resources = limits
	}
	product := nodeLabels[GPUProductLabel]
	share := 0.0
	found := false
	for name, quantity := range resources {
		if fraction, ok := GPUFraction(string(name), product); ok {
			share += quantity.AsApproximateFloat64() * fraction / float64(Replicas(string(name), nodeLabels))
			found = true
		}
	}
	return share, found
}
