package provider

import (
	"testing"

	"github.com/opencost/opencost/core/pkg/clustercache"
)

func TestCustomProviderNodePricingSpotUsageType(t *testing.T) {
	cp := &CustomProvider{
		SpotLabel:      "opencost.node-type",
		SpotLabelValue: "worker",
		Pricing: map[string]*NodePrice{
			"default":      {CPU: "0.01213", RAM: "0.00273"},
			"default,spot": {CPU: "0.32455", RAM: "0.08114"},
		},
	}

	tests := []struct {
		name     string
		labels   map[string]string
		wantCPU  string
		wantSpot bool
	}{
		{
			name:     "node with the spot label",
			labels:   map[string]string{"opencost.node-type": "worker"},
			wantCPU:  "0.32455",
			wantSpot: true,
		},
		{
			name:     "node with another spot label value",
			labels:   map[string]string{"opencost.node-type": "master"},
			wantCPU:  "0.01213",
			wantSpot: false,
		},
		{
			name:     "node without the spot label",
			labels:   map[string]string{},
			wantCPU:  "0.01213",
			wantSpot: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, _, err := cp.NodePricing(cp.GetKey(tt.labels, &clustercache.Node{Labels: tt.labels}))
			if err != nil {
				t.Fatalf("NodePricing: %v", err)
			}
			if node.VCPUCost != tt.wantCPU {
				t.Errorf("VCPUCost: got %s, want %s", node.VCPUCost, tt.wantCPU)
			}
			if node.IsSpot() != tt.wantSpot {
				t.Errorf("IsSpot: got %v, want %v (UsageType %q)", node.IsSpot(), tt.wantSpot, node.UsageType)
			}
		})
	}
}

func TestCustomProviderNodePricingSpotWithoutSpotPrices(t *testing.T) {
	cp := &CustomProvider{
		SpotLabel:      "opencost.node-type",
		SpotLabelValue: "worker",
		Pricing: map[string]*NodePrice{
			"default": {CPU: "0.01213", RAM: "0.00273"},
		},
	}

	labels := map[string]string{"opencost.node-type": "worker"}
	node, _, err := cp.NodePricing(cp.GetKey(labels, &clustercache.Node{Labels: labels}))
	if err != nil {
		t.Fatalf("NodePricing: %v", err)
	}
	if node.IsSpot() {
		t.Errorf("node priced at default rates should not be reported as spot")
	}
}

func TestCustomProviderNodePricingSpotWithMissingSpotPrices(t *testing.T) {
	// The pricing loaders always create a "default,spot" entry, with empty
	// rates for whatever is not configured. Allocation reads the spot CPU and
	// RAM rates together, so a node is only spot when both are set.
	tests := []struct {
		name string
		spot *NodePrice
	}{
		{name: "no spot rates", spot: &NodePrice{}},
		{name: "spot CPU only", spot: &NodePrice{CPU: "0.32455"}},
		{name: "spot RAM only", spot: &NodePrice{RAM: "0.08114"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cp := &CustomProvider{
				SpotLabel:      "opencost.node-type",
				SpotLabelValue: "worker",
				Pricing: map[string]*NodePrice{
					"default":      {CPU: "0.01213", RAM: "0.00273"},
					"default,spot": tt.spot,
				},
			}

			labels := map[string]string{"opencost.node-type": "worker"}
			node, _, err := cp.NodePricing(cp.GetKey(labels, &clustercache.Node{Labels: labels}))
			if err != nil {
				t.Fatalf("NodePricing: %v", err)
			}
			if node.IsSpot() {
				t.Errorf("node without both spot rates should not be reported as spot")
			}
			if node.VCPUCost != "0.01213" || node.RAMCost != "0.00273" {
				t.Errorf("expected default rates, got CPU %q RAM %q", node.VCPUCost, node.RAMCost)
			}
		})
	}
}
