package costmodel

import (
	"math"
	"testing"

	"github.com/opencost/opencost/pkg/cloud/models"
)

type infTestProvider struct {
	mockProvider
	cfg *models.CustomPricing
}

func (p *infTestProvider) GetConfig() (*models.CustomPricing, error) {
	return p.cfg, nil
}

func TestGetNodePricing_NonFiniteFallsBackToCustomPricing(t *testing.T) {
	cm := &CostModel{
		Provider: &infTestProvider{
			cfg: &models.CustomPricing{
				CPU: "0.04",
				GPU: "0.95",
				RAM: "0.005",
			},
		},
	}

	cases := []struct {
		name string
		val  float64
	}{
		{name: "positive_inf", val: math.Inf(1)},
		{name: "negative_inf", val: math.Inf(-1)},
		{name: "nan", val: math.NaN()},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			nk := nodeKey{Cluster: "c1", Node: "n1"}
			nm := map[nodeKey]*nodePricing{
				nk: {
					CostPerCPUHr:    tc.val,
					CostPerGPUHr:    tc.val,
					CostPerRAMGiBHr: tc.val,
				},
			}
			got := cm.getNodePricing(nm, nk)
			if got.CostPerCPUHr != 0.04 {
				t.Errorf("CostPerCPUHr = %v, want custom fallback 0.04", got.CostPerCPUHr)
			}
			if got.CostPerGPUHr != 0.95 {
				t.Errorf("CostPerGPUHr = %v, want custom fallback 0.95", got.CostPerGPUHr)
			}
			if got.CostPerRAMGiBHr != 0.005 {
				t.Errorf("CostPerRAMGiBHr = %v, want custom fallback 0.005", got.CostPerRAMGiBHr)
			}
		})
	}
}
