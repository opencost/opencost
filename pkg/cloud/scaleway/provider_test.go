package scaleway

import (
	"testing"

	"github.com/scaleway/scaleway-sdk-go/api/instance/v1"
)

func TestScalewayRefreshCustomPricing(t *testing.T) {
	c := &Scaleway{}
	if err := c.RefreshCustomPricing(); err != nil {
		t.Fatalf("Scaleway.RefreshCustomPricing() unexpected error: %v", err)
	}
}

func TestScalewayNodePricingHandlesOptionalServerTypeFields(t *testing.T) {
	const (
		zone         = "fr-par-1"
		instanceType = "DEV1-S"
	)

	labels := map[string]string{
		"topology.kubernetes.io/zone":      zone,
		"node.kubernetes.io/instance-type": instanceType,
	}

	newScaleway := func(info *instance.ServerType) *Scaleway {
		return &Scaleway{
			Pricing: map[string]*ScalewayPricing{
				zone: {
					NodesInfos: map[string]*instance.ServerType{
						instanceType: info,
					},
				},
			},
		}
	}

	t.Run("nil gpu", func(t *testing.T) {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("NodePricing panicked with nil Gpu: %v", r)
			}
		}()

		scw := newScaleway(&instance.ServerType{
			HourlyPrice: 0.01,
			Ncpus:       2,
			RAM:         2 * 1024 * 1024 * 1024,
			Gpu:         nil,
			PerVolumeConstraint: &instance.ServerTypeVolumeConstraintsByType{
				LSSD: &instance.ServerTypeVolumeConstraintSizes{MinSize: 0},
			},
		})

		node, _, err := scw.NodePricing(&scalewayKey{Labels: labels})
		if err != nil {
			t.Fatalf("NodePricing() unexpected error: %v", err)
		}
		if node.GPU != "0" {
			t.Errorf("GPU = %q, want %q", node.GPU, "0")
		}
	})

	t.Run("nil per-volume constraint", func(t *testing.T) {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("NodePricing panicked with nil PerVolumeConstraint: %v", r)
			}
		}()

		gpu := uint64(0)
		scw := newScaleway(&instance.ServerType{
			HourlyPrice:         0.01,
			Ncpus:               2,
			RAM:                 2 * 1024 * 1024 * 1024,
			Gpu:                 &gpu,
			PerVolumeConstraint: nil,
		})

		node, _, err := scw.NodePricing(&scalewayKey{Labels: labels})
		if err != nil {
			t.Fatalf("NodePricing() unexpected error: %v", err)
		}
		if node.Storage != "0" {
			t.Errorf("Storage = %q, want %q", node.Storage, "0")
		}
	})

	t.Run("nil lssd constraint", func(t *testing.T) {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("NodePricing panicked with nil LSSD: %v", r)
			}
		}()

		gpu := uint64(0)
		scw := newScaleway(&instance.ServerType{
			HourlyPrice:         0.01,
			Ncpus:               2,
			RAM:                 2 * 1024 * 1024 * 1024,
			Gpu:                 &gpu,
			PerVolumeConstraint: &instance.ServerTypeVolumeConstraintsByType{LSSD: nil},
		})

		node, _, err := scw.NodePricing(&scalewayKey{Labels: labels})
		if err != nil {
			t.Fatalf("NodePricing() unexpected error: %v", err)
		}
		if node.Storage != "0" {
			t.Errorf("Storage = %q, want %q", node.Storage, "0")
		}
	})
}
