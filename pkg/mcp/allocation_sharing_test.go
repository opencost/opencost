package mcp

import (
	"errors"
	"slices"
	"testing"

	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/pkg/costmodel"
)

func TestApplyAllocationSharingParams(t *testing.T) {
	defaults := func() *costmodel.AllocationSharingOptions {
		return &costmodel.AllocationSharingOptions{
			Namespaces: []string{"kube-system"},
			Split:      opencost.ShareWeighted,
		}
	}

	t.Run("empty parameters keep the defaults", func(t *testing.T) {
		sharing := defaults()
		if err := applyAllocationSharingParams(sharing, &AllocationQuery{}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !slices.Equal(sharing.Namespaces, []string{"kube-system"}) || sharing.Split != opencost.ShareWeighted {
			t.Errorf("defaults changed: %+v", sharing)
		}
	})

	t.Run("parameters override the defaults", func(t *testing.T) {
		sharing := defaults()
		err := applyAllocationSharingParams(sharing, &AllocationQuery{
			ShareNamespaces: "monitoring,argocd",
			ShareLabels:     "team:platform",
			ShareCost:       1500,
			ShareSplit:      "even",
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !slices.Equal(sharing.Namespaces, []string{"monitoring", "argocd"}) {
			t.Errorf("namespaces = %v", sharing.Namespaces)
		}
		if !slices.Equal(sharing.Labels["team"], []string{"platform"}) {
			t.Errorf("labels = %v", sharing.Labels)
		}
		if sharing.MonthlyOverhead != 1500 || sharing.Split != opencost.ShareEven {
			t.Errorf("got %+v", sharing)
		}
	})

	t.Run("invalid values are rejected", func(t *testing.T) {
		err := applyAllocationSharingParams(defaults(), &AllocationQuery{ShareSplit: "random"})
		if !errors.Is(err, costmodel.ErrBadRequest) {
			t.Errorf("expected ErrBadRequest, got %v", err)
		}
	})
}
