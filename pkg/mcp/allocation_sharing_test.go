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
			ShareCost:       ptr(1500.0),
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

	t.Run("explicit zero share cost switches the default overhead off", func(t *testing.T) {
		sharing := defaults()
		sharing.MonthlyOverhead = 1500
		if err := applyAllocationSharingParams(sharing, &AllocationQuery{ShareCost: ptr(0.0)}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if sharing.MonthlyOverhead != 0 {
			t.Errorf("MonthlyOverhead = %v, want 0", sharing.MonthlyOverhead)
		}
	})

	t.Run("missing share cost keeps the default overhead", func(t *testing.T) {
		sharing := defaults()
		sharing.MonthlyOverhead = 1500
		if err := applyAllocationSharingParams(sharing, &AllocationQuery{ShareSplit: "even"}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if sharing.MonthlyOverhead != 1500 {
			t.Errorf("MonthlyOverhead = %v, want 1500", sharing.MonthlyOverhead)
		}
	})

	t.Run("invalid values are rejected", func(t *testing.T) {
		err := applyAllocationSharingParams(defaults(), &AllocationQuery{ShareSplit: "random"})
		if !errors.Is(err, costmodel.ErrBadRequest) {
			t.Errorf("expected ErrBadRequest, got %v", err)
		}
	})
}

func ptr[T any](v T) *T { return &v }
