package costmodel

import (
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/opencost"
)

func TestPodEqualNil(t *testing.T) {
	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	p := &pod{
		Window: opencost.NewClosedWindow(start, end),
		Start:  start,
		End:    end,
		Key:    newPodKey("cluster1", "ns1", "pod1"),
	}
	same := &pod{
		Window: opencost.NewClosedWindow(start, end),
		Start:  start,
		End:    end,
		Key:    newPodKey("cluster1", "ns1", "pod1"),
	}

	var nilPod *pod

	if p.equal(nil) {
		t.Errorf("expected non-nil pod.equal(nil) to be false")
	}
	if nilPod.equal(p) {
		t.Errorf("expected (*pod)(nil).equal(non-nil) to be false")
	}
	if !nilPod.equal(nil) {
		t.Errorf("expected (*pod)(nil).equal(nil) to be true")
	}
	if !p.equal(same) {
		t.Errorf("expected identical pods to be equal")
	}
}

func TestPVEqualNil(t *testing.T) {
	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	v := &pv{
		Start:          start,
		End:            end,
		Bytes:          10 * Gi,
		CostPerGiBHour: 0.05,
		Cluster:        "cluster1",
		Name:           "pv1",
		StorageClass:   "standard",
	}
	same := v.clone()

	var nilPV *pv

	if v.equal(nil) {
		t.Errorf("expected non-nil pv.equal(nil) to be false")
	}
	if nilPV.equal(v) {
		t.Errorf("expected (*pv)(nil).equal(non-nil) to be false")
	}
	if !nilPV.equal(nil) {
		t.Errorf("expected (*pv)(nil).equal(nil) to be true")
	}
	if !v.equal(same) {
		t.Errorf("expected identical pvs to be equal")
	}
}
