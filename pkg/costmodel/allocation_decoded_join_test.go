package costmodel

import (
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/util"
)

func TestApprovedRegressionDecodedPodUIDJoinAndLifetime(t *testing.T) {
	start := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	window := opencost.NewClosedWindow(start, end)
	vector := func(offset time.Duration, value float64) *util.Vector {
		return &util.Vector{Timestamp: float64(start.Add(offset).Unix()), Value: value}
	}
	podResult := func(cluster, uid string, first, last time.Duration) *source.PodsResult {
		return source.DecodePodsResult(source.NewQueryResult(map[string]any{
			"cluster_id": cluster, "namespace": "payments", "pod": "checkout", "uid": uid,
		}, []*util.Vector{vector(first, 1), vector(last, 1)}, nil))
	}
	pods := map[podKey]*pod{}
	uidKeys := map[podKey][]podKey{}
	applyPodResults(window, 5*time.Minute, pods, []*source.PodsResult{
		podResult("cluster-a", "uid-old", 0, 30*time.Minute),
		podResult("cluster-a", "uid-new", 30*time.Minute, time.Hour),
		podResult("cluster-b", "uid-other", 0, time.Hour),
	}, true, uidKeys)
	allocated := source.DecodeCPUCoresAllocatedResult(source.NewQueryResult(map[string]any{
		"cluster_id": "cluster-a", "namespace": "payments", "pod": "checkout", "node": "node-a", "container": "api",
	}, []*util.Vector{vector(time.Hour, 0.5)}, nil))
	applyCPUCoresAllocated(pods, []*source.CPUCoresAllocatedResult{allocated}, uidKeys)
	podLabel := source.DecodePodLabelsResult(source.NewQueryResult(map[string]any{
		"cluster_id": "cluster-a", "namespace": "payments", "pod": "checkout", "label_team": "checkout",
	}, nil, nil))
	namespaceLabel := source.DecodeNamespaceLabelsResult(source.NewQueryResult(map[string]any{
		"cluster_id": "cluster-a", "namespace": "payments", "label_team": "payments", "label_environment": "production",
	}, nil, nil))
	applyLabels(pods, nil, resToNamespaceLabels([]*source.NamespaceLabelsResult{namespaceLabel}), resToPodLabels([]*source.PodLabelsResult{podLabel}, uidKeys, true))
	for _, tc := range []struct {
		uid   string
		start time.Time
		end   time.Time
	}{
		{"uid-old", start, start.Add(30 * time.Minute)},
		{"uid-new", start.Add(30 * time.Minute), end},
	} {
		key := newPodKey("cluster-a", "payments", "checkout "+tc.uid)
		p, ok := pods[key]
		if !ok {
			t.Fatalf("missing recreated pod %s", tc.uid)
		}
		if !p.Start.Equal(tc.start) || !p.End.Equal(tc.end) {
			t.Fatalf("%s has interval %s to %s", tc.uid, p.Start, p.End)
		}
		allocation, ok := p.Allocations["api"]
		if !ok || allocation.CPUCoreHours != 0.25 || allocation.Properties.Node != "node-a" {
			t.Fatalf("%s has unexpected allocation: %+v", tc.uid, allocation)
		}
		if allocation.Properties.Labels["team"] != "checkout" || allocation.Properties.Labels["environment"] != "production" || allocation.Properties.NamespaceLabels["team"] != "payments" {
			t.Fatalf("%s has unexpected labels: %+v", tc.uid, allocation.Properties)
		}
	}
	other, ok := pods[newPodKey("cluster-b", "payments", "checkout uid-other")]
	if !ok || len(other.Allocations) != 0 {
		t.Fatalf("cluster-b received another cluster's allocation: %+v", other)
	}
}
