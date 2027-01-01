package nodestats

import (
	"slices"
	"testing"

	"github.com/opencost/opencost/core/pkg/clustercache"
	v1 "k8s.io/api/core/v1"
)

type staticNodeCache struct {
	clustercache.ClusterCache
	nodes []*clustercache.Node
}

func (c staticNodeCache) GetAllNodes() []*clustercache.Node { return c.nodes }

func TestGetReadyNodes(t *testing.T) {
	node := func(name string, conditions ...v1.NodeCondition) *clustercache.Node {
		return &clustercache.Node{Name: name, Status: v1.NodeStatus{Conditions: conditions}}
	}
	ready := node("ready",
		v1.NodeCondition{Type: v1.NodeMemoryPressure, Status: v1.ConditionFalse},
		v1.NodeCondition{Type: v1.NodeReady, Status: v1.ConditionTrue},
	)
	notReady := node("not-ready", v1.NodeCondition{Type: v1.NodeReady, Status: v1.ConditionFalse})
	unknown := node("unknown", v1.NodeCondition{Type: v1.NodeReady, Status: v1.ConditionUnknown})
	noReadyCondition := node("no-ready-condition", v1.NodeCondition{Type: v1.NodeMemoryPressure, Status: v1.ConditionTrue})

	tests := []struct {
		name  string
		nodes []*clustercache.Node
		want  []*clustercache.Node
	}{
		{"ready", []*clustercache.Node{ready}, []*clustercache.Node{ready}},
		{"not ready", []*clustercache.Node{notReady}, nil},
		{"unknown", []*clustercache.Node{unknown}, nil},
		{"no ready condition", []*clustercache.Node{noReadyCondition}, nil},
		{"mixed", []*clustercache.Node{notReady, ready, unknown, noReadyCondition}, []*clustercache.Node{ready}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := getReadyNodes(staticNodeCache{nodes: tt.nodes})
			if !slices.Equal(got, tt.want) {
				t.Errorf("got %v, want %v", nodeNames(got), nodeNames(tt.want))
			}
		})
	}
}

func nodeNames(nodes []*clustercache.Node) []string {
	names := make([]string, len(nodes))
	for i, n := range nodes {
		names[i] = n.Name
	}
	return names
}
