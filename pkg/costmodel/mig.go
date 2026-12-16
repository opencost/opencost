package costmodel

import (
	"github.com/opencost/opencost/core/pkg/clustercache"
)

// getNodeLabels maps node names to their labels.
func getNodeLabels(nodes []*clustercache.Node) map[string]map[string]string {
	labels := make(map[string]map[string]string, len(nodes))
	for _, node := range nodes {
		labels[node.Name] = node.Labels
	}
	return labels
}
