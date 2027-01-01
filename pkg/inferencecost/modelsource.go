package inferencecost

import (
	"maps"
	"strings"
	"time"

	coreenv "github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/opencost"
)

const (
	// ModelSourceLabel takes a pod's model identity from the ModelLabel pod
	// label. This is the default.
	ModelSourceLabel = "label"

	// ModelSourceK8sAIBOM takes a pod's model identity from the aibom_pod_info
	// series exported by k8s-aibom, falling back to the ModelLabel pod label
	// for pods that have no such series.
	ModelSourceK8sAIBOM = "k8s-aibom"
)

// parseModelSource normalizes an INFERENCE_MODEL_SOURCE value. An empty value
// is the default; an unrecognized one is logged and treated as the default.
func parseModelSource(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", ModelSourceLabel:
		return ModelSourceLabel
	case ModelSourceK8sAIBOM:
		return ModelSourceK8sAIBOM
	default:
		log.Warnf("InferenceCost: unknown INFERENCE_MODEL_SOURCE %q (expected %q or %q); using %q",
			raw, ModelSourceLabel, ModelSourceK8sAIBOM, ModelSourceLabel)
		return ModelSourceLabel
	}
}

// queryPodModels returns the model name of each pod that has exactly one model
// identity in aibom_pod_info, keyed by podModelKey (cluster, namespace and pod). It returns nil when the
// model source is the pod label, when the series cannot be queried and when no
// series exists; a nil or empty map leaves grouping by label unchanged.
//
// The model name is served_model when set, otherwise model: the same value
// vLLM puts on the model_name label of its metrics.
//
// A pod that reports more than one model name is left out of the map and so
// falls back to the label. A pod's cost is attributed to a single model, as a
// label can name only one, and nothing in the series says which of the names
// should carry it.
func (c *Collector) queryPodModels(start, end time.Time) map[string]string {
	if c.config.ModelSource != ModelSourceK8sAIBOM {
		return nil
	}

	results, err := c.metricsQuerier.QueryInferencePodModels(start, end).Await()
	if err != nil {
		log.Warnf("InferenceCost: failed to query aibom_pod_info (model identity falls back to pod label %q): %v",
			c.config.ModelLabel, err)
		return nil
	}

	podModels := make(map[string]string, len(results))
	ambiguous := make(map[string]struct{})
	for _, result := range results {
		if result == nil || result.Namespace == "" || result.Pod == "" {
			continue
		}
		modelName := result.ServedModel
		if modelName == "" {
			modelName = result.Model
		}
		if modelName == "" {
			continue
		}

		// A series without the cluster label belongs to the local cluster, the
		// same default the allocation layer applies to its own query results.
		cluster := result.Cluster
		if cluster == "" {
			cluster = coreenv.GetClusterID()
		}

		key := podModelKey(cluster, result.Namespace, result.Pod)
		if existing, ok := podModels[key]; ok && existing != modelName {
			ambiguous[key] = struct{}{}
			continue
		}
		podModels[key] = modelName
	}

	for key := range ambiguous {
		delete(podModels, key)
	}
	if len(ambiguous) > 0 {
		log.Warnf("InferenceCost: %d pods have more than one model in aibom_pod_info; their model identity falls back to pod label %q",
			len(ambiguous), c.config.ModelLabel)
	}

	return podModels
}

// applyPodModels records the model of every allocation whose pod is in
// podModels under the model label, so that the AggregateBy("label:<modelLabel>")
// that follows groups those allocations by that model. Allocations whose pod is
// not in podModels keep their labels and are grouped by the pod label as before.
//
// The label map is copied before it is written, so label data shared with the
// allocation layer is never modified.
func applyPodModels(as *opencost.AllocationSet, podModels map[string]string, modelLabel string) {
	if as == nil || len(podModels) == 0 {
		return
	}

	// AggregateBy looks the label up under its sanitized name.
	labelKey := opencost.NewLabelConfig().Sanitize(modelLabel)

	for _, alloc := range as.Allocations {
		if alloc == nil || alloc.Properties == nil || alloc.Properties.Pod == "" {
			continue
		}
		// With pod UID ingestion the allocation layer names a pod
		// "<pod name> <uid>"; the series knows it by name alone. The property
		// itself is left as it is.
		podName, _, _ := strings.Cut(alloc.Properties.Pod, " ")
		modelName, ok := podModels[podModelKey(alloc.Properties.Cluster, alloc.Properties.Namespace, podName)]
		if !ok {
			continue
		}

		labels := maps.Clone(alloc.Properties.Labels)
		if labels == nil {
			labels = opencost.AllocationLabels{}
		}
		labels[labelKey] = modelName
		alloc.Properties.Labels = labels
	}
}

func podModelKey(cluster, namespace, pod string) string {
	return cluster + "/" + namespace + "/" + pod
}
