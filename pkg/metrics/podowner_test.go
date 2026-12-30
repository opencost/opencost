package metrics

import (
	"fmt"
	"slices"
	"testing"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// ownerSeries gathers collector for one pod with the given owner references and returns its
// kube_pod_owner series as "name/kind/is_controller".
func ownerSeries(t *testing.T, newCollector func(clustercache.ClusterCache) prometheus.Collector, refs []metav1.OwnerReference) []string {
	t.Helper()
	cache := &clustercache.MockClusterCache{Pods: []*clustercache.Pod{{
		Name:            "pod",
		Namespace:       "namespace",
		UID:             types.UID("pod-uid"),
		OwnerReferences: refs,
	}}}

	registry := prometheus.NewRegistry()
	require.NoError(t, registry.Register(newCollector(cache)))

	families, err := registry.Gather()
	require.NoError(t, err)

	var series []string
	for _, family := range families {
		if family.GetName() != "kube_pod_owner" {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			series = append(series, fmt.Sprintf("%s/%s/%s", labels["owner_name"], labels["owner_kind"], labels["owner_is_controller"]))
		}
	}
	slices.Sort(series)
	return series
}

func testDuplicateOwnerReferences(t *testing.T, newCollector func(clustercache.ClusterCache) prometheus.Collector) {
	t.Helper()
	yes, no := true, false
	ref := func(apiVersion, kind, name, uid string, controller *bool) metav1.OwnerReference {
		return metav1.OwnerReference{APIVersion: apiVersion, Kind: kind, Name: name, UID: types.UID(uid), Controller: controller}
	}
	blocking := func(owner metav1.OwnerReference, block *bool) metav1.OwnerReference {
		owner.BlockOwnerDeletion = block
		return owner
	}

	tests := []struct {
		name string
		refs []metav1.OwnerReference
		want []string
	}{
		{name: "no owner"},
		{
			name: "one owner",
			refs: []metav1.OwnerReference{ref("apps/v1", "ReplicaSet", "web", "a", &yes)},
			want: []string{"web/ReplicaSet/true"},
		},
		{
			name: "two owners with different names",
			refs: []metav1.OwnerReference{ref("v1", "ConfigMap", "one", "a", nil), ref("v1", "ConfigMap", "two", "b", nil)},
			want: []string{"one/ConfigMap/false", "two/ConfigMap/false"},
		},
		{
			name: "two owners with different kinds",
			refs: []metav1.OwnerReference{ref("v1", "ConfigMap", "web", "a", nil), ref("v1", "Secret", "web", "b", nil)},
			want: []string{"web/ConfigMap/false", "web/Secret/false"},
		},
		{
			name: "controller and non-controller of the same name",
			refs: []metav1.OwnerReference{ref("apps/v1", "ReplicaSet", "web", "a", &yes), ref("apps/v1", "ReplicaSet", "web", "b", nil)},
			want: []string{"web/ReplicaSet/false", "web/ReplicaSet/true"},
		},
		{
			name: "references differ only in UID",
			refs: []metav1.OwnerReference{ref("v1", "ConfigMap", "web", "a", nil), ref("v1", "ConfigMap", "web", "b", nil)},
			want: []string{"web/ConfigMap/false"},
		},
		{
			// Kubernetes drops only exact duplicates, so it keeps both of these.
			name: "same owner listed twice, differing only in blockOwnerDeletion",
			refs: []metav1.OwnerReference{
				blocking(ref("v1", "ConfigMap", "web", "a", nil), &yes),
				blocking(ref("v1", "ConfigMap", "web", "a", nil), &no),
			},
			want: []string{"web/ConfigMap/false"},
		},
		{
			name: "references differ only in apiVersion",
			refs: []metav1.OwnerReference{ref("v1", "ConfigMap", "web", "a", nil), ref("example.com/v1", "ConfigMap", "web", "a", nil)},
			want: []string{"web/ConfigMap/false"},
		},
		{
			// The label says whether the field is set, so true and false give the same series.
			name: "controller set to true and to false",
			refs: []metav1.OwnerReference{ref("v1", "ConfigMap", "web", "a", &yes), ref("v1", "ConfigMap", "web", "b", &no)},
			want: []string{"web/ConfigMap/true"},
		},
		{
			name: "a repeated reference between distinct ones",
			refs: []metav1.OwnerReference{
				ref("v1", "ConfigMap", "one", "a", nil),
				ref("v1", "ConfigMap", "two", "b", nil),
				ref("v1", "ConfigMap", "one", "c", nil),
				ref("v1", "ConfigMap", "one", "d", nil),
			},
			want: []string{"one/ConfigMap/false", "two/ConfigMap/false"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, ownerSeries(t, newCollector, tt.refs))
		})
	}
}

func TestKubePodCollector_DuplicateOwnerReferences(t *testing.T) {
	testDuplicateOwnerReferences(t, func(cache clustercache.ClusterCache) prometheus.Collector {
		return KubePodCollector{KubeClusterCache: cache}
	})
}

func TestKubePodLabelsCollector_DuplicateOwnerReferences(t *testing.T) {
	testDuplicateOwnerReferences(t, func(cache clustercache.ClusterCache) prometheus.Collector {
		return KubePodLabelsCollector{KubeClusterCache: cache}
	})
}
