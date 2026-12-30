package costmodel

import (
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/julienschmidt/httprouter"
	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/core/pkg/clusters"
	coreenv "github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/storage"
	"github.com/opencost/opencost/core/pkg/util"
	"github.com/opencost/opencost/pkg/cloud/provider"
	"github.com/opencost/opencost/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
)

func TestCostDataAnnotations(t *testing.T) {
	pod := map[string]string{"podKey": "pod-value", "shared": "from-pod"}
	namespace := map[string]string{"nsKey": "ns-value", "shared": "from-namespace"}
	merged := map[string]string{"podKey": "pod-value", "nsKey": "ns-value", "shared": "from-pod"}

	tests := []struct {
		name          string
		pod           map[string]string
		namespace     map[string]string
		emitPod       bool
		emitNamespace bool
		want          map[string]string
	}{
		{name: "both off", pod: pod, namespace: namespace, want: map[string]string{}},
		{name: "pod only", pod: pod, namespace: namespace, emitPod: true, want: pod},
		{name: "namespace only", pod: pod, namespace: namespace, emitNamespace: true, want: namespace},
		{name: "both on, pod wins on a shared key", pod: pod, namespace: namespace, emitPod: true, emitNamespace: true, want: merged},
		{name: "nil pod map", namespace: namespace, emitPod: true, emitNamespace: true, want: namespace},
		{name: "nil namespace map", pod: pod, emitPod: true, emitNamespace: true, want: pod},
		{name: "both maps nil", emitPod: true, emitNamespace: true, want: map[string]string{}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			podBefore, namespaceBefore := maps.Clone(tc.pod), maps.Clone(tc.namespace)

			got := costDataAnnotations(tc.pod, tc.namespace, tc.emitPod, tc.emitNamespace)

			assert.Equal(t, tc.want, got)
			// A caller writing to the result must not reach the cluster cache.
			got["added"] = "value"
			assert.Equal(t, podBefore, tc.pod)
			assert.Equal(t, namespaceBefore, tc.namespace)
		})
	}
}

type fixedNameClusterMap struct{ clusters.ClusterMap }

func (fixedNameClusterMap) NameFor(string) string { return "test-cluster" }

// ComputeCostData builds entries in three places: running containers, containers
// that only have usage metrics left, and unmounted volume claims. All of them
// must follow the annotation settings.
func TestCostDataModelAnnotationsFollowSettings(t *testing.T) {
	t.Setenv(coreenv.ConfigPathEnvVar, t.TempDir())

	customProvider := &provider.CustomProvider{
		Config: provider.NewProviderConfig(config.NewConfigFileManager(storage.NewFileStorage("/")), "default.json"),
	}
	require.NoError(t, customProvider.DownloadPricingData())

	podAnnotations := map[string]string{"podKey": "pod-value", "shared": "from-pod"}
	namespaceAnnotations := map[string]string{"nsKey": "ns-value", "shared": "from-namespace"}
	cache := &clustercache.MockClusterCache{
		Nodes:      []*clustercache.Node{{Name: "node-1"}},
		Namespaces: []*clustercache.Namespace{{Name: "team", Annotations: maps.Clone(namespaceAnnotations)}},
		Pods: []*clustercache.Pod{{
			Name:        "running",
			Namespace:   "team",
			Annotations: maps.Clone(podAnnotations),
			Status:      clustercache.PodStatus{Phase: v1.PodRunning},
			Spec: clustercache.PodSpec{
				NodeName:   "node-1",
				Containers: []clustercache.Container{{Name: "app"}},
			},
		}},
		PersistentVolumeClaims: []*clustercache.PersistentVolumeClaim{{Name: "unused", Namespace: "team"}},
	}

	dataSource := source.NewMockOpenCostDataSource()
	dataSource.Querier.SetOverride(source.QueryRAMUsageAvg, []*source.RAMUsageAvgResult{{
		Namespace: "team",
		Pod:       "deleted",
		Container: "app",
		Node:      "node-1",
		Data:      []*util.Vector{{Value: 1}},
	}})

	a := &Accesses{Model: &CostModel{
		Cache:      cache,
		ClusterMap: fixedNameClusterMap{},
		DataSource: dataSource,
		Provider:   customProvider,
	}}

	merged := map[string]string{"podKey": "pod-value", "nsKey": "ns-value", "shared": "from-pod"}

	// The cases share one Accesses and start with everything on, so a later case
	// fails if annotations are kept between requests.
	tests := []struct {
		name          string
		emitPod       string
		emitNamespace string
		wantRunning   map[string]string
		// wantOthers applies to the entries that have no pod object.
		wantOthers map[string]string
	}{
		{name: "both on", emitPod: "true", emitNamespace: "true", wantRunning: merged, wantOthers: namespaceAnnotations},
		{name: "unset", emitPod: "", emitNamespace: ""},
		{name: "pod only", emitPod: "true", emitNamespace: "false", wantRunning: podAnnotations},
		{name: "namespace only", emitPod: "false", emitNamespace: "true", wantRunning: namespaceAnnotations, wantOthers: namespaceAnnotations},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(coreenv.EmitPodAnnotationsMetricEnvVar, tc.emitPod)
			t.Setenv(coreenv.EmitNamespaceAnnotationsMetricEnvVar, tc.emitNamespace)

			rec := httptest.NewRecorder()
			a.CostDataModel(rec, httptest.NewRequest(http.MethodGet, "/costDataModel?timeWindow=1h", nil), httprouter.Params{})
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

			var response struct {
				Data map[string]*CostData `json:"data"`
			}
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &response))

			got := map[string]map[string]string{}
			for _, costData := range response.Data {
				got[costData.PodName] = costData.Annotations
			}
			assert.Equal(t, map[string]map[string]string{
				"running":             tc.wantRunning,
				"deleted":             tc.wantOthers,
				unmountedPVsContainer: tc.wantOthers,
			}, got)
		})
	}

	assert.Equal(t, podAnnotations, cache.Pods[0].Annotations, "cached pod was modified")
	assert.Equal(t, namespaceAnnotations, cache.Namespaces[0].Annotations, "cached namespace was modified")
}
