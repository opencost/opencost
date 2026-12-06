package scrape

import (
	"testing"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

func Test_isDCGM(t *testing.T) {
	tests := map[string]struct {
		labels map[string]string
		want   bool
	}{
		"nil": {
			labels: nil,
			want:   false,
		},
		"empty": {
			labels: map[string]string{},
			want:   false,
		},
		"app": {
			labels: map[string]string{
				"app": "dcgm-exporter",
			},
			want: true,
		},
		"app.kubernetes.io/name": {
			labels: map[string]string{
				"app.kubernetes.io/name": "dcgm-exporter",
			},
			want: true,
		},
		"app.kubernetes.io/component": {
			labels: map[string]string{
				"app.kubernetes.io/name": "dcgm-exporter",
			},
			want: true,
		},
		"invalid key": {
			labels: map[string]string{
				"invalid-key": "dcgm-exporter",
			},
			want: false,
		},
		"invalid value": {
			labels: map[string]string{
				"app.kubernetes.io/name": "dcgmExporter",
			},
			want: false,
		},
		"case insensitive": {
			labels: map[string]string{
				"app.kubernetes.io/name": "jhlkjhlkDcGm-eXpoRterlkjhlkuh",
			},
			want: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if got := isDCGM(tt.labels); got != tt.want {
				t.Errorf("isDCGM() = %v, want %v", got, tt.want)
			}
		})
	}
}

func Test_podUIDEnricher(t *testing.T) {
	cache := &clustercache.MockClusterCache{
		Pods: []*clustercache.Pod{
			{UID: "pod-uid-1", Name: "pod1", Namespace: "namespace1"},
			{UID: "pod-uid-2", Name: "pod2", Namespace: "namespace2"},
		},
	}

	tests := map[string]struct {
		labels map[string]string
		want   map[string]string
	}{
		"resolves pod_uid from namespace and pod": {
			labels: map[string]string{
				source.NamespaceLabel: "namespace1",
				source.PodLabel:       "pod1",
			},
			want: map[string]string{
				source.NamespaceLabel: "namespace1",
				source.PodLabel:       "pod1",
				source.PodUIDLabel:    "pod-uid-1",
			},
		},
		"unknown pod is left unset": {
			labels: map[string]string{
				source.NamespaceLabel: "namespace1",
				source.PodLabel:       "unknown-pod",
			},
			want: map[string]string{
				source.NamespaceLabel: "namespace1",
				source.PodLabel:       "unknown-pod",
			},
		},
		"pod name from wrong namespace is left unset": {
			labels: map[string]string{
				source.NamespaceLabel: "namespace2",
				source.PodLabel:       "pod1",
			},
			want: map[string]string{
				source.NamespaceLabel: "namespace2",
				source.PodLabel:       "pod1",
			},
		},
		"missing namespace label is left unset": {
			labels: map[string]string{
				source.PodLabel: "pod1",
			},
			want: map[string]string{
				source.PodLabel: "pod1",
			},
		},
		"missing pod label is left unset": {
			labels: map[string]string{
				source.NamespaceLabel: "namespace1",
			},
			want: map[string]string{
				source.NamespaceLabel: "namespace1",
			},
		},
		"nil labels is left untouched": {
			labels: nil,
			want:   nil,
		},
		"existing non-empty pod_uid is left untouched": {
			labels: map[string]string{
				source.NamespaceLabel: "namespace1",
				source.PodLabel:       "pod1",
				source.PodUIDLabel:    "already-set",
			},
			want: map[string]string{
				source.NamespaceLabel: "namespace1",
				source.PodLabel:       "pod1",
				source.PodUIDLabel:    "already-set",
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			enrich := podUIDEnricher(cache)
			updates := []metric.Update{{Labels: cloneLabels(tt.labels)}}

			enrich(updates)

			assertLabels(t, updates[0].Labels, tt.want)
		})
	}

	// A single call must correctly enrich every update in the batch, not just
	// the first, since updates are processed together rather than one at a time.
	t.Run("enriches every update in a multi-update batch", func(t *testing.T) {
		enrich := podUIDEnricher(cache)
		updates := []metric.Update{
			{Labels: map[string]string{source.NamespaceLabel: "namespace1", source.PodLabel: "pod1"}},
			{Labels: map[string]string{source.NamespaceLabel: "namespace2", source.PodLabel: "pod2"}},
			{Labels: map[string]string{source.NamespaceLabel: "namespace1", source.PodLabel: "unknown-pod"}},
		}

		enrich(updates)

		assertLabels(t, updates[0].Labels, map[string]string{
			source.NamespaceLabel: "namespace1",
			source.PodLabel:       "pod1",
			source.PodUIDLabel:    "pod-uid-1",
		})
		assertLabels(t, updates[1].Labels, map[string]string{
			source.NamespaceLabel: "namespace2",
			source.PodLabel:       "pod2",
			source.PodUIDLabel:    "pod-uid-2",
		})
		assertLabels(t, updates[2].Labels, map[string]string{
			source.NamespaceLabel: "namespace1",
			source.PodLabel:       "unknown-pod",
		})
	})

	t.Run("empty batch does not panic", func(t *testing.T) {
		enrich := podUIDEnricher(cache)
		enrich(nil)
		enrich([]metric.Update{})
	})
}

func cloneLabels(labels map[string]string) map[string]string {
	if labels == nil {
		return nil
	}
	clone := make(map[string]string, len(labels))
	for k, v := range labels {
		clone[k] = v
	}
	return clone
}

func assertLabels(t *testing.T, got, want map[string]string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got labels %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("label %q = %q, want %q", k, got[k], v)
		}
	}
}

func Test_newDCGMTargetScraper_CreatesValidScraper(t *testing.T) {
	cache := &clustercache.MockClusterCache{}
	provider := newDCGMTargetProvider(cache)
	scraper := newDCGMTargetScraper(provider, podUIDEnricher(cache))

	if scraper == nil {
		t.Fatal("newDCGMTargetScraper returned nil")
	}

	// Verify scraper is of correct type
	if scraper == (*TargetScraper)(nil) {
		t.Error("newDCGMTargetScraper should return a non-nil *TargetScraper")
	}
}

func Test_newDCGMTargetProvider(t *testing.T) {
	cache := &clustercache.MockClusterCache{}
	provider := newDCGMTargetProvider(cache)

	if provider == nil {
		t.Fatal("newDCGMTargetProvider returned nil")
	}

	if provider.clusterCache == nil {
		t.Error("DCGMTargetProvider.clusterCache should not be nil")
	}

	if provider.port != 9400 {
		t.Errorf("DCGMTargetProvider.port = %d, want 9400", provider.port)
	}
}

func Test_DCGMTargetProvider_GetTargets(t *testing.T) {
	tests := map[string]struct {
		pods    []*clustercache.Pod
		wantLen int
	}{
		"no pods": {
			pods:    []*clustercache.Pod{},
			wantLen: 0,
		},
		"single running DCGM pod": {
			pods: []*clustercache.Pod{
				{
					Name:      "dcgm-exporter-abc",
					Namespace: "default",
					Status: clustercache.PodStatus{
						Phase: "Running",
						PodIP: "10.0.0.1",
					},
					Labels: map[string]string{"app": "dcgm-exporter"},
				},
			},
			wantLen: 1,
		},
		"multiple running DCGM pods": {
			pods: []*clustercache.Pod{
				{
					Name:      "dcgm-exporter-1",
					Namespace: "default",
					Status: clustercache.PodStatus{
						Phase: "Running",
						PodIP: "10.0.0.1",
					},
					Labels: map[string]string{"app": "dcgm-exporter"},
				},
				{
					Name:      "dcgm-exporter-2",
					Namespace: "default",
					Status: clustercache.PodStatus{
						Phase: "Running",
						PodIP: "10.0.0.2",
					},
					Labels: map[string]string{"app.kubernetes.io/name": "dcgm-exporter"},
				},
			},
			wantLen: 2,
		},
		"pending DCGM pod is ignored": {
			pods: []*clustercache.Pod{
				{
					Name:      "dcgm-exporter-pending",
					Namespace: "default",
					Status: clustercache.PodStatus{
						Phase: "Pending",
						PodIP: "10.0.0.1",
					},
					Labels: map[string]string{"app": "dcgm-exporter"},
				},
			},
			wantLen: 0,
		},
		"non-DCGM running pod is ignored": {
			pods: []*clustercache.Pod{
				{
					Name:      "other-exporter",
					Namespace: "default",
					Status: clustercache.PodStatus{
						Phase: "Running",
						PodIP: "10.0.0.1",
					},
					Labels: map[string]string{"app": "prometheus-exporter"},
				},
			},
			wantLen: 0,
		},
		"mixed pods returns only running DCGM": {
			pods: []*clustercache.Pod{
				{
					Name:      "dcgm-exporter-running",
					Namespace: "default",
					Status: clustercache.PodStatus{
						Phase: "Running",
						PodIP: "10.0.0.1",
					},
					Labels: map[string]string{"app": "dcgm-exporter"},
				},
				{
					Name:      "dcgm-exporter-pending",
					Namespace: "default",
					Status: clustercache.PodStatus{
						Phase: "Pending",
						PodIP: "10.0.0.2",
					},
					Labels: map[string]string{"app": "dcgm-exporter"},
				},
				{
					Name:      "other-exporter",
					Namespace: "default",
					Status: clustercache.PodStatus{
						Phase: "Running",
						PodIP: "10.0.0.3",
					},
					Labels: map[string]string{"app": "other"},
				},
			},
			wantLen: 1,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			cache := &clustercache.MockClusterCache{
				Pods: tt.pods,
			}
			provider := newDCGMTargetProvider(cache)
			targets := provider.GetTargets()

			if len(targets) != tt.wantLen {
				t.Errorf("GetTargets() returned %d targets, want %d", len(targets), tt.wantLen)
			}
		})
	}
}
