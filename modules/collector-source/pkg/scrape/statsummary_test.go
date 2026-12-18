package scrape

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
	"github.com/opencost/opencost/modules/collector-source/pkg/util"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	stats "k8s.io/kubelet/pkg/apis/stats/v1alpha1"
)

type mockStatSummaryClient struct {
	results []*stats.Summary
	err     error
}

func (m *mockStatSummaryClient) GetNodeData() ([]*stats.Summary, error) {
	return m.results, m.err
}

func TestStatScraper_Scrape(t *testing.T) {
	start1, _ := time.Parse(time.RFC3339, Start1Str)

	testCache := &clustercache.MockClusterCache{
		Nodes: []*clustercache.Node{
			{Name: "node1", UID: types.UID("node-uid-1")},
		},
		PersistentVolumeClaims: []*clustercache.PersistentVolumeClaim{
			{Name: "pvc1", Namespace: "namespace1", UID: types.UID("pvc-uid-1")},
		},
	}

	tests := map[string]struct {
		summaries    []*stats.Summary
		err          error
		clusterCache *clustercache.MockClusterCache
		expected     []metric.Update
	}{
		"nil values": {
			summaries: []*stats.Summary{
				{
					Node: stats.NodeStats{
						NodeName: "node1",
						CPU: &stats.CPUStats{
							Time:                 metav1.Time{Time: start1},
							UsageCoreNanoSeconds: nil,
						},
						Fs: &stats.FsStats{
							Time:          metav1.Time{Time: start1},
							CapacityBytes: nil,
						},
					},
					Pods: []stats.PodStats{
						{
							PodRef: stats.PodReference{
								Name:      "pod1",
								Namespace: "namespace1",
								UID:       "uid1",
							},
							Network: &stats.NetworkStats{
								Time: metav1.Time{Time: start1},
								InterfaceStats: stats.InterfaceStats{
									RxBytes: nil,
									TxBytes: nil,
								},
							},
							VolumeStats: []stats.VolumeStats{
								{
									Name: "vol1",
									PVCRef: &stats.PVCReference{
										Namespace: "namespace1",
										Name:      "pvc1",
									},
									FsStats: stats.FsStats{
										Time:      metav1.Time{Time: start1},
										UsedBytes: nil,
									},
								},
							},
							Containers: []stats.ContainerStats{
								{
									Name: "container1",
									CPU: &stats.CPUStats{
										Time:                 metav1.Time{Time: start1},
										UsageCoreNanoSeconds: nil,
									},
									Memory: &stats.MemoryStats{
										Time:            metav1.Time{Time: start1},
										WorkingSetBytes: nil,
									},
									Rootfs: &stats.FsStats{
										Time:      metav1.Time{Time: start1},
										UsedBytes: nil,
									},
								},
							},
						},
					},
				},
			},
			expected: []metric.Update{},
		},
		"nil structs": {
			summaries: []*stats.Summary{
				{
					Node: stats.NodeStats{
						NodeName: "node1",
						CPU:      nil,
						Fs:       nil,
					},
					Pods: []stats.PodStats{
						{
							PodRef: stats.PodReference{
								Name:      "pod1",
								Namespace: "namespace1",
								UID:       "uid1",
							},
							Network:     nil,
							VolumeStats: nil,
							Containers: []stats.ContainerStats{
								{
									Name:   "container1",
									CPU:    nil,
									Memory: nil,
									Rootfs: nil,
								},
							},
						},
					},
				},
			},
			expected: []metric.Update{},
		},
		"single node": {
			clusterCache: testCache,
			summaries: []*stats.Summary{
				{
					Node: stats.NodeStats{
						NodeName: "node1",
						CPU: &stats.CPUStats{
							Time:                 metav1.Time{Time: start1},
							UsageCoreNanoSeconds: util.Ptr(uint64(2000000000)),
						},
						Fs: &stats.FsStats{
							Time:          metav1.Time{Time: start1},
							CapacityBytes: util.Ptr(uint64(2 * util.GB)),
						},
					},
					Pods: []stats.PodStats{
						{
							PodRef: stats.PodReference{
								Name:      "pod1",
								Namespace: "namespace1",
								UID:       "uid1",
							},
							Network: &stats.NetworkStats{
								Time: metav1.Time{Time: start1},
								InterfaceStats: stats.InterfaceStats{
									RxBytes: util.Ptr(uint64(1 * util.MB)),
									TxBytes: util.Ptr(uint64(2 * util.MB)),
								},
							},
							VolumeStats: []stats.VolumeStats{
								{
									Name: "ignoreVol1",
									FsStats: stats.FsStats{
										Time:      metav1.Time{Time: start1},
										UsedBytes: util.Ptr(uint64(1 * util.GB)),
									},
								},
								{
									Name: "vol1",
									PVCRef: &stats.PVCReference{
										Namespace: "namespace1",
										Name:      "pvc1",
									},
									FsStats: stats.FsStats{
										Time:      metav1.Time{Time: start1},
										UsedBytes: util.Ptr(uint64(1 * util.GB)),
									},
								},
							},
							Containers: []stats.ContainerStats{
								{
									Name: "container1",
									CPU: &stats.CPUStats{
										Time:                 metav1.Time{Time: start1},
										UsageCoreNanoSeconds: util.Ptr(uint64(1000000000)),
									},
									Memory: &stats.MemoryStats{
										Time:            metav1.Time{Time: start1},
										WorkingSetBytes: util.Ptr(uint64(5 * util.MB)),
									},
									Rootfs: &stats.FsStats{
										Time:      metav1.Time{Time: start1},
										UsedBytes: util.Ptr(uint64(1 * util.GB)),
									},
								},
							},
						},
					},
				},
			},
			expected: []metric.Update{
				{
					Name: metric.NodeCPUSecondsTotal,
					Labels: map[string]string{
						source.KubernetesNodeLabel: "node1",
						source.UIDLabel:            "node-uid-1",
						source.ModeLabel:           "",
					},
					Value:     2,
					Timestamp: start1,
				},
				{
					Name: metric.NodeFSCapacityBytes,
					Labels: map[string]string{
						source.InstanceLabel: "node1",
						source.UIDLabel:      "node-uid-1",
						source.DeviceLabel:   "local",
					},
					Value:     float64(2 * util.GB),
					Timestamp: start1,
				},
				{
					Name: metric.ContainerNetworkReceiveBytesTotal,
					Labels: map[string]string{
						source.UIDLabel:       "uid1",
						source.NodeUIDLabel:   "node-uid-1",
						source.PodLabel:       "pod1",
						source.NamespaceLabel: "namespace1",
					},
					Value:     float64(1 * util.MB),
					Timestamp: start1,
				},
				{
					Name: metric.ContainerNetworkTransmitBytesTotal,
					Labels: map[string]string{
						source.UIDLabel:       "uid1",
						source.NodeUIDLabel:   "node-uid-1",
						source.PodLabel:       "pod1",
						source.NamespaceLabel: "namespace1",
					},
					Value:     float64(2 * util.MB),
					Timestamp: start1,
				},
				{
					Name: metric.KubeletVolumeStatsUsedBytes,
					Labels: map[string]string{
						source.PVCLabel:       "pvc1",
						source.NamespaceLabel: "namespace1",
						source.UIDLabel:       "uid1",
						source.NodeUIDLabel:   "node-uid-1",
						source.PVCUIDLabel:    "pvc-uid-1",
					},
					Value:     float64(1 * util.GB),
					Timestamp: start1,
				},
				{
					Name: metric.ContainerCPUUsageSecondsTotal,
					Labels: map[string]string{
						source.ContainerLabel: "container1",
						source.PodLabel:       "pod1",
						source.NamespaceLabel: "namespace1",
						source.NodeLabel:      "node1",
						source.InstanceLabel:  "node1",
						source.UIDLabel:       "uid1",
						source.NodeUIDLabel:   "node-uid-1",
					},
					Value:     1,
					Timestamp: start1,
				},
				{
					Name: metric.ContainerMemoryWorkingSetBytes,
					Labels: map[string]string{
						source.ContainerLabel: "container1",
						source.PodLabel:       "pod1",
						source.NamespaceLabel: "namespace1",
						source.NodeLabel:      "node1",
						source.InstanceLabel:  "node1",
						source.UIDLabel:       "uid1",
						source.NodeUIDLabel:   "node-uid-1",
					},
					Value:     float64(5 * util.MB),
					Timestamp: start1,
				},
				{
					Name: metric.ContainerFSUsageBytes,
					Labels: map[string]string{
						source.InstanceLabel:  "node1",
						source.DeviceLabel:    "local",
						source.UIDLabel:       "uid1",
						source.NodeUIDLabel:   "node-uid-1",
						source.ContainerLabel: "container1",
					},
					Value: float64(1 * util.GB),
				},
				{
					Name: metric.NodeRAMUserWorkingSetBytes,
					Labels: map[string]string{
						source.InstanceLabel: "node1",
						source.UIDLabel:      "node-uid-1",
					},
					Value: float64(5 * util.MB),
				},
			},
		},
		"single node with error": {
			clusterCache: testCache,
			summaries: []*stats.Summary{
				{
					Node: stats.NodeStats{
						NodeName: "node1",
						CPU: &stats.CPUStats{
							Time:                 metav1.Time{Time: start1},
							UsageCoreNanoSeconds: util.Ptr(uint64(2000000000)),
						},
						Fs: &stats.FsStats{
							Time:          metav1.Time{Time: start1},
							CapacityBytes: util.Ptr(uint64(2 * util.GB)),
						},
					},
					Pods: []stats.PodStats{
						{
							PodRef: stats.PodReference{
								Name:      "pod1",
								Namespace: "namespace1",
								UID:       "uid1",
							},
							Network: &stats.NetworkStats{
								Time: metav1.Time{Time: start1},
								InterfaceStats: stats.InterfaceStats{
									RxBytes: util.Ptr(uint64(1 * util.MB)),
									TxBytes: util.Ptr(uint64(2 * util.MB)),
								},
							},
							VolumeStats: []stats.VolumeStats{
								{
									Name: "ignoreVol1",
									FsStats: stats.FsStats{
										Time:      metav1.Time{Time: start1},
										UsedBytes: util.Ptr(uint64(1 * util.GB)),
									},
								},
								{
									Name: "vol1",
									PVCRef: &stats.PVCReference{
										Namespace: "namespace1",
										Name:      "pvc1",
									},
									FsStats: stats.FsStats{
										Time:      metav1.Time{Time: start1},
										UsedBytes: util.Ptr(uint64(1 * util.GB)),
									},
								},
							},
							Containers: []stats.ContainerStats{
								{
									Name: "container1",
									CPU: &stats.CPUStats{
										Time:                 metav1.Time{Time: start1},
										UsageCoreNanoSeconds: util.Ptr(uint64(1000000000)),
									},
									Memory: &stats.MemoryStats{
										Time:            metav1.Time{Time: start1},
										WorkingSetBytes: util.Ptr(uint64(5 * util.MB)),
									},
									Rootfs: &stats.FsStats{
										Time:      metav1.Time{Time: start1},
										UsedBytes: util.Ptr(uint64(1 * util.GB)),
									},
								},
							},
						},
					},
				},
			},
			err: fmt.Errorf("failed to retrieve node-XYZ"),
			expected: []metric.Update{
				{
					Name: metric.NodeCPUSecondsTotal,
					Labels: map[string]string{
						source.KubernetesNodeLabel: "node1",
						source.UIDLabel:            "node-uid-1",
						source.ModeLabel:           "",
					},
					Value:     2,
					Timestamp: start1,
				},
				{
					Name: metric.NodeFSCapacityBytes,
					Labels: map[string]string{
						source.InstanceLabel: "node1",
						source.UIDLabel:      "node-uid-1",
						source.DeviceLabel:   "local",
					},
					Value:     float64(2 * util.GB),
					Timestamp: start1,
				},
				{
					Name: metric.ContainerNetworkReceiveBytesTotal,
					Labels: map[string]string{
						source.UIDLabel:       "uid1",
						source.NodeUIDLabel:   "node-uid-1",
						source.PodLabel:       "pod1",
						source.NamespaceLabel: "namespace1",
					},
					Value:     float64(1 * util.MB),
					Timestamp: start1,
				},
				{
					Name: metric.ContainerNetworkTransmitBytesTotal,
					Labels: map[string]string{
						source.UIDLabel:       "uid1",
						source.NodeUIDLabel:   "node-uid-1",
						source.PodLabel:       "pod1",
						source.NamespaceLabel: "namespace1",
					},
					Value:     float64(2 * util.MB),
					Timestamp: start1,
				},
				{
					Name: metric.KubeletVolumeStatsUsedBytes,
					Labels: map[string]string{
						source.PVCLabel:       "pvc1",
						source.NamespaceLabel: "namespace1",
						source.UIDLabel:       "uid1",
						source.NodeUIDLabel:   "node-uid-1",
						source.PVCUIDLabel:    "pvc-uid-1",
					},
					Value:     float64(1 * util.GB),
					Timestamp: start1,
				},
				{
					Name: metric.ContainerCPUUsageSecondsTotal,
					Labels: map[string]string{
						source.ContainerLabel: "container1",
						source.PodLabel:       "pod1",
						source.NamespaceLabel: "namespace1",
						source.NodeLabel:      "node1",
						source.InstanceLabel:  "node1",
						source.UIDLabel:       "uid1",
						source.NodeUIDLabel:   "node-uid-1",
					},
					Value:     1,
					Timestamp: start1,
				},
				{
					Name: metric.ContainerMemoryWorkingSetBytes,
					Labels: map[string]string{
						source.ContainerLabel: "container1",
						source.PodLabel:       "pod1",
						source.NamespaceLabel: "namespace1",
						source.NodeLabel:      "node1",
						source.InstanceLabel:  "node1",
						source.UIDLabel:       "uid1",
						source.NodeUIDLabel:   "node-uid-1",
					},
					Value:     float64(5 * util.MB),
					Timestamp: start1,
				},
				{
					Name: metric.ContainerFSUsageBytes,
					Labels: map[string]string{
						source.InstanceLabel:  "node1",
						source.DeviceLabel:    "local",
						source.UIDLabel:       "uid1",
						source.NodeUIDLabel:   "node-uid-1",
						source.ContainerLabel: "container1",
					},
					Value: float64(1 * util.GB),
				},
				{
					Name: metric.NodeRAMUserWorkingSetBytes,
					Labels: map[string]string{
						source.InstanceLabel: "node1",
						source.UIDLabel:      "node-uid-1",
					},
					Value: float64(5 * util.MB),
				},
			},
		},
		"repeat pvc": {
			clusterCache: testCache,
			summaries: []*stats.Summary{
				{
					Node: stats.NodeStats{
						NodeName: "node1",
					},
					Pods: []stats.PodStats{
						{
							PodRef: stats.PodReference{
								Name:      "pod1",
								Namespace: "namespace1",
								UID:       "uid1",
							},
							VolumeStats: []stats.VolumeStats{
								{
									Name: "vol1",
									PVCRef: &stats.PVCReference{
										Namespace: "namespace1",
										Name:      "pvc1",
									},
									FsStats: stats.FsStats{
										Time:      metav1.Time{Time: start1},
										UsedBytes: util.Ptr(uint64(1 * util.GB)),
									},
								},
							},
						},
						{
							PodRef: stats.PodReference{
								Name:      "pod2",
								Namespace: "namespace1",
								UID:       "uid1",
							},
							VolumeStats: []stats.VolumeStats{
								{
									Name: "vol1",
									PVCRef: &stats.PVCReference{
										Namespace: "namespace1",
										Name:      "pvc1",
									},
									FsStats: stats.FsStats{
										Time:      metav1.Time{Time: start1},
										UsedBytes: util.Ptr(uint64(1 * util.GB)),
									},
								},
							},
						},
					},
				},
			},
			expected: []metric.Update{
				{
					Name: metric.KubeletVolumeStatsUsedBytes,
					Labels: map[string]string{
						source.PVCLabel:       "pvc1",
						source.NamespaceLabel: "namespace1",
						source.UIDLabel:       "uid1",
						source.NodeUIDLabel:   "node-uid-1",
						source.PVCUIDLabel:    "pvc-uid-1",
					},
					Value:     float64(1 * util.GB),
					Timestamp: start1,
				},
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			cache := clustercache.ClusterCache(tt.clusterCache)
			if tt.clusterCache == nil {
				cache = &clustercache.MockClusterCache{}
			}
			s := &StatSummaryScraper{
				client:       &mockStatSummaryClient{results: tt.summaries, err: tt.err},
				clusterCache: cache,
			}
			scrapeResults := s.Scrape()

			if len(scrapeResults) != len(tt.expected) {
				t.Errorf("Expected result length of %d, got %d", len(tt.expected), len(scrapeResults))
			}

			for i, expected := range tt.expected {
				got := scrapeResults[i]
				if !reflect.DeepEqual(expected, got) {
					t.Errorf("Result did not match expected at index %d: got %v, want %v", i, got, expected)
				}
			}
		})
	}
}

func TestStatScraper_DeduplicatesStaleTimestamps(t *testing.T) {
	t1 := time.Date(2026, time.January, 1, 0, 0, 1, 0, time.UTC)
	t2 := time.Date(2026, time.January, 1, 0, 0, 13, 0, time.UTC)

	makeSummary := func(cpuT, memT, netT, rootfsT time.Time, cpuNS, memBytes, rxBytes uint64) []*stats.Summary {
		return []*stats.Summary{
			{
				Node: stats.NodeStats{NodeName: "node1"},
				Pods: []stats.PodStats{
					{
						PodRef: stats.PodReference{Name: "pod1", Namespace: "ns1", UID: "pod-uid-1"},
						Network: &stats.NetworkStats{
							Time: metav1.Time{Time: netT},
							Interfaces: []stats.InterfaceStats{
								{Name: "eth0", RxBytes: util.Ptr(rxBytes)},
								{Name: "eth1", RxBytes: util.Ptr(rxBytes * 2)},
							},
						},
						Containers: []stats.ContainerStats{
							{
								Name:   "c1",
								CPU:    &stats.CPUStats{Time: metav1.Time{Time: cpuT}, UsageCoreNanoSeconds: util.Ptr(cpuNS)},
								Memory: &stats.MemoryStats{Time: metav1.Time{Time: memT}, WorkingSetBytes: util.Ptr(memBytes)},
								Rootfs: &stats.FsStats{Time: metav1.Time{Time: rootfsT}, UsedBytes: util.Ptr(uint64(1024))},
							},
						},
					},
				},
			},
		}
	}

	client := &mockStatSummaryClient{}
	s := NewStatSummaryScraper(client, &clustercache.MockClusterCache{
		Nodes: []*clustercache.Node{{Name: "node1", UID: types.UID("node-uid-1")}},
	})

	// Scrape 1: initial samples at t1 -> 6 updates emitted:
	// 2 net interfaces (t1), CPU (t1), Memory (t1), plus batch-stamped Rootfs and NodeRAMUserWorkingSetBytes.
	client.results = makeSummary(t1, t1, t1, t1, 100e9, 99*1024*1024, 1000)
	got1 := s.Scrape()
	if len(got1) != 6 {
		t.Fatalf("scrape 1 got %d updates, want 6", len(got1))
	}
	for _, u := range got1 {
		if u.Name == metric.ContainerFSUsageBytes || u.Name == metric.NodeRAMUserWorkingSetBytes {
			if !u.Timestamp.IsZero() {
				t.Errorf("scrape 1 node-summed metric %s Timestamp = %v, want zero (batch timestamp)", u.Name, u.Timestamp)
			}
		} else if !u.Timestamp.Equal(t1) {
			t.Errorf("scrape 1 metric %s Timestamp = %v, want %v", u.Name, u.Timestamp, t1)
		}
	}

	// Scrape 2: CPU and Network stay frozen at t1; Memory advances to t2.
	// Emits fresh Memory (t2) plus synchronized batch-stamped Rootfs and NodeRAMUserWorkingSetBytes.
	client.results = makeSummary(t1, t2, t1, t1, 100e9, 50*1024*1024, 1000)
	got2 := s.Scrape()
	if len(got2) != 3 {
		t.Fatalf("scrape 2 got %d updates, want 3 (fresh Memory + batch Rootfs + NodeRAMUserWorkingSetBytes): %+v", len(got2), got2)
	}
	if got2[0].Name != metric.ContainerMemoryWorkingSetBytes || !got2[0].Timestamp.Equal(t2) {
		t.Fatalf("scrape 2 first update = %+v, want fresh Memory at %v", got2[0], t2)
	}

	// Scrape 3: CPU and Network advance to t2; Memory stays at t2 -> 2 net + CPU + Rootfs + NodeRAMUserWorkingSetBytes = 5 updates.
	client.results = makeSummary(t2, t2, t2, t2, 112e9, 3*1024*1024, 2000)
	got3 := s.Scrape()
	if len(got3) != 5 {
		t.Fatalf("scrape 3 got %d updates, want 5: %+v", len(got3), got3)
	}
	for _, u := range got3 {
		if u.Name == metric.ContainerFSUsageBytes || u.Name == metric.NodeRAMUserWorkingSetBytes {
			if !u.Timestamp.IsZero() {
				t.Errorf("scrape 3 node-summed metric %s Timestamp = %v, want zero", u.Name, u.Timestamp)
			}
		} else if !u.Timestamp.Equal(t2) {
			t.Errorf("scrape 3 metric %s Timestamp = %v, want %v", u.Name, u.Timestamp, t2)
		}
	}

	// Scrape 4: zero timestamps (missing Time) always emit without deduplication and leave Timestamp zero.
	client.results = makeSummary(time.Time{}, time.Time{}, time.Time{}, time.Time{}, 113e9, 4*1024*1024, 3000)
	got4 := s.Scrape()
	got5 := s.Scrape()
	if len(got4) != 6 || len(got5) != 6 {
		t.Fatalf("zero-timestamp scrapes got %d and %d updates, want 6 each", len(got4), len(got5))
	}
	for _, u := range got4 {
		if !u.Timestamp.IsZero() {
			t.Errorf("zero-timestamp metric %s Timestamp = %v, want zero", u.Name, u.Timestamp)
		}
	}
}
