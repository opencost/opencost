package collector

import (
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/util"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric/synthetic"
	"github.com/opencost/opencost/modules/collector-source/pkg/scrape"
	optutil "github.com/opencost/opencost/modules/collector-source/pkg/util"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	stats "k8s.io/kubelet/pkg/apis/stats/v1alpha1"
)

// TestNewGPUsRequestedMetricCollectorAcceptsBothResourceLabelForms guards
// against a regression where the GPUs-requested collector only recognized
// the sanitized resource label ("nvidia_com_gpu") and silently dropped
// samples reporting the raw Kubernetes resource name ("nvidia.com/gpu").
func TestNewGPUsRequestedMetricCollectorAcceptsBothResourceLabelForms(t *testing.T) {
	now := time.Now()

	cases := []struct {
		name     string
		labels   map[string]string
		expected bool
	}{
		{
			name: "sanitized resource label is accepted",
			labels: map[string]string{
				source.ResourceLabel:  "nvidia_com_gpu",
				source.ContainerLabel: "app",
				source.NodeLabel:      "node-1",
			},
			expected: true,
		},
		{
			name: "raw resource label is accepted",
			labels: map[string]string{
				source.ResourceLabel:  "nvidia.com/gpu",
				source.ContainerLabel: "app",
				source.NodeLabel:      "node-1",
			},
			expected: true,
		},
		{
			name: "unrelated resource is filtered out",
			labels: map[string]string{
				source.ResourceLabel:  "cpu",
				source.ContainerLabel: "app",
				source.NodeLabel:      "node-1",
			},
			expected: false,
		},
		{
			name: "POD container is filtered out",
			labels: map[string]string{
				source.ResourceLabel:  "nvidia.com/gpu",
				source.ContainerLabel: "POD",
				source.NodeLabel:      "node-1",
			},
			expected: false,
		},
		{
			name: "empty container is filtered out",
			labels: map[string]string{
				source.ResourceLabel:  "nvidia.com/gpu",
				source.ContainerLabel: "",
				source.NodeLabel:      "node-1",
			},
			expected: false,
		},
		{
			name: "empty node is filtered out",
			labels: map[string]string{
				source.ResourceLabel:  "nvidia.com/gpu",
				source.ContainerLabel: "app",
				source.NodeLabel:      "",
			},
			expected: false,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			mc := NewGPUsRequestedMetricCollector()
			mc.Update(c.labels, 1, now, nil)

			got := len(mc.Get()) > 0
			if got != c.expected {
				t.Errorf("labels %v: expected recorded=%v, got %v", c.labels, c.expected, got)
			}
		})
	}
}

// TestNewDCGMInfoMetricCollectorKeepsDeviceModelAndHostname guards against a
// regression where the DCGM info collector only kept the UUID label, so the
// decoded device, model name and hostname were empty.
func TestNewDCGMInfoMetricCollectorKeepsDeviceModelAndHostname(t *testing.T) {
	now := time.Now()

	store := NewOpenCostMetricStore()
	store.Update(metric.DCGMFIDEVDECUTIL, map[string]string{
		source.UUIDLabel:      "GPU-1",
		source.DeviceLabel:    "nvidia0",
		source.ModelNameLabel: "Tesla T4",
		source.HostNameLabel:  "node-1",
	}, 0, now, nil)
	store.Update(metric.DCGMFIDEVDECUTIL, map[string]string{
		source.UUIDLabel:      "GPU-2",
		source.DeviceLabel:    "nvidia1",
		source.ModelNameLabel: "Tesla V100",
		source.HostNameLabel:  "node-2",
	}, 0, now, nil)

	results, err := store.Query(metric.DCGMInfoID)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("expected one result per GPU, got %d", len(results))
	}

	expected := map[string]source.DCGMDeviceInfoResult{
		"GPU-1": {UUID: "GPU-1", Device: "nvidia0", ModelName: "Tesla T4", HostName: "node-1"},
		"GPU-2": {UUID: "GPU-2", Device: "nvidia1", ModelName: "Tesla V100", HostName: "node-2"},
	}
	for _, r := range results {
		got := source.DecodeDCGMDeviceInfoResult(r.ToQueryResult())
		want, ok := expected[got.UUID]
		if !ok {
			t.Fatalf("unexpected UUID %q", got.UUID)
		}
		if *got != want {
			t.Errorf("UUID %s: expected %+v, got %+v", got.UUID, want, *got)
		}
	}
}

type replayStatSummaryClient struct {
	summaries []*stats.Summary
}

func (r *replayStatSummaryClient) GetNodeData() ([]*stats.Summary, error) {
	return r.summaries, nil
}

// TestCollectorReplay_StaleKubeletTimestamps replays 1s scrapes against a 12s-cached kubelet
// /stats/summary snapshot through StatSummaryScraper, MetricSynthesizers, MetricRepository,
// and collectorMetricsQuerier.
func TestCollectorReplay_StaleKubeletTimestamps(t *testing.T) {
	const miB = 1024.0 * 1024.0

	res10m, err := optutil.NewResolution(optutil.ResolutionConfiguration{
		Interval:  "10m",
		Retention: 2,
	})
	if err != nil {
		t.Fatalf("NewResolution: %v", err)
	}
	resConfigs := []optutil.ResolutionConfiguration{
		{Interval: "10m", Retention: 2},
	}

	windowStart := res10m.Current()
	windowEnd := res10m.Next()
	baseTime := windowStart.Add(1 * time.Second)

	repo := metric.NewMetricRepository([]*optutil.Resolution{res10m}, NewOpenCostMetricStore)
	pipeline := synthetic.NewMetricSynthesizers(
		repo,
		synthetic.NewContainerMemoryAllocationSynthesizer(),
		synthetic.NewContainerCpuAllocationSynthesizer(),
	)

	cache := &clustercache.MockClusterCache{
		Nodes: []*clustercache.Node{{Name: "node1", UID: types.UID("node-uid-1")}},
	}
	statClient := &replayStatSummaryClient{}
	scraper := scrape.NewStatSummaryScraper(statClient, cache)

	cpuReqLabels := map[string]string{
		source.NamespaceLabel: "ns1",
		source.NodeLabel:      "node1",
		source.InstanceLabel:  "node1",
		source.PodLabel:       "burst-probe",
		source.UIDLabel:       "pod-uid-1",
		source.ContainerLabel: "app",
		source.ResourceLabel:  "cpu",
		source.UnitLabel:      "core",
	}
	ramReqLabels := map[string]string{
		source.NamespaceLabel: "ns1",
		source.NodeLabel:      "node1",
		source.InstanceLabel:  "node1",
		source.PodLabel:       "burst-probe",
		source.UIDLabel:       "pod-uid-1",
		source.ContainerLabel: "app",
		source.ResourceLabel:  "memory",
		source.UnitLabel:      "byte",
	}

	makeSummary := func(sampleTime time.Time, cpuNanos uint64, ramBytes uint64) []*stats.Summary {
		ts := metav1.NewTime(sampleTime)
		return []*stats.Summary{
			{
				Node: stats.NodeStats{NodeName: "node1"},
				Pods: []stats.PodStats{
					{
						PodRef: stats.PodReference{
							Name:      "burst-probe",
							Namespace: "ns1",
							UID:       "pod-uid-1",
						},
						Containers: []stats.ContainerStats{
							{
								Name: "app",
								CPU: &stats.CPUStats{
									Time:                 ts,
									UsageCoreNanoSeconds: &cpuNanos,
								},
								Memory: &stats.MemoryStats{
									Time:            ts,
									WorkingSetBytes: &ramBytes,
								},
							},
						},
					},
				},
			},
		}
	}

	// Simulate 14 1s scrapes:
	// - ticks 0..11: frozen kubelet sample at baseTime (100s CPU, 99 MiB RAM)
	// - ticks 12..13: refreshed kubelet sample at baseTime+12s (112s CPU -> 1.0 core over 12s, 3 MiB RAM)
	for i := range 14 {
		scrapeTime := baseTime.Add(time.Duration(i) * time.Second)
		if i < 12 {
			statClient.summaries = makeSummary(baseTime, 100*1e9, uint64(99*miB))
		} else {
			statClient.summaries = makeSummary(baseTime.Add(12*time.Second), 112*1e9, uint64(3*miB))
		}

		updates := scraper.Scrape()
		updates = append(updates,
			metric.Update{Name: metric.KubePodContainerResourceRequests, Labels: cpuReqLabels, Value: 0.2},
			metric.Update{Name: metric.KubePodContainerResourceRequests, Labels: ramReqLabels, Value: 10 * miB},
		)
		pipeline.Update(&metric.UpdateSet{
			Timestamp: scrapeTime,
			Updates:   updates,
		})
	}

	querier := &collectorMetricsQuerier{
		collectorProvider: newRepoStoreProvider(repo, resConfigs),
	}

	cpuMaxRes, err := querier.QueryCPUUsageMax(windowStart, windowEnd).Await()
	if err != nil {
		t.Fatalf("QueryCPUUsageMax: %v", err)
	}
	if len(cpuMaxRes) != 1 || len(cpuMaxRes[0].Data) != 1 {
		t.Fatalf("unexpected CPUUsageMax result shape: %+v", cpuMaxRes)
	}
	if got := cpuMaxRes[0].Data[0].Value; !util.IsApproximately(got, 1.0) {
		t.Errorf("CPUUsageMax = %v cores, want 1.0 (not 12x phantom spike)", got)
	}

	ramAvgRes, err := querier.QueryRAMUsageAvg(windowStart, windowEnd).Await()
	if err != nil {
		t.Fatalf("QueryRAMUsageAvg: %v", err)
	}
	if len(ramAvgRes) != 1 || len(ramAvgRes[0].Data) != 1 {
		t.Fatalf("unexpected RAMUsageAvg result shape: %+v", ramAvgRes)
	}
	wantRAMAvg := 51.0 * miB // (99 MiB + 3 MiB) / 2 distinct kubelet samples
	if got := ramAvgRes[0].Data[0].Value; !util.IsApproximately(got, wantRAMAvg) {
		t.Errorf("RAMUsageAvg = %v bytes, want %v (no duplicate stale inflation)", got, wantRAMAvg)
	}

	cpuAllocRes, err := querier.QueryCPUCoresAllocated(windowStart, windowEnd).Await()
	if err != nil {
		t.Fatalf("QueryCPUCoresAllocated: %v", err)
	}
	if len(cpuAllocRes) != 1 || len(cpuAllocRes[0].Data) != 1 {
		t.Fatalf("unexpected CPUCoresAllocated result shape: %+v", cpuAllocRes)
	}
	wantCPUAlloc := (12.0*0.2 + 2.0*1.0) / 14.0
	if got := cpuAllocRes[0].Data[0].Value; !util.IsApproximately(got, wantCPUAlloc) {
		t.Errorf("CPUCoresAllocated = %v cores, want %v", got, wantCPUAlloc)
	}

	ramAllocRes, err := querier.QueryRAMBytesAllocated(windowStart, windowEnd).Await()
	if err != nil {
		t.Fatalf("QueryRAMBytesAllocated: %v", err)
	}
	if len(ramAllocRes) != 1 || len(ramAllocRes[0].Data) != 1 {
		t.Fatalf("unexpected RAMBytesAllocated result shape: %+v", ramAllocRes)
	}
	wantRAMAlloc := (12.0*99.0*miB + 2.0*10.0*miB) / 14.0
	if got := ramAllocRes[0].Data[0].Value; !util.IsApproximately(got, wantRAMAlloc) {
		t.Errorf("RAMBytesAllocated = %v bytes, want %v", got, wantRAMAlloc)
	}
}

// TestCollectorReplay_MultiContainerAsyncTimestamps verifies that node-summed AverageOverTime
// collectors (LocalStorageUsedAverage, KMLocalStorageUsedAverage, NodeRAMSystemPercent,
// NodeRAMUserPercent) do not undercount when containers report distinct or cached .Time stamps.
func TestCollectorReplay_MultiContainerAsyncTimestamps(t *testing.T) {
	const miB = 1024.0 * 1024.0

	res10m, err := optutil.NewResolution(optutil.ResolutionConfiguration{
		Interval:  "10m",
		Retention: 2,
	})
	if err != nil {
		t.Fatalf("NewResolution: %v", err)
	}
	resConfigs := []optutil.ResolutionConfiguration{
		{Interval: "10m", Retention: 2},
	}

	windowStart := res10m.Current()
	windowEnd := res10m.Next()
	baseTime := windowStart.Add(2 * time.Second)

	repo := metric.NewMetricRepository([]*optutil.Resolution{res10m}, NewOpenCostMetricStore)
	cache := &clustercache.MockClusterCache{
		Nodes: []*clustercache.Node{{Name: "node1", UID: types.UID("node-uid-1")}},
	}
	statClient := &replayStatSummaryClient{}
	scraper := scrape.NewStatSummaryScraper(statClient, cache)

	buildNodeSummary := func(tUserA, tUserB, tSysA time.Time, userARAM, userBRAM, sysARAM, userAFS, userBFS, sysAFS uint64) []*stats.Summary {
		return []*stats.Summary{
			{
				Node: stats.NodeStats{NodeName: "node1"},
				Pods: []stats.PodStats{
					{
						PodRef: stats.PodReference{Name: "user-a", Namespace: "default", UID: "pod-ua"},
						Containers: []stats.ContainerStats{
							{
								Name:   "app-a",
								Memory: &stats.MemoryStats{Time: metav1.NewTime(tUserA), WorkingSetBytes: &userARAM},
								Rootfs: &stats.FsStats{Time: metav1.NewTime(tUserA), UsedBytes: &userAFS},
							},
						},
					},
					{
						PodRef: stats.PodReference{Name: "user-b", Namespace: "default", UID: "pod-ub"},
						Containers: []stats.ContainerStats{
							{
								Name:   "app-b",
								Memory: &stats.MemoryStats{Time: metav1.NewTime(tUserB), WorkingSetBytes: &userBRAM},
								Rootfs: &stats.FsStats{Time: metav1.NewTime(tUserB), UsedBytes: &userBFS},
							},
						},
					},
					{
						PodRef: stats.PodReference{Name: "sys-a", Namespace: "kube-system", UID: "pod-sa"},
						Containers: []stats.ContainerStats{
							{
								Name:   "sys",
								Memory: &stats.MemoryStats{Time: metav1.NewTime(tSysA), WorkingSetBytes: &sysARAM},
								Rootfs: &stats.FsStats{Time: metav1.NewTime(tSysA), UsedBytes: &sysAFS},
							},
						},
					},
				},
			},
		}
	}

	nodeCapLabels := map[string]string{
		source.NodeLabel: "node1",
		source.UIDLabel:  "node-uid-1",
	}

	// Scrape 0 (t=2s): staggered container timestamps (tUserA=base, tUserB=base+1s, tSysA=base+2s).
	statClient.summaries = buildNodeSummary(
		baseTime,
		baseTime.Add(1*time.Second),
		baseTime.Add(2*time.Second),
		uint64(100*miB), uint64(200*miB), uint64(50*miB),
		1000, 2000, 500,
	)
	updates0 := append(scraper.Scrape(), metric.Update{
		Name:   metric.KubeNodeStatusCapacityMemoryBytes,
		Labels: nodeCapLabels,
		Value:  1000 * miB,
	})
	repo.Update(&metric.UpdateSet{Timestamp: baseTime.Add(2 * time.Second), Updates: updates0})

	// Scrape 1 (t=5s): user-a and sys-a stay frozen while only user-b advances.
	statClient.summaries = buildNodeSummary(
		baseTime,
		baseTime.Add(5*time.Second),
		baseTime.Add(2*time.Second),
		uint64(100*miB), uint64(200*miB), uint64(50*miB),
		1000, 2000, 500,
	)
	updates1 := append(scraper.Scrape(), metric.Update{
		Name:   metric.KubeNodeStatusCapacityMemoryBytes,
		Labels: nodeCapLabels,
		Value:  1000 * miB,
	})
	repo.Update(&metric.UpdateSet{Timestamp: baseTime.Add(5 * time.Second), Updates: updates1})

	querier := &collectorMetricsQuerier{
		collectorProvider: newRepoStoreProvider(repo, resConfigs),
	}

	lsAvg, err := querier.QueryLocalStorageUsedAvg(windowStart, windowEnd).Await()
	if err != nil {
		t.Fatalf("QueryLocalStorageUsedAvg: %v", err)
	}
	if len(lsAvg) != 1 || !util.IsApproximately(lsAvg[0].Data[0].Value, 3500) {
		t.Errorf("QueryLocalStorageUsedAvg = %+v, want 3500", lsAvg)
	}

	kmAvg, err := querier.QueryKMLocalStorageUsedAvg(windowStart, windowEnd).Await()
	if err != nil {
		t.Fatalf("QueryKMLocalStorageUsedAvg: %v", err)
	}
	if len(kmAvg) != 1 || !util.IsApproximately(kmAvg[0].Value, 3500) {
		t.Errorf("QueryKMLocalStorageUsedAvg = %+v, want 3500", kmAvg)
	}

	userPct, err := querier.QueryNodeRAMUserPercent(windowStart, windowEnd).Await()
	if err != nil {
		t.Fatalf("QueryNodeRAMUserPercent: %v", err)
	}
	if len(userPct) != 1 || !util.IsApproximately(userPct[0].Data[0].Value, 0.30) {
		t.Errorf("QueryNodeRAMUserPercent = %+v, want 0.30", userPct)
	}

	sysPct, err := querier.QueryNodeRAMSystemPercent(windowStart, windowEnd).Await()
	if err != nil {
		t.Fatalf("QueryNodeRAMSystemPercent: %v", err)
	}
	if len(sysPct) != 1 || !util.IsApproximately(sysPct[0].Data[0].Value, 0.05) {
		t.Errorf("QueryNodeRAMSystemPercent = %+v, want 0.05", sysPct)
	}
}

func TestCollectorReplay_MixedLegacyAndNewNodeRAMCoverage(t *testing.T) {
	const miB = 1024.0 * 1024.0

	res1h, err := optutil.NewResolution(optutil.ResolutionConfiguration{
		Interval:  "1h",
		Retention: 2,
	})
	if err != nil {
		t.Fatalf("NewResolution: %v", err)
	}
	resConfigs := []optutil.ResolutionConfiguration{
		{Interval: "1h", Retention: 2},
	}

	windowStart := res1h.Current()
	windowEnd := res1h.Next()
	tOld := windowStart.Add(5 * time.Second)
	tNew := windowStart.Add(15 * time.Second)

	repo := metric.NewMetricRepository([]*optutil.Resolution{res1h}, NewOpenCostMetricStore)

	// 1. Pre-upgrade legacy WAL batch: only ContainerMemoryWorkingSetBytes (no NodeRAM*WorkingSetBytes).
	repo.Update(&metric.UpdateSet{
		Timestamp: tOld,
		Updates: []metric.Update{
			{Name: metric.KubeNodeStatusCapacityMemoryBytes, Labels: map[string]string{source.NodeLabel: "node1", source.UIDLabel: "node-uid-1"}, Value: 1000 * miB},
			{Name: metric.KubeNodeStatusCapacityMemoryBytes, Labels: map[string]string{source.NodeLabel: "node-legacy", source.UIDLabel: "node-uid-2"}, Value: 1000 * miB},
			{
				Name: metric.ContainerMemoryWorkingSetBytes,
				Labels: map[string]string{
					source.ContainerLabel: "app1",
					source.PodLabel:       "pod1",
					source.NamespaceLabel: "default",
					source.NodeLabel:      "node1",
					source.InstanceLabel:  "node1",
					source.UIDLabel:       "pod-uid-1",
					source.NodeUIDLabel:   "node-uid-1",
				},
				Value: 100 * miB,
			},
			{
				Name: metric.ContainerMemoryWorkingSetBytes,
				Labels: map[string]string{
					source.ContainerLabel: "app2",
					source.PodLabel:       "pod2",
					source.NamespaceLabel: "default",
					source.NodeLabel:      "node-legacy",
					source.InstanceLabel:  "node-legacy",
					source.UIDLabel:       "pod-uid-2",
					source.NodeUIDLabel:   "node-uid-2",
				},
				Value: 250 * miB,
			},
		},
	})

	// 2. Post-upgrade batch: node1 emits new NodeRAMUserWorkingSetBytes (300 MiB), node-legacy has scaled down.
	repo.Update(&metric.UpdateSet{
		Timestamp: tNew,
		Updates: []metric.Update{
			{Name: metric.KubeNodeStatusCapacityMemoryBytes, Labels: map[string]string{source.NodeLabel: "node1", source.UIDLabel: "node-uid-1"}, Value: 1000 * miB},
			{Name: metric.NodeRAMUserWorkingSetBytes, Labels: map[string]string{source.InstanceLabel: "node1", source.UIDLabel: "node-uid-1"}, Value: 300 * miB},
		},
	})

	querier := &collectorMetricsQuerier{
		collectorProvider: newRepoStoreProvider(repo, resConfigs),
	}
	userPct, err := querier.QueryNodeRAMUserPercent(windowStart, windowEnd).Await()
	if err != nil {
		t.Fatalf("QueryNodeRAMUserPercent: %v", err)
	}
	gotByNode := make(map[string]float64, len(userPct))
	for _, r := range userPct {
		gotByNode[r.Instance] = r.Data[0].Value
	}
	// node1 averages pre-upgrade (100 MiB) + post-upgrade (300 MiB) = 200 MiB / 1000 MiB = 0.20.
	if !util.IsApproximately(gotByNode["node1"], 0.20) {
		t.Errorf("node1 user RAM percent = %v, want 0.20 (merged legacy WAL + new data)", gotByNode["node1"])
	}
	// node-legacy present only in pre-upgrade WAL must not be dropped.
	if !util.IsApproximately(gotByNode["node-legacy"], 0.25) {
		t.Errorf("node-legacy user RAM percent = %v, want 0.25", gotByNode["node-legacy"])
	}

	// Direct mixed store (without MetricRepository reconstruction) must also retain legacy-only nodes.
	directStore := NewOpenCostMetricStore()
	directStore.Update(metric.KubeNodeStatusCapacityMemoryBytes, map[string]string{source.NodeLabel: "node1"}, 1000*miB, tNew, nil)
	directStore.Update(metric.KubeNodeStatusCapacityMemoryBytes, map[string]string{source.NodeLabel: "node-only-legacy"}, 1000*miB, tOld, nil)
	directStore.Update(metric.NodeRAMUserWorkingSetBytes, map[string]string{source.InstanceLabel: "node1", source.UIDLabel: "node-uid-1"}, 300*miB, tNew, nil)
	directStore.Update(metric.ContainerMemoryWorkingSetBytes, map[string]string{source.InstanceLabel: "node-only-legacy", source.UIDLabel: "pod-l", source.NamespaceLabel: "default", source.ContainerLabel: "c"}, 400*miB, tOld, nil)

	directQuerier := &collectorMetricsQuerier{collectorProvider: &MockStoreProvider{metricsCollector: directStore}}
	directRes, err := directQuerier.QueryNodeRAMUserPercent(windowStart, windowEnd).Await()
	if err != nil {
		t.Fatalf("direct QueryNodeRAMUserPercent: %v", err)
	}
	directByNode := make(map[string]float64, len(directRes))
	for _, r := range directRes {
		directByNode[r.Instance] = r.Data[0].Value
	}
	if !util.IsApproximately(directByNode["node1"], 0.30) || !util.IsApproximately(directByNode["node-only-legacy"], 0.40) {
		t.Errorf("direct mixed store results = %v, want node1=0.30 and node-only-legacy=0.40", directByNode)
	}
}
