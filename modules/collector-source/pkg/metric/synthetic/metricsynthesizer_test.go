package synthetic

import (
	"maps"
	"math"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/util"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

var _ metric.Updater = (*FuncUpdater)(nil)

type FuncUpdater struct {
	f func(*metric.UpdateSet)
}

func NewFuncUpdater(f func(*metric.UpdateSet)) *FuncUpdater {
	return &FuncUpdater{f}
}

func (fu *FuncUpdater) Update(set *metric.UpdateSet) {
	fu.f(set)
}

func toMemoryResource(m map[string]string) map[string]string {
	mm := maps.Clone(m)
	mm[source.ResourceLabel] = "memory"
	mm[source.UnitLabel] = "byte"
	return mm
}

func toCpuResource(m map[string]string) map[string]string {
	mm := maps.Clone(m)
	mm[source.ResourceLabel] = "cpu"
	mm[source.UnitLabel] = "core"
	return mm
}

func findMetric(t *testing.T, set *metric.UpdateSet, name string, container string) *metric.Update {
	t.Helper()

	var metric *metric.Update
	for _, update := range set.Updates {
		if update.Name == name && update.Labels[source.ContainerLabel] == container {
			metric = &update
			break
		}
	}

	return metric
}

func assertMetricValue(t *testing.T, set *metric.UpdateSet, name string, container string, value float64) {
	t.Helper()

	metric := findMetric(t, set, name, container)
	if metric == nil {
		t.Fatalf("Failed to Locate a %s Metric for Container: %s\n", name, container)
		return
	}

	if !util.IsApproximately(metric.Value, value) {
		t.Fatalf("Expected %f for %s [Container: %s], got: %f\n", value, name, container, metric.Value)
		return
	}
}

func assertMetricExists(t *testing.T, set *metric.UpdateSet, name string, container string) {
	t.Helper()

	metric := findMetric(t, set, name, container)
	if metric == nil {
		t.Fatalf("Failed to Locate a %s Metric for Container: %s\n", name, container)
		return
	}
}

func assertNoMetricExists(t *testing.T, set *metric.UpdateSet, name string, container string) {
	t.Helper()

	metric := findMetric(t, set, name, container)
	if metric != nil {
		t.Fatalf("Expected metric to not exist: %s Metric for Container: %s\n", name, container)
		return
	}
}

func TestMetricSynthesizerRAMAllocation(t *testing.T) {
	pod1Info := map[string]string{
		source.NamespaceLabel: "namespace1",
		source.NodeLabel:      "node1",
		source.InstanceLabel:  "node1",
		source.PodLabel:       "pod1",
		source.UIDLabel:       "pod-uuid1",
	}

	container1Info := map[string]string{
		source.NamespaceLabel: "namespace1",
		source.NodeLabel:      "node1",
		source.InstanceLabel:  "node1",
		source.PodLabel:       "pod1",
		source.UIDLabel:       "pod-uuid1",
		source.ContainerLabel: "container1",
	}

	container2Info := map[string]string{
		source.NamespaceLabel: "kube-system",
		source.NodeLabel:      "node1",
		source.InstanceLabel:  "node1",
		source.PodLabel:       "pod2",
		source.UIDLabel:       "pod-uuid2",
		source.ContainerLabel: "container2",
	}

	const startingCPUSeconds float64 = 506000.0

	updateSet1 := &metric.UpdateSet{
		Timestamp: time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC),
		Updates: []metric.Update{
			// container1 has both requests and usage
			{
				Name:   metric.KubePodContainerResourceRequests,
				Labels: toMemoryResource(container1Info),
				Value:  4.0 * 1024 * 1024 * 1024,
			},
			{
				Name:   metric.ContainerMemoryWorkingSetBytes,
				Labels: maps.Clone(container1Info),
				Value:  5.5 * 1024 * 1024 * 1024,
			},
			// container2 only has usage
			{
				Name:   metric.ContainerMemoryWorkingSetBytes,
				Labels: maps.Clone(container2Info),
				Value:  1.5 * 1024 * 1024 * 1024,
			},
			// add some additional metrics to test filtering
			{
				Name:   metric.KubeNamespaceLabels,
				Labels: maps.Clone(pod1Info),
				Value:  0,
			},
			{
				Name:   metric.KubePodContainerResourceRequests,
				Labels: toCpuResource(container1Info),
				Value:  20,
			},
		},
	}

	updateSet2 := &metric.UpdateSet{
		Timestamp: time.Date(2026, time.January, 1, 0, 0, 30, 0, time.UTC),
		Updates: []metric.Update{
			// container1 has both requests and usage
			{
				Name:   metric.KubePodContainerResourceRequests,
				Labels: toMemoryResource(container1Info),
				Value:  4.0 * 1024 * 1024 * 1024,
			},
			{
				Name:   metric.ContainerMemoryWorkingSetBytes,
				Labels: maps.Clone(container1Info),
				Value:  3.0 * 1024 * 1024 * 1024,
			},
			// container2 only has usage
			{
				Name:   metric.ContainerMemoryWorkingSetBytes,
				Labels: maps.Clone(container2Info),
				Value:  2.5 * 1024 * 1024 * 1024,
			},
			// add some additional metrics to test filtering
			{
				Name:   metric.KubeNamespaceLabels,
				Labels: maps.Clone(pod1Info),
				Value:  0,
			},
			{
				Name:   metric.KubePodContainerResourceRequests,
				Labels: toCpuResource(container1Info),
				Value:  75,
			},
		},
	}

	updateSet3 := &metric.UpdateSet{
		Timestamp: time.Date(2026, time.January, 1, 0, 1, 0, 0, time.UTC),
		Updates: []metric.Update{
			// container1 has both requests and usage
			{
				Name:   metric.KubePodContainerResourceRequests,
				Labels: toMemoryResource(container1Info),
				Value:  4.0 * 1024 * 1024 * 1024,
			},
			{
				Name:   metric.ContainerMemoryWorkingSetBytes,
				Labels: maps.Clone(container1Info),
				Value:  6.0 * 1024 * 1024 * 1024,
			},
			// container2 only has usage
			{
				Name:   metric.ContainerMemoryWorkingSetBytes,
				Labels: maps.Clone(container2Info),
				Value:  1.75 * 1024 * 1024 * 1024,
			},
			// add some additional metrics to test filtering
			{
				Name:   metric.KubeNamespaceLabels,
				Labels: maps.Clone(pod1Info),
				Value:  0,
			},
			{
				Name:   metric.KubePodContainerResourceRequests,
				Labels: toCpuResource(container1Info),
				Value:  135,
			},
		},
	}

	scrape := 0
	updater := NewFuncUpdater(func(us *metric.UpdateSet) {
		// first scrape:
		//  - container1: max(4.0gb, 5.5gb)
		//  - container2: 1.5gb
		if scrape == 0 {
			assertMetricValue(t, us, metric.ContainerMemoryAllocationBytes, "container1", 5.5*1024*1024*1024)
			assertMetricValue(t, us, metric.ContainerMemoryAllocationBytes, "container2", 1.5*1024*1024*1024)
		}

		// second scrape
		//  - container1: max(4.0gb, 3.5gb)
		//  - container2: 2.5gb
		if scrape == 1 {
			assertMetricValue(t, us, metric.ContainerMemoryAllocationBytes, "container1", 4.0*1024*1024*1024)
			assertMetricValue(t, us, metric.ContainerMemoryAllocationBytes, "container2", 2.5*1024*1024*1024)
		}

		// third scrape
		//  - container1: max(4.0gb, 6.0gb)
		//  - container2: 1.75gb
		if scrape == 2 {
			assertMetricValue(t, us, metric.ContainerMemoryAllocationBytes, "container1", 6.0*1024*1024*1024)
			assertMetricValue(t, us, metric.ContainerMemoryAllocationBytes, "container2", 1.75*1024*1024*1024)
		}

		scrape += 1
	})

	metricSynth := NewMetricSynthesizers(updater, NewContainerCpuAllocationSynthesizer(), NewContainerMemoryAllocationSynthesizer())

	metricSynth.Update(updateSet1)
	metricSynth.Update(updateSet2)
	metricSynth.Update(updateSet3)
}

func TestMetricSynthesizerCPUAllocation(t *testing.T) {
	pod1Info := map[string]string{
		source.NamespaceLabel: "namespace1",
		source.NodeLabel:      "node1",
		source.InstanceLabel:  "node1",
		source.PodLabel:       "pod1",
		source.UIDLabel:       "pod-uuid1",
	}

	container1Info := map[string]string{
		source.NamespaceLabel: "namespace1",
		source.NodeLabel:      "node1",
		source.InstanceLabel:  "node1",
		source.PodLabel:       "pod1",
		source.UIDLabel:       "pod-uuid1",
		source.ContainerLabel: "container1",
	}

	container2Info := map[string]string{
		source.NamespaceLabel: "kube-system",
		source.NodeLabel:      "node1",
		source.InstanceLabel:  "node1",
		source.PodLabel:       "pod2",
		source.UIDLabel:       "pod-uuid2",
		source.ContainerLabel: "container2",
	}

	const startingCPUSeconds float64 = 506000.0

	updateSet1 := &metric.UpdateSet{
		Timestamp: time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC),
		Updates: []metric.Update{
			// container1 has both requests and usage
			{
				Name:   metric.KubePodContainerResourceRequests,
				Labels: toCpuResource(container1Info),
				Value:  0.2,
			},
			{
				Name:   metric.ContainerCPUUsageSecondsTotal,
				Labels: maps.Clone(container1Info),
				Value:  startingCPUSeconds,
			},
			// container2 only has usage
			{
				Name:   metric.ContainerCPUUsageSecondsTotal,
				Labels: maps.Clone(container2Info),
				Value:  startingCPUSeconds,
			},
			// add some additional metrics to test filtering
			{
				Name:   metric.KubeNamespaceLabels,
				Labels: maps.Clone(pod1Info),
				Value:  0,
			},
			{
				Name:   metric.KubePodContainerResourceRequests,
				Labels: toMemoryResource(container1Info),
				Value:  2.5 * 1024.0 * 1024.0 * 1024.0,
			},
		},
	}

	updateSet2 := &metric.UpdateSet{
		Timestamp: time.Date(2026, time.January, 1, 0, 0, 30, 0, time.UTC),
		Updates: []metric.Update{
			// container1 has both requests and usage
			{
				Name:   metric.KubePodContainerResourceRequests,
				Labels: toCpuResource(container1Info),
				Value:  0.2,
			},
			{
				Name:   metric.ContainerCPUUsageSecondsTotal,
				Labels: maps.Clone(container1Info),
				Value:  startingCPUSeconds + 40.0,
			},
			// container2 only has usage
			{
				Name:   metric.ContainerCPUUsageSecondsTotal,
				Labels: maps.Clone(container2Info),
				Value:  startingCPUSeconds + 30.0,
			},
			// add some additional metrics to test filtering
			{
				Name:   metric.KubeNamespaceLabels,
				Labels: maps.Clone(pod1Info),
				Value:  0,
			},
			{
				Name:   metric.KubePodContainerResourceRequests,
				Labels: toMemoryResource(container1Info),
				Value:  2.5 * 1024.0 * 1024.0 * 1024.0,
			},
		},
	}

	updateSet3 := &metric.UpdateSet{
		Timestamp: time.Date(2026, time.January, 1, 0, 1, 0, 0, time.UTC),
		Updates: []metric.Update{
			// container1 has both requests and usage
			{
				Name:   metric.KubePodContainerResourceRequests,
				Labels: toCpuResource(container1Info),
				Value:  0.2,
			},
			{
				Name:   metric.ContainerCPUUsageSecondsTotal,
				Labels: maps.Clone(container1Info),
				Value:  startingCPUSeconds + 40.0 + 5.0,
			},
			// container2 only has usage
			{
				Name:   metric.ContainerCPUUsageSecondsTotal,
				Labels: maps.Clone(container2Info),
				Value:  startingCPUSeconds + 30.0 + 30.0,
			},
			// add some additional metrics to test filtering
			{
				Name:   metric.KubeNamespaceLabels,
				Labels: maps.Clone(pod1Info),
				Value:  0,
			},
			{
				Name:   metric.KubePodContainerResourceRequests,
				Labels: toMemoryResource(container1Info),
				Value:  2.5 * 1024.0 * 1024.0 * 1024.0,
			},
		},
	}

	scrape := 0
	updater := NewFuncUpdater(func(us *metric.UpdateSet) {
		// first scrape:
		//  - container1: alloc = request
		//  - container2: no metric
		if scrape == 0 {
			assertMetricValue(t, us, metric.ContainerCPUAllocation, "container1", 0.2)
			assertNoMetricExists(t, us, metric.ContainerCPUAllocation, "container2")
		}

		// second scrape
		//  - container1: alloc = 40s/30s = 1.33
		//  - container2: alloc = 30s/30s = 1.0
		if scrape == 1 {
			assertMetricValue(t, us, metric.ContainerCPUAllocation, "container1", 1.33333333)
			assertMetricValue(t, us, metric.ContainerCPUAllocation, "container2", 1.0)
		}

		// third scrape
		//  - container1: alloc = 5.0/30.0s = 0.13, so alloc = request again (0.2)
		//  - container2: alloc = 30s/30s = 1.0
		if scrape == 2 {
			assertMetricValue(t, us, metric.ContainerCPUAllocation, "container1", 0.2)
			assertMetricValue(t, us, metric.ContainerCPUAllocation, "container2", 1.0)
		}

		scrape += 1
	})

	metricSynth := NewMetricSynthesizers(updater, NewContainerCpuAllocationSynthesizer(), NewContainerMemoryAllocationSynthesizer())

	metricSynth.Update(updateSet1)
	metricSynth.Update(updateSet2)
	metricSynth.Update(updateSet3)
}

func TestMetricSynthesizerCPUAllocation_UsageOverflow(t *testing.T) {
	container1Info := map[string]string{
		source.NamespaceLabel: "namespace1",
		source.NodeLabel:      "node1",
		source.InstanceLabel:  "node1",
		source.PodLabel:       "pod1",
		source.UIDLabel:       "pod-uuid1",
		source.ContainerLabel: "container1",
	}

	// start a max uint64 nanoseconds -> seconds
	// since the source metrics use nanoseconds, that's where overflow would occur.
	var startingCPUNanoSeconds uint64 = math.MaxUint64

	const nanosIncrement uint64 = 40 * 1e9

	toSeconds := func(nanos uint64) float64 {
		return float64(nanos) * 1e-9
	}

	updateSet1 := &metric.UpdateSet{
		Timestamp: time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC),
		Updates: []metric.Update{
			// First Update has requests AND 1 usage sample
			{
				Name:   metric.KubePodContainerResourceRequests,
				Labels: toCpuResource(container1Info),
				Value:  0.2,
			},
			{
				Name:   metric.ContainerCPUUsageSecondsTotal,
				Labels: maps.Clone(container1Info),
				Value:  toSeconds(startingCPUNanoSeconds),
			},
		},
	}

	updateSet2 := &metric.UpdateSet{
		Timestamp: time.Date(2026, time.January, 1, 0, 0, 30, 0, time.UTC),
		Updates: []metric.Update{
			// Second Update doesn't have request, and has the second usage sample
			{
				Name:   metric.ContainerCPUUsageSecondsTotal,
				Labels: maps.Clone(container1Info),
				Value:  toSeconds(startingCPUNanoSeconds + nanosIncrement),
			},
		},
	}

	updateSet3 := &metric.UpdateSet{
		Timestamp: time.Date(2026, time.January, 1, 0, 1, 0, 0, time.UTC),
		Updates: []metric.Update{
			{
				Name:   metric.ContainerCPUUsageSecondsTotal,
				Labels: maps.Clone(container1Info),
				Value:  toSeconds(startingCPUNanoSeconds + nanosIncrement + nanosIncrement),
			},
		},
	}

	scrape := 0
	updater := NewFuncUpdater(func(us *metric.UpdateSet) {
		// first scrape:
		//  - container1: alloc = request
		if scrape == 0 {
			assertMetricValue(t, us, metric.ContainerCPUAllocation, "container1", 0.2)
		}

		// second scrape
		//  - container1: alloc = overflow, reset to current sample
		if scrape == 1 {
			assertMetricValue(t, us, metric.ContainerCPUAllocation, "container1", 0.0)
		}

		// third scrape
		//  - container1: alloc = 40.0/30s = 1.33333
		if scrape == 2 {
			assertMetricValue(t, us, metric.ContainerCPUAllocation, "container1", 1.33333333)
		}

		scrape += 1
	})

	metricSynth := NewMetricSynthesizers(updater, NewContainerCpuAllocationSynthesizer(), NewContainerMemoryAllocationSynthesizer())

	metricSynth.Update(updateSet1)
	metricSynth.Update(updateSet2)
	metricSynth.Update(updateSet3)
}

func TestMetricSynthesizerCPUAllocation_UsageCounterReset(t *testing.T) {
	const nanosIncrement uint64 = 40 * 1e9

	container1Info := map[string]string{
		source.NamespaceLabel: "namespace1",
		source.NodeLabel:      "node1",
		source.InstanceLabel:  "node1",
		source.PodLabel:       "pod1",
		source.UIDLabel:       "pod-uuid1",
		source.ContainerLabel: "container1",
	}

	// Starting CPU Total Seconds
	const startingCPUSeconds float64 = 506000.0

	updateSet1 := &metric.UpdateSet{
		Timestamp: time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC),
		Updates: []metric.Update{
			// First Update has requests AND 1 usage sample
			{
				Name:   metric.KubePodContainerResourceRequests,
				Labels: toCpuResource(container1Info),
				Value:  0.2,
			},
			{
				Name:   metric.ContainerCPUUsageSecondsTotal,
				Labels: maps.Clone(container1Info),
				Value:  startingCPUSeconds,
			},
		},
	}

	updateSet2 := &metric.UpdateSet{
		Timestamp: time.Date(2026, time.January, 1, 0, 0, 30, 0, time.UTC),
		Updates: []metric.Update{
			// Second Update doesn't have request, and has the second usage sample
			{
				Name:   metric.ContainerCPUUsageSecondsTotal,
				Labels: maps.Clone(container1Info),
				Value:  startingCPUSeconds - 1000.0,
			},
		},
	}

	updateSet3 := &metric.UpdateSet{
		Timestamp: time.Date(2026, time.January, 1, 0, 1, 0, 0, time.UTC),
		Updates: []metric.Update{
			{
				Name:   metric.ContainerCPUUsageSecondsTotal,
				Labels: maps.Clone(container1Info),
				Value:  (startingCPUSeconds - 1000.0) + 40.0,
			},
		},
	}

	scrape := 0
	updater := NewFuncUpdater(func(us *metric.UpdateSet) {
		// first scrape:
		//  - container1: alloc = request
		if scrape == 0 {
			assertMetricValue(t, us, metric.ContainerCPUAllocation, "container1", 0.2)
		}

		// second scrape
		//  - container1: alloc = (subtract 1000s - usage sample is less than last recorded), reset to 0.0
		if scrape == 1 {
			assertMetricValue(t, us, metric.ContainerCPUAllocation, "container1", 0.0)
		}

		// third scrape
		//  - container1: alloc = 40.0/30s = 1.33333
		if scrape == 2 {
			assertMetricValue(t, us, metric.ContainerCPUAllocation, "container1", 1.33333333)
		}

		scrape += 1
	})

	metricSynth := NewMetricSynthesizers(updater, NewContainerCpuAllocationSynthesizer(), NewContainerMemoryAllocationSynthesizer())

	metricSynth.Update(updateSet1)
	metricSynth.Update(updateSet2)
	metricSynth.Update(updateSet3)
}

func TestMetricSynthesizer_RetainsUsageAcrossSkippedStaleTicks(t *testing.T) {
	c1Info := map[string]string{
		source.NamespaceLabel: "ns1",
		source.NodeLabel:      "node1",
		source.InstanceLabel:  "node1",
		source.PodLabel:       "pod1",
		source.UIDLabel:       "pod-uuid1",
		source.ContainerLabel: "requested",
	}
	c2Info := map[string]string{
		source.NamespaceLabel: "ns1",
		source.NodeLabel:      "node1",
		source.InstanceLabel:  "node1",
		source.PodLabel:       "pod2",
		source.UIDLabel:       "pod-uuid2",
		source.ContainerLabel: "besteffort",
	}
	const miB = 1024.0 * 1024.0
	t0 := time.Date(2026, time.January, 1, 0, 0, 1, 0, time.UTC)

	var lastOut *metric.UpdateSet
	updater := NewFuncUpdater(func(us *metric.UpdateSet) {
		lastOut = us
	})
	cpuSynth := NewContainerCpuAllocationSynthesizer()
	ramSynth := NewContainerMemoryAllocationSynthesizer()
	synth := NewMetricSynthesizers(updater, ramSynth, cpuSynth)

	// Scrape 0 (t=1s): initial requests and fresh kubelet usage samples.
	synth.Update(&metric.UpdateSet{
		Timestamp: t0,
		Updates: []metric.Update{
			{Name: metric.KubePodContainerResourceRequests, Labels: toCpuResource(c1Info), Value: 0.2},
			{Name: metric.KubePodContainerResourceRequests, Labels: toMemoryResource(c1Info), Value: 100 * miB},
			{Name: metric.ContainerCPUUsageSecondsTotal, Labels: maps.Clone(c1Info), Value: 100.0, Timestamp: t0},
			{Name: metric.ContainerMemoryWorkingSetBytes, Labels: maps.Clone(c1Info), Value: 500 * miB, Timestamp: t0},
			{Name: metric.ContainerCPUUsageSecondsTotal, Labels: maps.Clone(c2Info), Value: 10.0, Timestamp: t0},
			{Name: metric.ContainerMemoryWorkingSetBytes, Labels: maps.Clone(c2Info), Value: 200 * miB, Timestamp: t0},
		},
	})
	assertMetricValue(t, lastOut, metric.ContainerCPUAllocation, "requested", 0.2)
	assertMetricValue(t, lastOut, metric.ContainerMemoryAllocationBytes, "requested", 500*miB)
	assertNoMetricExists(t, lastOut, metric.ContainerCPUAllocation, "besteffort")
	assertMetricValue(t, lastOut, metric.ContainerMemoryAllocationBytes, "besteffort", 200*miB)

	// Scrapes 1..11 (t=2s..12s): kubelet .Time is frozen so usage is skipped; only requests arrive.
	// RAM must retain 500 MiB (not drop to 100 MiB) and CPU must preserve its t=1s baseline.
	for i := 1; i <= 11; i++ {
		synth.Update(&metric.UpdateSet{
			Timestamp: t0.Add(time.Duration(i) * time.Second),
			Updates: []metric.Update{
				{Name: metric.KubePodContainerResourceRequests, Labels: toCpuResource(c1Info), Value: 0.2},
				{Name: metric.KubePodContainerResourceRequests, Labels: toMemoryResource(c1Info), Value: 100 * miB},
			},
		})
		assertMetricValue(t, lastOut, metric.ContainerCPUAllocation, "requested", 0.2)
		assertMetricValue(t, lastOut, metric.ContainerMemoryAllocationBytes, "requested", 500*miB)
		assertNoMetricExists(t, lastOut, metric.ContainerCPUAllocation, "besteffort")
		assertNoMetricExists(t, lastOut, metric.ContainerMemoryAllocationBytes, "besteffort")
	}

	// Scrape 12 (t=13s): kubelet refreshes after 12s with +12s CPU (= 1.0 core, not a 12x phantom spike).
	t12 := t0.Add(12 * time.Second)
	synth.Update(&metric.UpdateSet{
		Timestamp: t12,
		Updates: []metric.Update{
			{Name: metric.KubePodContainerResourceRequests, Labels: toCpuResource(c1Info), Value: 0.2},
			{Name: metric.KubePodContainerResourceRequests, Labels: toMemoryResource(c1Info), Value: 100 * miB},
			{Name: metric.ContainerCPUUsageSecondsTotal, Labels: maps.Clone(c1Info), Value: 112.0, Timestamp: t12},
			{Name: metric.ContainerMemoryWorkingSetBytes, Labels: maps.Clone(c1Info), Value: 500 * miB, Timestamp: t12},
			{Name: metric.ContainerCPUUsageSecondsTotal, Labels: maps.Clone(c2Info), Value: 22.0, Timestamp: t12},
			{Name: metric.ContainerMemoryWorkingSetBytes, Labels: maps.Clone(c2Info), Value: 250 * miB, Timestamp: t12},
		},
	})
	assertMetricValue(t, lastOut, metric.ContainerCPUAllocation, "requested", 1.0)
	assertMetricValue(t, lastOut, metric.ContainerMemoryAllocationBytes, "requested", 500*miB)
	assertMetricValue(t, lastOut, metric.ContainerCPUAllocation, "besteffort", 1.0)
	assertMetricValue(t, lastOut, metric.ContainerMemoryAllocationBytes, "besteffort", 250*miB)

	// Scrape 13 (t=14s): next skipped usage poll retains the 1.0 core CPU rate for requested container.
	synth.Update(&metric.UpdateSet{
		Timestamp: t0.Add(13 * time.Second),
		Updates: []metric.Update{
			{Name: metric.KubePodContainerResourceRequests, Labels: toCpuResource(c1Info), Value: 0.2},
			{Name: metric.KubePodContainerResourceRequests, Labels: toMemoryResource(c1Info), Value: 100 * miB},
		},
	})
	assertMetricValue(t, lastOut, metric.ContainerCPUAllocation, "requested", 1.0)
	assertMetricValue(t, lastOut, metric.ContainerMemoryAllocationBytes, "requested", 500*miB)

	// Once besteffort stops reporting, it emits nothing immediately and is evicted after retention expires.
	// Requested's stale usage must also expire at >10m even though Requests continue arriving.
	synth.Update(&metric.UpdateSet{
		Timestamp: t0.Add(12 * time.Minute),
		Updates: []metric.Update{
			{Name: metric.KubePodContainerResourceRequests, Labels: toCpuResource(c1Info), Value: 0.2},
			{Name: metric.KubePodContainerResourceRequests, Labels: toMemoryResource(c1Info), Value: 100 * miB},
		},
	})
	assertNoMetricExists(t, lastOut, metric.ContainerCPUAllocation, "besteffort")
	assertNoMetricExists(t, lastOut, metric.ContainerMemoryAllocationBytes, "besteffort")
	if _, ok := cpuSynth.byPod["pod-uuid2"]; ok {
		t.Fatalf("expected inactive pod-uuid2 to be evicted from CPU synthesizer after retention window")
	}
	if _, ok := ramSynth.byPod["pod-uuid2"]; ok {
		t.Fatalf("expected inactive pod-uuid2 to be evicted from RAM synthesizer after retention window")
	}

	// Next request-only tick for requested after usage expiry must fall back to request (0.2 CPU, 100 MiB RAM).
	synth.Update(&metric.UpdateSet{
		Timestamp: t0.Add(12*time.Minute + time.Second),
		Updates: []metric.Update{
			{Name: metric.KubePodContainerResourceRequests, Labels: toCpuResource(c1Info), Value: 0.2},
			{Name: metric.KubePodContainerResourceRequests, Labels: toMemoryResource(c1Info), Value: 100 * miB},
		},
	})
	assertMetricValue(t, lastOut, metric.ContainerCPUAllocation, "requested", 0.2)
	assertMetricValue(t, lastOut, metric.ContainerMemoryAllocationBytes, "requested", 100*miB)
}
