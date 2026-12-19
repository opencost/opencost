package collector

import (
	"maps"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/util/timeutil"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
	"github.com/opencost/opencost/modules/collector-source/pkg/util"
)

func Test_repoStoreProvider_getStoreKeys(t *testing.T) {
	defaultResConfigs := []util.ResolutionConfiguration{
		{
			Interval: "10m",
		},
		{
			Interval: "1h",
		},
		{
			Interval: "1d",
		},
	}

	tests := map[string]struct {
		configs    []util.ResolutionConfiguration
		start      time.Time
		end        time.Time
		intevalKey string
		startKey   time.Time
	}{
		"10m": {
			configs:    defaultResConfigs,
			start:      time.Date(2025, time.May, 3, 0, 0, 0, 0, time.UTC),
			end:        time.Date(2025, time.May, 3, 0, 10, 0, 0, time.UTC),
			intevalKey: "10m",
			startKey:   time.Date(2025, time.May, 3, 0, 0, 0, 0, time.UTC),
		},
		"1h": {
			configs:    defaultResConfigs,
			start:      time.Date(2025, time.May, 3, 0, 0, 0, 0, time.UTC),
			end:        time.Date(2025, time.May, 3, 1, 0, 0, 0, time.UTC),
			intevalKey: "1h",
			startKey:   time.Date(2025, time.May, 3, 0, 0, 0, 0, time.UTC),
		},
		"1d": {
			configs:    defaultResConfigs,
			start:      time.Date(2025, time.May, 3, 0, 0, 0, 0, time.UTC),
			end:        time.Date(2025, time.May, 4, 0, 10, 0, 0, time.UTC),
			intevalKey: "1d",
			startKey:   time.Date(2025, time.May, 3, 0, 0, 0, 0, time.UTC),
		},
		"2m": {
			configs:    defaultResConfigs,
			start:      time.Date(2025, time.May, 3, 0, 0, 0, 0, time.UTC),
			end:        time.Date(2025, time.May, 3, 0, 2, 0, 0, time.UTC),
			intevalKey: "10m",
			startKey:   time.Date(2025, time.May, 3, 0, 0, 0, 0, time.UTC),
		},
		"2m offset": {
			configs:    defaultResConfigs,
			start:      time.Date(2025, time.May, 3, 0, 9, 0, 0, time.UTC),
			end:        time.Date(2025, time.May, 3, 0, 11, 0, 0, time.UTC),
			intevalKey: "10m",
			startKey:   time.Date(2025, time.May, 3, 0, 0, 0, 0, time.UTC),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			r := newRepoStoreProvider(nil, tt.configs)
			intevalKey, startKey := r.getStoreKeys(tt.start, tt.end)
			if intevalKey != tt.intevalKey {
				t.Errorf("getStoreKeys() got = %v, want %v", intevalKey, tt.intevalKey)
			}
			if !reflect.DeepEqual(startKey, tt.startKey) {
				t.Errorf("getStoreKeys() got1 = %v, want %v", startKey, tt.startKey)
			}
		})
	}
}

// A Collector allocation query for a 12-hour step read only the hour at the start of the step, so the two halves of a
// day did not add up to the day, and a 24-hour window that did not start at midnight read the whole UTC day it started
// in. Each window that whole blocks can tile must cover exactly its own time, and the halves must reconcile with the
// daily totals.
func TestCollectorMetricsQuerier_WindowsSpanningSeveralBlocks(t *testing.T) {
	const (
		cpuRequestCores   = 0.5
		cpuUsageCores     = 0.25
		egressBytesPerMin = 64 * 1024
		scrapeInterval    = 5 * time.Minute
	)

	config := NewOpenCostCollectorConfigFromEnv("cluster-uid")
	var resolutions []*util.Resolution
	for _, resConf := range config.Resolutions {
		resolution, err := util.NewResolution(resConf)
		if err != nil {
			t.Fatalf("NewResolution(%v): %s", resConf, err)
		}
		resolutions = append(resolutions, resolution)
	}
	repo := metric.NewMetricRepository(resolutions, NewOpenCostMetricStore)
	querier := newCollectorMetricsQuerier(repo, config.Resolutions)

	// Yesterday is the latest whole UTC day, and the hourly blocks of every part of it are still retained. History
	// runs to noon today so that a 24-hour window can end at noon.
	yesterday := time.Now().UTC().Truncate(timeutil.Day).Add(-timeutil.Day)
	historyStart := yesterday.Add(-timeutil.Day)
	historyEnd := yesterday.Add(timeutil.Day + 12*time.Hour)

	podLabels := map[string]string{
		source.NamespaceLabel: "default",
		source.PodLabel:       "web-0",
		source.UIDLabel:       "1f0c6f5e-8d0b-4f53-9a53-2f6e1c3b7a10",
		source.ContainerLabel: "web",
		source.NodeLabel:      "node-1",
		source.InstanceLabel:  "node-1",
	}
	cpuRequestLabels := maps.Clone(podLabels)
	cpuRequestLabels[source.ResourceLabel] = "cpu"
	cpuRequestLabels[source.UnitLabel] = "core"
	egressLabels := map[string]string{
		source.UIDLabel:        podLabels[source.UIDLabel],
		source.ServiceLabel:    "web",
		source.InternetLabel:   "true",
		source.SameRegionLabel: "false",
		source.SameZoneLabel:   "false",
		source.NatGatewayLabel: "false",
	}

	for ts := historyStart; !ts.After(historyEnd); ts = ts.Add(scrapeInterval) {
		elapsed := ts.Sub(historyStart)
		repo.Update(&metric.UpdateSet{
			Timestamp: ts,
			Updates: []metric.Update{
				{Name: metric.KubePodContainerStatusRunning, Labels: podLabels, Value: 1},
				{Name: metric.KubePodContainerResourceRequests, Labels: cpuRequestLabels, Value: cpuRequestCores},
				{Name: metric.ContainerCPUUsageSecondsTotal, Labels: podLabels, Value: cpuUsageCores * elapsed.Seconds()},
				{Name: metric.KubecostPodNetworkEgressBytesTotal, Labels: egressLabels, Value: egressBytesPerMin * elapsed.Minutes()},
			},
		})
	}

	type usage struct {
		runningHours      float64
		cpuRequestedHours float64
		cpuUsedHours      float64
		egressBytes       float64
	}

	query := func(t *testing.T, start, end time.Time) usage {
		t.Helper()
		pods, err := querier.QueryPods(start, end).Await()
		if err != nil || len(pods) != 1 || len(pods[0].Data) != 2 {
			t.Fatalf("QueryPods(%s, %s) = %v, %v; want one pod with a start and an end", start, end, pods, err)
		}
		requests, err := querier.QueryCPURequests(start, end).Await()
		if err != nil || len(requests) != 1 || len(requests[0].Data) != 1 {
			t.Fatalf("QueryCPURequests(%s, %s) = %v, %v; want one container", start, end, requests, err)
		}
		cpuUsage, err := querier.QueryCPUUsageAvg(start, end).Await()
		if err != nil || len(cpuUsage) != 1 || len(cpuUsage[0].Data) != 1 {
			t.Fatalf("QueryCPUUsageAvg(%s, %s) = %v, %v; want one container", start, end, cpuUsage, err)
		}
		egress, err := querier.QueryPodNetworkEgressBytes(start, end).Await()
		if err != nil || len(egress) != 1 {
			t.Fatalf("QueryPodNetworkEgressBytes(%s, %s) = %v, %v; want one pod", start, end, egress, err)
		}

		podStart, podEnd := pods[0].Data[0].Timestamp, pods[0].Data[1].Timestamp
		if podStart != float64(start.Unix()) || podEnd != float64(end.Unix()) {
			t.Errorf("QueryPods(%s, %s) ran the pod from %s to %s; want the window, which it ran throughout",
				start, end, time.Unix(int64(podStart), 0).UTC(), time.Unix(int64(podEnd), 0).UTC())
		}

		runningHours := (podEnd - podStart) / time.Hour.Seconds()
		return usage{
			runningHours:      runningHours,
			cpuRequestedHours: requests[0].Data[0].Value * runningHours,
			cpuUsedHours:      cpuUsage[0].Data[0].Value * runningHours,
			egressBytes:       egress[0].Value,
		}
	}

	tests := map[string]struct {
		start time.Time
		end   time.Time
		hours float64
	}{
		"first half of a day": {
			start: yesterday,
			end:   yesterday.Add(12 * time.Hour),
			hours: 12,
		},
		"second half of a day": {
			start: yesterday.Add(12 * time.Hour),
			end:   yesterday.Add(timeutil.Day),
			hours: 12,
		},
		"whole day": {
			start: yesterday,
			end:   yesterday.Add(timeutil.Day),
			hours: 24,
		},
		"two days": {
			start: historyStart,
			end:   yesterday.Add(timeutil.Day),
			hours: 48,
		},
		"a day ending at noon": {
			start: yesterday.Add(12 * time.Hour),
			end:   yesterday.Add(timeutil.Day + 12*time.Hour),
			hours: 24,
		},
	}

	got := map[string]usage{}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			want := usage{
				runningHours:      tt.hours,
				cpuRequestedHours: cpuRequestCores * tt.hours,
				cpuUsedHours:      cpuUsageCores * tt.hours,
				egressBytes:       egressBytesPerMin * 60 * tt.hours,
			}
			got[name] = query(t, tt.start, tt.end)
			if !usageNear(got[name], want) {
				t.Errorf("usage for %s - %s = %+v, want %+v", tt.start, tt.end, got[name], want)
			}
		})
	}

	first, second, day := got["first half of a day"], got["second half of a day"], got["whole day"]
	halves := usage{
		runningHours:      first.runningHours + second.runningHours,
		cpuRequestedHours: first.cpuRequestedHours + second.cpuRequestedHours,
		cpuUsedHours:      first.cpuUsedHours + second.cpuUsedHours,
		egressBytes:       first.egressBytes + second.egressBytes,
	}
	if !usageNear(halves, day) {
		t.Errorf("the two halves of the day add up to %+v, but the whole day is %+v", halves, day)
	}
}

// The shipped resolutions divide one another, but the provider accepts any. With 3-hour and 2-hour blocks, taking the
// 3-hour block at midnight leaves an hour that no block covers, while two 2-hour blocks cover midnight to 04:00
// exactly, so the query must use them rather than fall back to the 3-hour block alone.
func TestCollectorMetricsQuerier_WindowTiledOnlyByShorterBlocks(t *testing.T) {
	resConfs := []util.ResolutionConfiguration{{Interval: "3h", Retention: 48}, {Interval: "2h", Retention: 48}}
	var resolutions []*util.Resolution
	for _, resConf := range resConfs {
		resolution, err := util.NewResolution(resConf)
		if err != nil {
			t.Fatalf("NewResolution(%v): %s", resConf, err)
		}
		resolutions = append(resolutions, resolution)
	}
	repo := metric.NewMetricRepository(resolutions, NewOpenCostMetricStore)
	querier := newCollectorMetricsQuerier(repo, resConfs)

	// Every block of yesterday is retained at both resolutions.
	yesterday := time.Now().UTC().Truncate(timeutil.Day).Add(-timeutil.Day)
	start, end := yesterday, yesterday.Add(4*time.Hour)
	podLabels := map[string]string{
		source.NamespaceLabel: "default",
		source.PodLabel:       "web-0",
		source.UIDLabel:       "1f0c6f5e-8d0b-4f53-9a53-2f6e1c3b7a10",
		source.ContainerLabel: "web",
		source.NodeLabel:      "node-1",
		source.InstanceLabel:  "node-1",
	}
	for ts := start; !ts.After(yesterday.Add(6 * time.Hour)); ts = ts.Add(5 * time.Minute) {
		repo.Update(&metric.UpdateSet{
			Timestamp: ts,
			Updates:   []metric.Update{{Name: metric.KubePodContainerStatusRunning, Labels: podLabels, Value: 1}},
		})
	}

	pods, err := querier.QueryPods(start, end).Await()
	if err != nil || len(pods) != 1 || len(pods[0].Data) != 2 {
		t.Fatalf("QueryPods(%s, %s) = %v, %v; want one pod with a start and an end", start, end, pods, err)
	}
	podStart := time.Unix(int64(pods[0].Data[0].Timestamp), 0).UTC()
	podEnd := time.Unix(int64(pods[0].Data[1].Timestamp), 0).UTC()
	if !podStart.Equal(start) || !podEnd.Equal(end) {
		t.Errorf("QueryPods(%s, %s) ran the pod from %s to %s; want the window, which it ran throughout",
			start, end, podStart, podEnd)
	}
}

// A query window can end far in the future, as an explicit /assets window can. No block past the latest stored one
// holds data, so the query must return what is stored without searching the blocks of the years in between.
func TestCollectorMetricsQuerier_WindowEndingFarInTheFuture(t *testing.T) {
	config := NewOpenCostCollectorConfigFromEnv("cluster-uid")
	var resolutions []*util.Resolution
	for _, resConf := range config.Resolutions {
		resolution, err := util.NewResolution(resConf)
		if err != nil {
			t.Fatalf("NewResolution(%v): %s", resConf, err)
		}
		resolutions = append(resolutions, resolution)
	}
	repo := metric.NewMetricRepository(resolutions, NewOpenCostMetricStore)
	querier := newCollectorMetricsQuerier(repo, config.Resolutions)

	yesterday := time.Now().UTC().Truncate(timeutil.Day).Add(-timeutil.Day)
	today := yesterday.Add(timeutil.Day)
	podLabels := map[string]string{
		source.NamespaceLabel: "default",
		source.PodLabel:       "web-0",
		source.UIDLabel:       "1f0c6f5e-8d0b-4f53-9a53-2f6e1c3b7a10",
		source.ContainerLabel: "web",
		source.NodeLabel:      "node-1",
		source.InstanceLabel:  "node-1",
	}
	for ts := yesterday; !ts.After(today); ts = ts.Add(5 * time.Minute) {
		repo.Update(&metric.UpdateSet{
			Timestamp: ts,
			Updates:   []metric.Update{{Name: metric.KubePodContainerStatusRunning, Labels: podLabels, Value: 1}},
		})
	}

	end := time.Date(9999, time.December, 31, 0, 0, 0, 0, time.UTC)
	pods, err := querier.QueryPods(yesterday, end).Await()
	if err != nil || len(pods) != 1 || len(pods[0].Data) != 2 {
		t.Fatalf("QueryPods(%s, %s) = %v, %v; want one pod with a start and an end", yesterday, end, pods, err)
	}
	podStart := time.Unix(int64(pods[0].Data[0].Timestamp), 0).UTC()
	podEnd := time.Unix(int64(pods[0].Data[1].Timestamp), 0).UTC()
	if !podStart.Equal(yesterday) || !podEnd.Equal(today) {
		t.Errorf("QueryPods(%s, %s) ran the pod from %s to %s; want its samples, from %s to %s",
			yesterday, end, podStart, podEnd, yesterday, today)
	}
}

// Stored data can end on a boundary of one resolution that the other cannot reach. With 5-hour and 3-hour blocks and
// history to 8 hours past a boundary they share, the latest stored block ends at +10h. A query from +6h to +12h is
// still covered by two 3-hour blocks, so it must use them rather than fall back to the 5-hour block from +5h.
func TestCollectorMetricsQuerier_WindowPastStoredDataOnAnotherBoundary(t *testing.T) {
	resConfs := []util.ResolutionConfiguration{{Interval: "5h", Retention: 48}, {Interval: "3h", Retention: 48}}
	var resolutions []*util.Resolution
	for _, resConf := range resConfs {
		resolution, err := util.NewResolution(resConf)
		if err != nil {
			t.Fatalf("NewResolution(%v): %s", resConf, err)
		}
		resolutions = append(resolutions, resolution)
	}
	repo := metric.NewMetricRepository(resolutions, NewOpenCostMetricStore)
	querier := newCollectorMetricsQuerier(repo, resConfs)

	// Both intervals divide 15 hours, and every block from two days ago on is retained at both resolutions.
	shared := time.Now().UTC().Add(-48 * time.Hour).Truncate(15 * time.Hour)
	podLabels := map[string]string{
		source.NamespaceLabel: "default",
		source.PodLabel:       "web-0",
		source.UIDLabel:       "1f0c6f5e-8d0b-4f53-9a53-2f6e1c3b7a10",
		source.ContainerLabel: "web",
		source.NodeLabel:      "node-1",
		source.InstanceLabel:  "node-1",
	}
	for ts := shared; !ts.After(shared.Add(8 * time.Hour)); ts = ts.Add(5 * time.Minute) {
		repo.Update(&metric.UpdateSet{
			Timestamp: ts,
			Updates:   []metric.Update{{Name: metric.KubePodContainerStatusRunning, Labels: podLabels, Value: 1}},
		})
	}

	start, end := shared.Add(6*time.Hour), shared.Add(12*time.Hour)
	pods, err := querier.QueryPods(start, end).Await()
	if err != nil || len(pods) != 1 || len(pods[0].Data) != 2 {
		t.Fatalf("QueryPods(%s, %s) = %v, %v; want one pod with a start and an end", start, end, pods, err)
	}
	podStart := time.Unix(int64(pods[0].Data[0].Timestamp), 0).UTC()
	podEnd := time.Unix(int64(pods[0].Data[1].Timestamp), 0).UTC()
	if wantEnd := shared.Add(8 * time.Hour); !podStart.Equal(start) || !podEnd.Equal(wantEnd) {
		t.Errorf("QueryPods(%s, %s) ran the pod from %s to %s; want its samples in the window, from %s to %s",
			start, end, podStart, podEnd, start, wantEnd)
	}
}

func usageNear[T any](got, want T) bool {
	gotValue, wantValue := reflect.ValueOf(got), reflect.ValueOf(want)
	for i := range gotValue.NumField() {
		// Written so that a NaN field, which compares false with any tolerance, is not near.
		if !(math.Abs(gotValue.Field(i).Float()-wantValue.Field(i).Float()) <= 1e-6) {
			return false
		}
	}
	return true
}
