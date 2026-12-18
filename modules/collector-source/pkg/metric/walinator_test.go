package metric

import (
	"bytes"
	"fmt"
	"reflect"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/exporter"
	"github.com/opencost/opencost/core/pkg/storage"
	"github.com/opencost/opencost/core/pkg/util/timeutil"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric/aggregator"
	"github.com/opencost/opencost/modules/collector-source/pkg/util"
)

const TestActiveMinutesID = "TestActiveMinutes"
const TestAverageID = "TestAverage"
const TestMetric = "test_metric"

func testMetricCollector() MetricStore {
	memStore := NewInMemoryMetricStore()

	memStore.Register(NewMetricCollector(
		TestActiveMinutesID,
		TestMetric,
		[]string{
			"test",
		},
		aggregator.Uptime,
		nil,
	))

	memStore.Register(NewMetricCollector(
		TestAverageID,
		TestMetric,
		[]string{
			"test",
		},
		aggregator.AverageOverTime,
		nil,
	))

	return memStore
}

func TestWalinator_Update(t *testing.T) {
	time2 := time.Now().UTC().Truncate(timeutil.Day)
	time1 := time2.Add(-timeutil.Day)
	store := storage.NewMemoryStorage()
	res1d, _ := util.NewResolution(util.ResolutionConfiguration{
		Interval:  "1d",
		Retention: 3,
	})
	resolutions := []*util.Resolution{
		res1d,
	}
	repo := NewMetricRepository(
		resolutions,
		testMetricCollector,
	)
	wal, _ := NewWalinator(
		"test",
		"test",
		store,
		resolutions,
		repo,
		2,
	)
	inputUpdates1 := []Update{
		{
			Name: TestMetric,
			Labels: map[string]string{
				"test": "test",
			},
			Value:          1,
			AdditionalInfo: nil,
		},
	}

	wal.Update(&UpdateSet{
		Timestamp: time1,
		Updates:   inputUpdates1,
	})

	// check that the repo has a collector
	if len(repo.resolutionStores["1d"].collectors) != 1 {
		t.Error("call to Update did not update repository correctly")
	}
	files, _ := store.List(wal.paths.Dir())
	// check storage
	if len(files) != 1 {
		t.Error("Update did not update storage")
	}
}

func TestWalinator_restore(t *testing.T) {
	time3 := time.Now().UTC().Truncate(timeutil.Day)
	time2 := time3.Add(-12 * time.Hour)
	time1 := time3.Add(-timeutil.Day)
	store := storage.NewMemoryStorage()
	res1d, _ := util.NewResolution(util.ResolutionConfiguration{
		Interval:  "1d",
		Retention: 3,
	})
	resolutions := []*util.Resolution{
		res1d,
	}
	repo := NewMetricRepository(
		resolutions,
		testMetricCollector,
	)
	wal, _ := NewWalinator(
		"test",
		"test",
		store,
		resolutions,
		repo,
		2,
	)
	inputUpdates1 := []Update{
		{
			Name: TestMetric,
			Labels: map[string]string{
				"test": "test",
			},
			Value:          1,
			AdditionalInfo: nil,
		},
	}

	inputUpdates2 := []Update{
		{
			Name: TestMetric,
			Labels: map[string]string{
				"test": "test",
			},
			Value:          2,
			AdditionalInfo: nil,
		},
	}

	inputUpdates3 := []Update{
		{
			Name: TestMetric,
			Labels: map[string]string{
				"test": "test",
			},
			Value:          3,
			AdditionalInfo: nil,
		},
	}

	wal.Update(&UpdateSet{
		Timestamp: time1,
		Updates:   inputUpdates1,
	})
	wal.Update(&UpdateSet{
		Timestamp: time2,
		Updates:   inputUpdates2,
	})
	wal.Update(&UpdateSet{
		Timestamp: time3,
		Updates:   inputUpdates3,
	})

	repo2 := NewMetricRepository(
		resolutions,
		testMetricCollector,
	)

	// replace the repo in the walinator
	wal.updater = repo2

	wal.restore()

	collector1, err := repo.GetCollector("1d", time3)
	if err != nil {
		t.Fatalf("failed to get collector from repo1: %s", err.Error())
	}
	activeMinutesRes1, err := collector1.Query(TestActiveMinutesID)
	if err != nil {
		t.Fatalf("failed to query %s from repo1: %s", TestActiveMinutesID, err.Error())
	}
	averageRes1, err := collector1.Query(TestAverageID)
	if err != nil {
		t.Fatalf("failed to query %s from repo1: %s", TestAverageID, err.Error())
	}

	collector2, err := repo2.GetCollector("1d", time3)
	if err != nil {
		t.Fatalf("failed to get collector from repo2: %s", err.Error())
	}
	activeMinutesRes2, err := collector2.Query(TestActiveMinutesID)
	if err != nil {
		t.Fatalf("failed to query %s from repo2: %s", TestActiveMinutesID, err.Error())
	}
	averageRes2, err := collector2.Query(TestAverageID)
	if err != nil {
		t.Fatalf("failed to query %s from repo2: %s", TestAverageID, err.Error())
	}

	if !reflect.DeepEqual(activeMinutesRes1, activeMinutesRes2) {
		t.Errorf("active minute query results did not match 1: %v, 2: %v", activeMinutesRes1, activeMinutesRes2)
	}
	if !reflect.DeepEqual(averageRes1, averageRes2) {
		t.Errorf("average query results did not match 1: %v, 2: %v", averageRes1, averageRes2)
	}
}

// concurrencyTrackingStorage records the largest number of Read calls in flight at once.
type concurrencyTrackingStorage struct {
	storage.Storage
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
}

func (s *concurrencyTrackingStorage) Read(path string) ([]byte, error) {
	n := s.inFlight.Add(1)
	defer s.inFlight.Add(-1)
	for {
		m := s.maxInFlight.Load()
		if n <= m || s.maxInFlight.CompareAndSwap(m, n) {
			break
		}
	}
	// keep the read open so that reads from concurrent workers overlap
	time.Sleep(5 * time.Millisecond)
	return s.Storage.Read(path)
}

func TestWalinator_restoreWorkers(t *testing.T) {
	const fileCount = 8
	for _, workers := range []int{1, 3} {
		t.Run(fmt.Sprintf("%d workers", workers), func(t *testing.T) {
			start := time.Now().UTC().Truncate(timeutil.Day).Add(-time.Hour)
			res1d, _ := util.NewResolution(util.ResolutionConfiguration{
				Interval:  "1d",
				Retention: 3,
			})
			resolutions := []*util.Resolution{
				res1d,
			}
			store := &concurrencyTrackingStorage{Storage: storage.NewMemoryStorage()}
			repo := NewMetricRepository(
				resolutions,
				testMetricCollector,
			)
			wal, err := NewWalinator(
				"test",
				"test",
				store,
				resolutions,
				repo,
				workers,
			)
			if err != nil {
				t.Fatalf("failed to create walinator: %s", err.Error())
			}

			for i := range fileCount {
				wal.Update(&UpdateSet{
					Timestamp: start.Add(time.Duration(i) * time.Minute),
					Updates: []Update{
						{
							Name: TestMetric,
							Labels: map[string]string{
								"test": "test",
							},
							Value: float64(i),
						},
					},
				})
			}

			repo2 := NewMetricRepository(
				resolutions,
				testMetricCollector,
			)
			wal.updater = repo2
			wal.restore()

			if got := store.maxInFlight.Load(); got > int32(workers) {
				t.Errorf("restore read %d files at once, wanted at most %d", got, workers)
			}

			collector1, err := repo.GetCollector("1d", start)
			if err != nil {
				t.Fatalf("failed to get collector from repo1: %s", err.Error())
			}
			averageRes1, err := collector1.Query(TestAverageID)
			if err != nil {
				t.Fatalf("failed to query %s from repo1: %s", TestAverageID, err.Error())
			}
			collector2, err := repo2.GetCollector("1d", start)
			if err != nil {
				t.Fatalf("failed to get collector from repo2: %s", err.Error())
			}
			averageRes2, err := collector2.Query(TestAverageID)
			if err != nil {
				t.Fatalf("failed to query %s from repo2: %s", TestAverageID, err.Error())
			}
			if !reflect.DeepEqual(averageRes1, averageRes2) {
				t.Errorf("average query results did not match 1: %v, 2: %v", averageRes1, averageRes2)
			}
		})
	}
}

func TestNewWalinator_restoreWorkers(t *testing.T) {
	res1d, _ := util.NewResolution(util.ResolutionConfiguration{
		Interval:  "1d",
		Retention: 3,
	})
	resolutions := []*util.Resolution{
		res1d,
	}
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(0))

	tests := []struct {
		procs   int
		workers int
		want    int
	}{
		// unset or below 1: the CPU limit (GOMAXPROCS), capped at 16
		{procs: 1, workers: 0, want: 1},
		{procs: 2, workers: 0, want: 2},
		{procs: 8, workers: 0, want: 8},
		{procs: 8, workers: -1, want: 8},
		{procs: 16, workers: 0, want: 16},
		{procs: 32, workers: 0, want: 16},
		// set: used as given, including above the cap
		{procs: 2, workers: 6, want: 6},
		{procs: 8, workers: 1, want: 1},
		{procs: 32, workers: 24, want: 24},
	}
	for _, tt := range tests {
		runtime.GOMAXPROCS(tt.procs)
		wal, err := NewWalinator(
			"test",
			"test",
			storage.NewMemoryStorage(),
			resolutions,
			NewMetricRepository(resolutions, testMetricCollector),
			tt.workers,
		)
		if err != nil {
			t.Fatalf("failed to create walinator: %s", err.Error())
		}
		if wal.restoreWorkers != tt.want {
			t.Errorf("GOMAXPROCS %d, restoreWorkers %d: got %d workers, wanted %d", tt.procs, tt.workers, wal.restoreWorkers, tt.want)
		}
	}
}

func TestWalinator_clean(t *testing.T) {
	time3 := time.Now().UTC().Truncate(timeutil.Day)
	time2 := time3.Add(-timeutil.Day)
	time1 := time2.Add(-timeutil.Day)
	store := storage.NewMemoryStorage()
	res1d, _ := util.NewResolution(util.ResolutionConfiguration{
		Interval:  "1d",
		Retention: 2,
	})
	resolutions := []*util.Resolution{
		res1d,
	}
	repo := NewMetricRepository(
		resolutions,
		testMetricCollector,
	)
	wal, _ := NewWalinator(
		"test",
		"test",
		store,
		resolutions,
		repo,
		2,
	)
	inputUpdates1 := []Update{
		{
			Name: TestMetric,
			Labels: map[string]string{
				"test": "test",
			},
			Value:          1,
			AdditionalInfo: nil,
		},
	}

	wal.Update(&UpdateSet{
		Timestamp: time1,
		Updates:   inputUpdates1,
	})
	wal.Update(&UpdateSet{
		Timestamp: time2,
		Updates:   inputUpdates1,
	})
	wal.Update(&UpdateSet{
		Timestamp: time3,
		Updates:   inputUpdates1,
	})

	files, err := wal.getFileInfos()
	if err != nil {
		t.Errorf("failed to retrieve file info: %s", err.Error())
	}
	if len(files) != 3 {
		t.Errorf("incorrect number of files after updates: wanted %d, got %d", 3, len(files))
	}

	wal.clean()

	files, err = wal.getFileInfos()
	if err != nil {
		t.Errorf("failed to retrieve file info: %s", err.Error())
	}
	if len(files) != 2 {
		t.Errorf("incorrect number of files after clean: wanted %d, got %d", 2, len(files))
	}
}

func Test_deserializeUpdateSet(t *testing.T) {

	inputUpdateSet1 := &UpdateSet{
		Updates: []Update{
			{
				Name: TestMetric,
				Labels: map[string]string{
					"test": "test",
				},
				Value:          1,
				AdditionalInfo: nil,
			},
		},
	}

	jsonEncoder := exporter.NewJSONEncoder[UpdateSet]()
	gZipJsonEncoder := exporter.NewGZipEncoder(exporter.NewJSONEncoder[UpdateSet]())

	invalidBytes := []byte("invalid")
	jsonBytes1, _ := jsonEncoder.Encode(inputUpdateSet1)
	gZipJsonBytes1, _ := gZipJsonEncoder.Encode(inputUpdateSet1)

	tests := map[string]struct {
		ext     string
		b       []byte
		want    *UpdateSet
		wantErr bool
	}{
		"json with invalid": {
			ext:     "json",
			b:       invalidBytes,
			want:    nil,
			wantErr: true,
		},
		"json with json": {
			ext:     "json",
			b:       jsonBytes1,
			want:    inputUpdateSet1,
			wantErr: false,
		},
		"json with gzipjson": {
			ext:     "json",
			b:       gZipJsonBytes1,
			want:    nil,
			wantErr: true,
		},
		"json.gz with invalid": {
			ext:     "json.gz",
			b:       invalidBytes,
			want:    nil,
			wantErr: true,
		},
		"json.gz with json": {
			ext:     "json.gz",
			b:       jsonBytes1,
			want:    nil,
			wantErr: true,
		},
		"json.gz with gzipjson": {
			ext:     "json.gz",
			b:       gZipJsonBytes1,
			want:    inputUpdateSet1,
			wantErr: false,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := deserializeUpdateSet(tt.ext, tt.b)
			if (err != nil) != tt.wantErr {
				t.Errorf("deserializeUpdateSet() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("deserializeUpdateSet() got = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestUpdateBinarySerializationIgnoresTimestamp(t *testing.T) {
	batchTime := time.Date(2026, time.January, 1, 10, 0, 5, 0, time.UTC)
	sampleTime := time.Date(2026, time.January, 1, 10, 0, 0, 0, time.UTC)

	withTimestamp := &UpdateSet{
		Timestamp: batchTime,
		Updates: []Update{
			{
				Name:           TestMetric,
				Labels:         map[string]string{"container": "app"},
				Value:          42,
				AdditionalInfo: map[string]string{"node": "node-1"},
				Timestamp:      sampleTime,
			},
		},
	}

	withoutTimestamp := &UpdateSet{
		Timestamp: batchTime,
		Updates: []Update{
			{
				Name:           TestMetric,
				Labels:         map[string]string{"container": "app"},
				Value:          42,
				AdditionalInfo: map[string]string{"node": "node-1"},
			},
		},
	}

	gotBytes, err := withTimestamp.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary failed: %v", err)
	}
	wantBytes, err := withoutTimestamp.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary baseline failed: %v", err)
	}
	if !bytes.Equal(gotBytes, wantBytes) {
		t.Fatalf("binary encoding changed when Update.Timestamp was set")
	}
	// Decodes gotBytes back via UnmarshalBinary and verifies it matches withoutTimestamp cleanly.
	var decoded UpdateSet
	if err := decoded.UnmarshalBinary(gotBytes); err != nil {
		t.Fatalf("UnmarshalBinary failed: %v", err)
	}
	if !reflect.DeepEqual(&decoded, withoutTimestamp) {
		t.Fatalf("decoded UpdateSet = %+v, want %+v", &decoded, withoutTimestamp)
	}
	// Checks EffectiveTimestamp(batchTime) returns sampleTime when live in memory, and falls back to batchTime after WAL disk restore.
	if got := withTimestamp.Updates[0].EffectiveTimestamp(batchTime); !got.Equal(sampleTime) {
		t.Errorf("EffectiveTimestamp with sample time = %v, want %v", got, sampleTime)
	}
	if got := decoded.Updates[0].EffectiveTimestamp(batchTime); !got.Equal(batchTime) {
		t.Errorf("EffectiveTimestamp after WAL restore = %v, want %v", got, batchTime)
	}
}

type recordingMetricStore struct {
	MetricStore
	timestamps []time.Time
}

func (r *recordingMetricStore) Update(
	metricName string,
	labels map[string]string,
	value float64,
	timestamp time.Time,
	additionalInfo map[string]string,
) {
	r.timestamps = append(r.timestamps, timestamp)
	r.MetricStore.Update(metricName, labels, value, timestamp, additionalInfo)
}

func TestMetricRepository_UpdateUsesEffectiveTimestamp(t *testing.T) {
	res10m, err := util.NewResolution(util.ResolutionConfiguration{
		Interval:  "10m",
		Retention: 3,
	})
	if err != nil {
		t.Fatalf("NewResolution: %v", err)
	}

	var stores []*recordingMetricStore
	repo := NewMetricRepository([]*util.Resolution{res10m}, func() MetricStore {
		s := &recordingMetricStore{MetricStore: NewInMemoryMetricStore()}
		stores = append(stores, s)
		return s
	})

	boundary := res10m.Current()
	prevSeedTime := boundary.Add(-9 * time.Minute)
	sampleTime := boundary.Add(-2 * time.Second)
	expiredTime := res10m.Limit().Add(-1 * time.Second)

	repo.Update(&UpdateSet{
		Timestamp: prevSeedTime,
		Updates: []Update{
			{Name: TestMetric, Labels: map[string]string{"container": "app"}, Value: 1},
		},
	})

	repo.Update(&UpdateSet{
		Timestamp: boundary,
		Updates: []Update{
			{Name: TestMetric, Labels: map[string]string{"container": "app"}, Value: 2, Timestamp: sampleTime},
			{Name: TestMetric, Labels: map[string]string{"container": "app"}, Value: 3},
			{Name: TestMetric, Labels: map[string]string{"container": "app"}, Value: 4, Timestamp: expiredTime},
		},
	})

	if len(stores) != 2 {
		t.Fatalf("expected 2 resolution stores (prev and current), got %d", len(stores))
	}

	// Delayed sampleTime (10:09:58) must land only in prevCollector; boundary applies to both; expiredTime is dropped.
	wantPrev := []time.Time{prevSeedTime, sampleTime, boundary}
	if !reflect.DeepEqual(stores[0].timestamps, wantPrev) {
		t.Errorf("prevCollector timestamps = %v, want %v", stores[0].timestamps, wantPrev)
	}

	wantCurr := []time.Time{boundary}
	if !reflect.DeepEqual(stores[1].timestamps, wantCurr) {
		t.Errorf("collector timestamps = %v, want %v", stores[1].timestamps, wantCurr)
	}
}

func TestMetricRepository_CrossBoundaryCountersAndPostWALReplay(t *testing.T) {
	res10m, err := util.NewResolution(util.ResolutionConfiguration{
		Interval:  "10m",
		Retention: 3,
	})
	if err != nil {
		t.Fatalf("NewResolution: %v", err)
	}

	const (
		netID = MetricCollectorID("NetTest")
		cpuID = MetricCollectorID("CPUMaxTest")
		ramID = MetricCollectorID("RAMAvgTest")
	)

	repo := NewMetricRepository([]*util.Resolution{res10m}, func() MetricStore {
		s := NewInMemoryMetricStore()
		_ = s.Register(NewMetricCollector(netID, ContainerNetworkReceiveBytesTotal, []string{"pod"}, aggregator.Increase, nil))
		_ = s.Register(NewMetricCollector(cpuID, ContainerCPUUsageSecondsTotal, []string{"pod", "container"}, aggregator.IRateMax, nil))
		_ = s.Register(NewMetricCollector(ramID, ContainerMemoryWorkingSetBytes, []string{"pod", "container"}, aggregator.AverageOverTime, nil))
		return s
	})

	boundary := res10m.Current()
	tBefore := boundary.Add(-5 * time.Second) // 09:59:55 in previous bucket
	tAfter := boundary.Add(25 * time.Second)  // 10:00:25 in current bucket
	tNext := boundary.Add(40 * time.Second)   // 10:00:40 in current bucket

	netLabels := map[string]string{"pod": "pod-1"}
	containerLabels := map[string]string{"pod": "pod-1", "container": "app"}

	// Batch 1 (before boundary, 09:59:55): multi-NIC net (40+60=100), CPU=500s, RAM=1000.
	repo.Update(&UpdateSet{
		Timestamp: tBefore,
		Updates: []Update{
			{Name: ContainerNetworkReceiveBytesTotal, Labels: netLabels, Value: 40, Timestamp: tBefore},
			{Name: ContainerNetworkReceiveBytesTotal, Labels: netLabels, Value: 60, Timestamp: tBefore},
			{Name: ContainerCPUUsageSecondsTotal, Labels: containerLabels, Value: 500, Timestamp: tBefore},
			{Name: ContainerMemoryWorkingSetBytes, Labels: containerLabels, Value: 1000, Timestamp: tBefore},
		},
	})

	// Batch 2 (simulated WAL restore at 10:00:25 with Update.Timestamp zero): multi-NIC net (100+150=250), CPU=530s, RAM=2000.
	repo.Update(&UpdateSet{
		Timestamp: tAfter,
		Updates: []Update{
			{Name: ContainerNetworkReceiveBytesTotal, Labels: netLabels, Value: 100},
			{Name: ContainerNetworkReceiveBytesTotal, Labels: netLabels, Value: 150},
			{Name: ContainerCPUUsageSecondsTotal, Labels: containerLabels, Value: 530},
			{Name: ContainerMemoryWorkingSetBytes, Labels: containerLabels, Value: 2000},
		},
	})

	// Batch 3 (empty scraper cache after restart re-emits cached sample with explicit Timestamp == tAfter).
	// Must be skipped completely so counters do not double.
	repo.Update(&UpdateSet{
		Timestamp: tAfter.Add(1 * time.Second),
		Updates: []Update{
			{Name: ContainerNetworkReceiveBytesTotal, Labels: netLabels, Value: 100, Timestamp: tAfter},
			{Name: ContainerNetworkReceiveBytesTotal, Labels: netLabels, Value: 150, Timestamp: tAfter},
			{Name: ContainerCPUUsageSecondsTotal, Labels: containerLabels, Value: 530, Timestamp: tAfter},
			{Name: ContainerMemoryWorkingSetBytes, Labels: containerLabels, Value: 2000, Timestamp: tAfter},
		},
	})

	// Batch 4 (next live refresh at 10:00:40): net (120+180=300, +50), CPU=545s (+15s/15s=1.0), RAM=2000.
	repo.Update(&UpdateSet{
		Timestamp: tNext,
		Updates: []Update{
			{Name: ContainerNetworkReceiveBytesTotal, Labels: netLabels, Value: 120, Timestamp: tNext},
			{Name: ContainerNetworkReceiveBytesTotal, Labels: netLabels, Value: 180, Timestamp: tNext},
			{Name: ContainerCPUUsageSecondsTotal, Labels: containerLabels, Value: 545, Timestamp: tNext},
			{Name: ContainerMemoryWorkingSetBytes, Labels: containerLabels, Value: 2000, Timestamp: tNext},
		},
	})

	currStore, err := repo.GetCollector("10m", boundary)
	if err != nil {
		t.Fatalf("GetCollector: %v", err)
	}

	netRes, err := currStore.Query(netID)
	if err != nil || len(netRes) != 1 || len(netRes[0].Values) != 1 {
		t.Fatalf("unexpected netRes: %+v, err=%v", netRes, err)
	}
	// Baseline carried from 09:59:55 (100) -> 250 (+150) -> 300 (+50) = 200; duplicate tAfter ignored.
	if got := netRes[0].Values[0].Value; got != 200 {
		t.Errorf("NetTest = %v, want 200 (100 baseline + 250 + 300, no loss or doubling)", got)
	}

	cpuRes, err := currStore.Query(cpuID)
	if err != nil || len(cpuRes) != 1 || len(cpuRes[0].Values) != 1 {
		t.Fatalf("unexpected cpuRes: %+v, err=%v", cpuRes, err)
	}
	if got := cpuRes[0].Values[0].Value; got != 1.0 {
		t.Errorf("CPUMaxTest = %v, want 1.0", got)
	}

	ramRes, err := currStore.Query(ramID)
	if err != nil || len(ramRes) != 1 || len(ramRes[0].Values) != 1 {
		t.Fatalf("unexpected ramRes: %+v, err=%v", ramRes, err)
	}
	// Gauge must NOT carry 1000 from previous bucket 09:59:55 or double-count cached tAfter.
	if got := ramRes[0].Values[0].Value; got != 2000 {
		t.Errorf("RAMAvgTest = %v, want 2000 (gauge must stay isolated to current window)", got)
	}
}
