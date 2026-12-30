package metric

import (
	"fmt"
	"reflect"
	"runtime"
	"slices"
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

func TestWalinator_restorePodResourcesReserved(t *testing.T) {
	running := func(pod string) Update {
		return Update{Name: KubePodContainerStatusRunning, Labels: map[string]string{"pod": pod, "container": "main"}}
	}
	reserved := func(pod string) Update {
		return Update{Name: PodResourcesReserved, Labels: map[string]string{"pod": pod}}
	}
	tests := []struct {
		name    string
		legacy  bool
		updates []Update
		want    []string
	}{
		{name: "saved before the metric existed", legacy: true, updates: []Update{running("a"), running("b")}, want: []string{"a", "b"}},
		{name: "saved with the metric", updates: []Update{reserved("a"), running("b")}, want: []string{"a"}},
		{name: "saved with only a finished pod", updates: []Update{running("a")}, want: nil},
		{name: "no pods", updates: []Update{{Name: TestMetric}}, want: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res1d, _ := util.NewResolution(util.ResolutionConfiguration{Interval: "1d", Retention: 3})
			resolutions := []*util.Resolution{res1d}
			newRepo := func() *MetricRepository {
				return NewMetricRepository(resolutions, func() MetricStore {
					store := NewInMemoryMetricStore()
					store.Register(NewMetricCollector(TestActiveMinutesID, PodResourcesReserved, []string{"pod"}, aggregator.Uptime, nil))
					return store
				})
			}
			wal, err := NewWalinator("test", "test", storage.NewMemoryStorage(), resolutions, newRepo(), 1)
			if err != nil {
				t.Fatalf("failed to create walinator: %s", err)
			}
			timestamp := time.Now().UTC().Truncate(timeutil.Day)
			updateSet := &UpdateSet{Timestamp: timestamp, Updates: tt.updates}
			if tt.legacy {
				err = wal.exporter.Export(timestamp, updateSet)
				if err != nil {
					t.Fatalf("failed to save update set: %s", err)
				}
			} else {
				wal.Update(updateSet)
			}

			restored := newRepo()
			wal.updater = restored
			wal.restore()

			collector, err := restored.GetCollector("1d", timestamp)
			if err != nil {
				t.Fatalf("failed to get collector: %s", err)
			}
			results, err := collector.Query(TestActiveMinutesID)
			if err != nil {
				t.Fatalf("failed to query: %s", err)
			}
			var got []string
			for _, result := range results {
				got = append(got, result.MetricLabels["pod"])
			}
			slices.Sort(got)
			if !slices.Equal(got, tt.want) {
				t.Errorf("pods with active time = %v, want %v", got, tt.want)
			}
		})
	}
}
