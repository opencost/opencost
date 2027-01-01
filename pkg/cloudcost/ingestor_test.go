package cloudcost

import (
	"sync"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/util/timeutil"
	"github.com/opencost/opencost/pkg/cloud"
)

type fakeIntegration struct{}

func (fakeIntegration) GetCloudCost(start, end time.Time) (*opencost.CloudCostSetRange, error) {
	return opencost.NewCloudCostSetRange(start, end, opencost.AccumulateOptionDay, "test")
}
func (fakeIntegration) GetStatus() cloud.ConnectionStatus     { return cloud.InitialStatus }
func (fakeIntegration) RefreshStatus() cloud.ConnectionStatus { return cloud.InitialStatus }

// TestIngestor_Status_ConcurrentWithCoverageWrite guards against a data race on
// the coverage window: Status() read it without holding coverageLock while the
// build loop reassigns it under the lock. Run with -race to detect it.
func TestIngestor_Status_ConcurrentWithCoverageWrite(t *testing.T) {
	now := time.Now().UTC()
	ing := &ingestor{
		integration: fakeIntegration{},
		coverage:    opencost.NewClosedWindow(now, now.Add(time.Hour)),
	}

	window := opencost.NewClosedWindow(now, now.Add(2*time.Hour))

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 2000; i++ {
			ing.expandCoverage(window)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 2000; i++ {
			_ = ing.Status()
		}
	}()
	wg.Wait()
}

// TestIngestor_Status_ConcurrentWithRun guards against a data race on lastRun
// and runs between the background run() loop and concurrent Status() readers.
// Run with -race to detect regressions.
func TestIngestor_Status_ConcurrentWithRun(t *testing.T) {
	now := time.Now().UTC()
	midnight := opencost.RoundForward(now, timeutil.Day)
	ing := &ingestor{
		key:         "test",
		integration: fakeIntegration{},
		repo:        NewMemoryRepository(),
		config: IngestorConfig{
			MonthToDateRunInterval: 6,
			RefreshRate:            time.Millisecond,
			Resolution:             timeutil.Day,
			Duration:               timeutil.Day,
			QueryWindow:            timeutil.Day,
			RunWindow:              timeutil.Day,
		},
		creationTime: now,
		lastRun:      now,
		coverage:     opencost.NewClosedWindow(midnight, midnight),
	}

	ing.Start(false)
	defer ing.Stop()

	deadline := time.Now().Add(5 * time.Second)
	var status IngestorStatus
	for time.Now().Before(deadline) {
		status = ing.Status()
		if status.Runs >= 5 {
			break
		}
		time.Sleep(time.Millisecond)
	}

	if status.Runs < 5 {
		t.Fatalf("expected at least 5 ingestor runs, got %d", status.Runs)
	}
	if status.LastRun.IsZero() {
		t.Fatalf("expected non-zero LastRun")
	}
}
