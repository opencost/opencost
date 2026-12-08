package inferencecost

import (
	"context"
	"time"

	"github.com/opencost/opencost/core/pkg/log"
)

// Runner periodically drives the collect → calculate → export pipeline.
type Runner struct {
	collector  *Collector
	calculator *Calculator
	exporter   *Exporter
	interval   time.Duration
	resolution time.Duration
	nowFunc    func() time.Time
}

// NewRunner creates a Runner. The exporter must already be registered with
// Prometheus (call exporter.Register() before NewRunner). When resolution > 0,
// each collection window is aligned to resolution boundaries and rounded up to
// a multiple of resolution so Prometheus subqueries in ComputeAllocation do not
// under-report or drop running pods.
func NewRunner(collector *Collector, calculator *Calculator, exporter *Exporter, interval, resolution time.Duration) *Runner {
	return &Runner{
		collector:  collector,
		calculator: calculator,
		exporter:   exporter,
		interval:   interval,
		resolution: resolution,
		nowFunc:    time.Now,
	}
}

// Start runs the collection loop until ctx is cancelled.
func (r *Runner) Start(ctx context.Context) {
	if r.resolution > 0 && r.interval%r.resolution != 0 {
		log.Warnf("InferenceCost: collection interval (%s) is not a multiple of query resolution (%s); aligning query window to %s on resolution boundaries",
			r.interval, r.resolution, r.windowDuration())
	}
	log.Infof("InferenceCost: starting collection loop (interval=%s, resolution=%s, window=%s)",
		r.interval, r.resolution, r.windowDuration())
	r.runOnce(ctx)

	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Infof("InferenceCost: collection loop stopped")
			return
		case <-ticker.C:
			r.runOnce(ctx)
		}
	}
}

func (r *Runner) windowDuration() time.Duration {
	window := r.interval
	if r.resolution > 0 {
		if window <= 0 {
			return r.resolution
		}
		if rem := window % r.resolution; rem != 0 {
			window += r.resolution - rem
		}
	}
	return window
}

func (r *Runner) queryWindow(now time.Time) (start, end time.Time) {
	end = now.UTC()
	if r.resolution > 0 {
		end = end.Truncate(r.resolution)
	}
	return end.Add(-r.windowDuration()), end
}

func (r *Runner) runOnce(ctx context.Context) {
	nowFn := r.nowFunc
	if nowFn == nil {
		nowFn = time.Now
	}
	start, end := r.queryWindow(nowFn())
	metrics, err := r.collector.CollectMetrics(ctx, start, end)
	if err != nil {
		log.Errorf("InferenceCost: collection failed: %v", err)
		return
	}
	r.calculator.CalculateCosts(metrics)
	r.exporter.Export(metrics)
	log.Debugf("InferenceCost: exported metrics for %d models", len(metrics))
}
