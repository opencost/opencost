package collector

import (
	"fmt"
	"time"

	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
	"github.com/opencost/opencost/modules/collector-source/pkg/util"
)

// GPUActivityQuerier is an optional capability of the Collector data source.
// Other data sources may only have per-device window summaries.
type GPUActivityQuerier interface {
	QueryGPUActivity(start, end time.Time) ([]GPUActivity, error)
}

// GPUActivity counts scrapes with one valid engine activity reading for every
// assigned device. Quiet is the subset in which every reading was zero.
type GPUActivity struct {
	PodUID, Container string
	Quiet, Complete   int
}

// QueryGPUActivity returns counts for one aligned [start, end) Collector window.
// Containers without a complete observation have no result.
func (c *collectorDataSource) QueryGPUActivity(start, end time.Time) ([]GPUActivity, error) {
	// GetStore normally chooses the nearest resolution. Counts cannot be
	// interpolated when the requested window covers only part of a store.
	var store metric.MetricStore
	matched := false
	for _, cfg := range c.config.Resolutions {
		interval, err := util.NewInterval(cfg.Interval)
		if err != nil {
			continue // The Collector skips malformed resolutions during setup.
		}
		if interval.Truncate(start).Equal(start) && interval.Add(start, 1).Equal(end) {
			matched = true
			// An expired or empty window has no observations.
			store, _ = c.metricsQuerier.repo.GetCollector(cfg.Interval, start)
			break
		}
	}
	if !matched {
		return nil, fmt.Errorf("GPU activity requires one aligned Collector window, got %s to %s", start, end)
	}
	if store == nil {
		return nil, nil
	}
	rows, err := store.Query(metric.DCGMContainerGPUActivityID)
	if err != nil {
		return nil, fmt.Errorf("query GPU activity: %w", err)
	}
	results := make([]GPUActivity, 0, len(rows))
	for _, row := range rows {
		if len(row.Values) != 2 {
			return nil, fmt.Errorf("expected two GPU activity counts, got %d", len(row.Values))
		}
		results = append(results, GPUActivity{
			PodUID:    row.MetricLabels[source.PodUIDLabel],
			Container: row.MetricLabels[source.ContainerLabel],
			Quiet:     int(row.Values[0].Value),
			Complete:  int(row.Values[1].Value),
		})
	}
	return results, nil
}
