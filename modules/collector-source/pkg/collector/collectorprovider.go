package collector

import (
	"fmt"
	"slices"
	"time"

	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/util/timeutil"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
	"github.com/opencost/opencost/modules/collector-source/pkg/util"
)

// StoreProvider returns an appropriate collector for the given window. This is meant to bridge the mismatch of a system
// that was designed to make queries against a continuous datasource with now stores its data in discrete blocks
type StoreProvider interface {
	GetStore(start, end time.Time) metric.MetricStore
	GetDailyDataCoverage(limitDays int) (time.Time, time.Time, error)
}

// repoStoreProvider is a StoreProvider implementation which uses a Repository and the Intervals of its Resolutions that it is
// configured with to return the most appropriate time.
type repoStoreProvider struct {
	repo      *metric.MetricRepository
	intervals map[string]util.Interval
	// resolutions is ordered from the longest interval to the shortest.
	resolutions []*util.Resolution
}

func newRepoStoreProvider(repo *metric.MetricRepository, resoluationConfigs []util.ResolutionConfiguration) *repoStoreProvider {
	intervals := make(map[string]util.Interval)
	var resolutions []*util.Resolution
	for _, resConf := range resoluationConfigs {
		interval, err := util.NewInterval(resConf.Interval)
		if err != nil {
			continue
		}
		intervals[resConf.Interval] = interval
		resolution, err := util.NewResolution(resConf)
		if err != nil {
			continue
		}
		resolutions = append(resolutions, resolution)
	}
	// Any fixed time works for comparing interval lengths.
	var reference time.Time
	slices.SortFunc(resolutions, func(a, b *util.Resolution) int {
		aEnd := intervals[a.Interval()].Add(reference, 1)
		bEnd := intervals[b.Interval()].Add(reference, 1)
		return bEnd.Compare(aEnd)
	})
	return &repoStoreProvider{
		repo:        repo,
		intervals:   intervals,
		resolutions: resolutions,
	}
}

func (r *repoStoreProvider) GetStore(start, end time.Time) metric.MetricStore {
	if stores, ok := r.getTilingStores(start, end); ok {
		switch len(stores) {
		case 0:
			return nil
		case 1:
			return stores[0]
		default:
			return metric.NewMergedMetricStore(stores)
		}
	}

	resKey, start := r.getStoreKeys(start, end)
	store, err := r.repo.GetCollector(resKey, start)
	if err != nil {
		log.Debugf("failed to get Store for window '%s - %s': %s", start, end, err)
	}
	return store
}

// getTilingStores returns the stores of the retained blocks that cover the window exactly, preferring the longest
// blocks that fit. It returns false when no retained blocks can cover the window, such as when its edges are not on
// block boundaries.
func (r *repoStoreProvider) getTilingStores(start, end time.Time) ([]metric.MetricStore, bool) {
	if !start.Before(end) {
		return nil, false
	}
	// No block past the latest stored one holds data, so a window that reaches beyond it, even years into the future,
	// is searched only up to there.
	if coverageEnd := r.coverageEnd(); end.After(coverageEnd) {
		end = coverageEnd
	}
	if !start.Before(end) {
		return nil, true
	}
	blocks, ok := r.tile(start, end, nil, map[int64]bool{})
	if !ok {
		return nil, false
	}
	var stores []metric.MetricStore
	for _, b := range blocks {
		// A retained block without a store recorded nothing, so it adds nothing to the window.
		if store, err := r.repo.GetCollector(b.resolution.Interval(), b.start); err == nil {
			stores = append(stores, store)
		}
	}
	return stores, true
}

// coverageEnd returns the end of the latest block that has a store, at any resolution.
func (r *repoStoreProvider) coverageEnd() time.Time {
	var end time.Time
	for key, starts := range r.repo.Coverage() {
		interval, ok := r.intervals[key]
		if !ok {
			continue
		}
		for _, start := range starts {
			if blockEnd := interval.Add(start, 1); blockEnd.After(end) {
				end = blockEnd
			}
		}
	}
	return end
}

type block struct {
	resolution *util.Resolution
	start      time.Time
}

// tile returns path followed by retained blocks, in order, that cover the time from blockStart to end exactly, trying
// longer blocks first. The longest block that fits can leave a remainder that no block covers when the intervals do
// not divide one another, such as 3h and 2h, so each shorter block is tried in turn. untileable records, by Unix
// nanoseconds, the starts already found to have no tiling, so that each is searched once.
func (r *repoStoreProvider) tile(blockStart, end time.Time, path []block, untileable map[int64]bool) ([]block, bool) {
	if blockStart.Equal(end) {
		return path, true
	}
	if untileable[blockStart.UnixNano()] {
		return nil, false
	}
	for _, resolution := range r.resolutions {
		interval := r.intervals[resolution.Interval()]
		if !interval.Truncate(blockStart).Equal(blockStart) || blockStart.Before(resolution.Limit()) {
			continue
		}
		blockEnd := interval.Add(blockStart, 1)
		if blockEnd.After(end) {
			continue
		}
		// A failed attempt's blocks are overwritten by the next attempt's, so the path is built once, in place.
		if tiled, ok := r.tile(blockEnd, end, append(path, block{resolution: resolution, start: blockStart}), untileable); ok {
			return tiled, true
		}
	}
	untileable[blockStart.UnixNano()] = true
	return nil, false
}

// getStoreKeys compares the given start and end against each resolution by truncating the start time and
// add one interval to the truncated value. The duration between start and end is compared with the duration
// between the interval generated times, with the lowest
func (r *repoStoreProvider) getStoreKeys(start, end time.Time) (string, time.Time) {
	windowDuration := int64(end.Sub(start))
	var minDiff *int64
	var minKey string
	var minStart time.Time
	for key, interval := range r.intervals {
		intStart := interval.Truncate(start)
		intEnd := interval.Add(start, 1)
		intDuration := int64(intEnd.Sub(intStart))
		diffDuration := windowDuration - intDuration
		if diffDuration < 0 {
			diffDuration = -diffDuration
		}
		if minDiff == nil || diffDuration < *minDiff {
			minDiff = &diffDuration
			minKey = key
			minStart = intStart
		}
	}
	return minKey, minStart
}

// GetDailyDataCoverage this is a bit of a hacky add-on to help fulfill the metricsquerier interface
func (r *repoStoreProvider) GetDailyDataCoverage(limitDays int) (time.Time, time.Time, error) {
	coverage := r.repo.Coverage()
	dailyCoverage, ok := coverage["1d"]
	if !ok {
		return time.Time{}, time.Time{}, fmt.Errorf("daily resolution is not configured")
	}
	if len(dailyCoverage) == 0 {
		// If daily coverage is not available, fallback to a reasonable time range
		// This prevents CSV export from failing when the metric doesn't exist yet
		log.Warnf("GetDailyDataCoverage: daily coverage not available, using fallback time range")

		// Use a reasonable fallback: start from 1 day ago to account for metric collection delay
		fallbackEnd := time.Now().UTC().Truncate(timeutil.Day)
		fallbackStart := fallbackEnd.AddDate(0, 0, -1) // 1 day ago

		return fallbackStart, fallbackEnd, nil
	}
	start := dailyCoverage[0]
	end := dailyCoverage[0]
	for _, window := range dailyCoverage {
		if start.After(window) {
			start = window
		}
		if end.Before(window) {
			end = window
		}
	}
	limit := time.Now().UTC().Truncate(timeutil.Day).Add(-timeutil.Day * time.Duration(limitDays))
	if start.Before(limit) {
		start = limit
	}
	// since all times that we have been looking at are window start times,
	// add a day to end time to create the actual coverage
	end = end.Add(timeutil.Day)
	return start, end, nil
}
