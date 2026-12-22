package aggregator

import (
	"math"
	"time"
)

// SeriesMetricAggregator is implemented by aggregators that need to tell apart the
// source series that share one set of collected label values. Counter aggregators
// need this: the series are summed after the per-series change is taken, so a reset,
// a new series or a missing series in one of them does not change the result for the
// others.
type SeriesMetricAggregator interface {
	MetricAggregator
	UpdateSeries(seriesKey uint64, value float64, timestamp time.Time, additionalInfo map[string]string)
}

// counterSeries holds the last two observed timestamps of one counter series.
// Values that share a timestamp are added together.
type counterSeries struct {
	previous     float64
	previousTime time.Time
	current      float64
	currentTime  time.Time
}

// counterIncrease returns the increase from previous to current with counter
// semantics: a value lower than the previous one means the counter restarted from
// zero, so the whole current value is the increase.
func counterIncrease(previous, current float64) float64 {
	if current < previous {
		return current
	}
	return current - previous
}

// pendingIncrease is the increase between the two last timestamps, or 0 when the
// series has only been seen at one timestamp.
func (s *counterSeries) pendingIncrease() float64 {
	if s.previousTime.IsZero() {
		return 0
	}
	return counterIncrease(s.previous, s.current)
}

// counterState tracks the increase of a set of counter series that are reported
// together. It is not safe for concurrent use; callers hold their own lock.
type counterState struct {
	series    map[uint64]*counterSeries
	increase  float64
	firstTime time.Time
	lastTime  time.Time
}

func newCounterState() counterState {
	return counterState{series: make(map[uint64]*counterSeries)}
}

// update records value for the series at timestamp. Samples older than the series'
// current timestamp are ignored.
func (c *counterState) update(seriesKey uint64, value float64, timestamp time.Time) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		// One non-finite sample would poison the running increase for good.
		return
	}

	s, ok := c.series[seriesKey]
	if ok && timestamp.Before(s.currentTime) {
		// Drop the sample before it widens the time range, so it can't lower Rate.
		return
	}

	if c.firstTime.IsZero() || timestamp.Before(c.firstTime) {
		c.firstTime = timestamp
	}
	if timestamp.After(c.lastTime) {
		c.lastTime = timestamp
	}

	if !ok {
		c.series[seriesKey] = &counterSeries{current: value, currentTime: timestamp}
		return
	}

	switch {
	case timestamp.Equal(s.currentTime):
		s.current += value
	case timestamp.After(s.currentTime):
		c.increase += s.pendingIncrease()
		s.previous = s.current
		s.previousTime = s.currentTime
		s.current = value
		s.currentTime = timestamp
	}
}

// totalIncrease returns the summed increase of all series without changing state.
func (c *counterState) totalIncrease() float64 {
	total := c.increase
	for _, s := range c.series {
		total += s.pendingIncrease()
	}
	return total
}

// seconds returns the time between the first and the last sample of any series.
func (c *counterState) seconds() float64 {
	if c.firstTime.IsZero() {
		return 0
	}
	return c.lastTime.Sub(c.firstTime).Seconds()
}
