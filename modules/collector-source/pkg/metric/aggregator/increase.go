package aggregator

import (
	"sync"
	"time"
)

type increaseAggregator struct {
	lock         sync.Mutex
	labelValues  []string
	currentTime  time.Time
	previousTime time.Time
	previous     float64
	current      float64
	increase     float64
	// counters is used instead of the fields above once UpdateSeries is called.
	counters *counterState
}

func Increase(labelValues []string) MetricAggregator {
	return &increaseAggregator{
		labelValues: labelValues,
	}
}

// getIncrease returns the current increase without updating the state
func (a *increaseAggregator) getIncrease() float64 {
	increase := a.increase
	// ignore decreases and do not return increase if only one sample has been recorded
	if a.previous < a.current && !a.previousTime.IsZero() {
		increase += a.current - a.previous
	}
	return increase
}

func (a *increaseAggregator) AdditionInfo() map[string]string {
	return nil
}

func (a *increaseAggregator) LabelValues() []string {
	return a.labelValues
}

func (a *increaseAggregator) Update(value float64, timestamp time.Time, additionalInfo map[string]string) {
	a.lock.Lock()
	defer a.lock.Unlock()
	if timestamp.After(a.currentTime) {
		// update state and reset current
		a.increase = a.getIncrease()
		a.previousTime = a.currentTime
		a.currentTime = timestamp
		a.previous = a.current
		a.current = 0
	}
	a.current += value
}

// UpdateSeries records a sample of one source series. Each series is tracked on its
// own and a value lower than the series' previous value is treated as a counter reset.
// Do not mix it with Update on the same aggregator.
func (a *increaseAggregator) UpdateSeries(seriesKey uint64, value float64, timestamp time.Time, additionalInfo map[string]string) {
	a.lock.Lock()
	defer a.lock.Unlock()
	if a.counters == nil {
		c := newCounterState()
		a.counters = &c
	}
	a.counters.update(seriesKey, value, timestamp)
}

func (a *increaseAggregator) Value() []MetricValue {
	a.lock.Lock()
	defer a.lock.Unlock()
	if a.counters != nil {
		return []MetricValue{
			{Value: a.counters.totalIncrease()},
		}
	}
	return []MetricValue{
		{Value: a.getIncrease()},
	}
}
