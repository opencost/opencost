package aggregator

import (
	"fmt"
	"sync"
	"time"
)

// iRateMaxAggregator is a MetricAggregator which returns the max rate per second between any two samples.
// to function properly calls to Update must have a timestamp greater than or equal to the last call to update.
type iRateMaxAggregator struct {
	lock         sync.Mutex
	name         string
	labelValues  []string
	initialized  bool
	previousTime time.Time
	currentTime  time.Time
	previous     float64
	current      float64
	max          float64
	// firstTime and first record the earliest sample, so that Merge can count the interval between the last sample
	// of the block before and this one.
	firstTime time.Time
	first     float64
}

func IRateMax(labelValues []string) MetricAggregator {
	return &iRateMaxAggregator{
		labelValues: labelValues,
	}
}

func (a *iRateMaxAggregator) AdditionInfo() map[string]string {
	return nil
}

func (a *iRateMaxAggregator) LabelValues() []string {
	return a.labelValues
}

func (a *iRateMaxAggregator) Update(value float64, timestamp time.Time, additionalInfo map[string]string) {
	a.lock.Lock()
	defer a.lock.Unlock()
	if !a.initialized {
		a.previousTime = timestamp
		a.currentTime = timestamp
		a.firstTime = timestamp
		a.initialized = true
	}
	if timestamp.Equal(a.firstTime) {
		a.first += value
	}

	if a.currentTime.Before(timestamp) {
		a.previousTime = a.currentTime
		a.previous = a.current
		a.currentTime = timestamp
		a.current = 0
	}
	a.current += value

	seconds := a.currentTime.Sub(a.previousTime).Seconds()
	if seconds == 0 {
		return
	}
	increase := a.current - a.previous
	irate := increase / seconds
	if irate > a.max {
		a.max = irate
	}
}

func (a *iRateMaxAggregator) Merge(next MetricAggregator) error {
	n, ok := next.(*iRateMaxAggregator)
	if !ok {
		return fmt.Errorf("cannot merge %T into %T", next, a)
	}
	n.lock.Lock()
	nextMax, initialized, firstTime, first := n.max, n.initialized, n.firstTime, n.first
	previousTime, currentTime, previous, current := n.previousTime, n.currentTime, n.previous, n.current
	n.lock.Unlock()

	a.lock.Lock()
	defer a.lock.Unlock()
	if !initialized {
		return nil
	}
	if !a.initialized {
		a.firstTime, a.first = firstTime, first
	} else if firstTime.After(a.currentTime) {
		// Without a sample on the boundary, the interval between the blocks belongs to neither of them. It is compared
		// as Update compares, so that a NaN sample is skipped; the built-in max would return NaN.
		if irate := (first - a.current) / firstTime.Sub(a.currentTime).Seconds(); irate > a.max {
			a.max = irate
		}
	}
	a.max = max(a.max, nextMax)
	a.initialized = true
	a.previousTime, a.currentTime, a.previous, a.current = previousTime, currentTime, previous, current
	return nil
}

func (a *iRateMaxAggregator) Value() []MetricValue {
	a.lock.Lock()
	defer a.lock.Unlock()
	return []MetricValue{
		{Value: a.max},
	}
}
