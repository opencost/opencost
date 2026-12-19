package aggregator

import (
	"fmt"
	"sync"
	"time"
)

// rateAggregator is a MetricAggregator which returns the average rate per second change of the samples that it tracks.
// to function properly calls to Update must have a timestamp greater than or equal to the last call to update.
type rateAggregator struct {
	lock         sync.Mutex
	labelValues  []string
	previousTime time.Time
	previous     float64
	currentTime  time.Time
	current      float64
	runningAvg   float64
	seconds      float64
	// firstTime and first record the earliest sample, so that Merge can count the interval between the last sample
	// of the block before and this one.
	firstTime time.Time
	first     float64
}

func Rate(labelValues []string) MetricAggregator {
	return &rateAggregator{
		labelValues: labelValues,
	}
}

// getRunningAvgSeconds returns the running average without updating the state
func (a *rateAggregator) getRunningAvgSeconds() (float64, float64) {
	runningAvg := a.runningAvg
	seconds := a.seconds
	// ignore decreases and base case where only one sample has been recorded
	if a.previous < a.current && !a.previousTime.IsZero() {
		currentSeconds := a.currentTime.Sub(a.previousTime).Seconds()
		// ratio used to add the rate since the last recorded timestamp into the running average
		weightingRatio := currentSeconds / (currentSeconds + seconds)
		currentRate := (a.current - a.previous) / currentSeconds
		runningAvg = (runningAvg * (1 - weightingRatio)) + (currentRate * weightingRatio)
		seconds += currentSeconds
	}
	return runningAvg, seconds
}

func (a *rateAggregator) AdditionInfo() map[string]string {
	return nil
}

func (a *rateAggregator) LabelValues() []string {
	return a.labelValues
}

func (a *rateAggregator) Update(value float64, timestamp time.Time, additionalInfo map[string]string) {
	a.lock.Lock()
	defer a.lock.Unlock()
	if a.firstTime.IsZero() {
		a.firstTime = timestamp
	}
	if timestamp.Equal(a.firstTime) {
		a.first += value
	}
	// If samples from a new timestamp finalize current values by moving them to previous
	if timestamp.After(a.currentTime) {
		// update state and reset current
		a.runningAvg, a.seconds = a.getRunningAvgSeconds()
		a.previous = a.current
		a.previousTime = a.currentTime
		a.currentTime = timestamp
		a.current = 0
	}
	a.current += value
}

func (a *rateAggregator) Merge(next MetricAggregator) error {
	n, ok := next.(*rateAggregator)
	if !ok {
		return fmt.Errorf("cannot merge %T into %T", next, a)
	}
	n.lock.Lock()
	nextAvg, nextSeconds := n.getRunningAvgSeconds()
	firstTime, first, current, currentTime := n.firstTime, n.first, n.current, n.currentTime
	n.lock.Unlock()

	a.lock.Lock()
	defer a.lock.Unlock()
	if currentTime.IsZero() {
		return nil
	}
	avg, seconds := a.getRunningAvgSeconds()
	increase := avg * seconds
	if a.currentTime.IsZero() {
		a.firstTime, a.first = firstTime, first
	} else if firstTime.After(a.currentTime) && a.current < first {
		// Without a sample on the boundary, the interval between the blocks belongs to neither of them.
		increase += first - a.current
		seconds += firstTime.Sub(a.currentTime).Seconds()
	}
	increase += nextAvg * nextSeconds
	seconds += nextSeconds
	if seconds > 0 {
		a.runningAvg = increase / seconds
	}
	a.seconds = seconds
	// Both averages are folded into a.runningAvg, so no interval between samples is left pending.
	a.previous, a.previousTime = 0, time.Time{}
	a.current, a.currentTime = current, currentTime
	return nil
}

func (a *rateAggregator) Value() []MetricValue {
	a.lock.Lock()
	defer a.lock.Unlock()
	average, seconds := a.getRunningAvgSeconds()
	if seconds == 0 {
		return []MetricValue{
			{Value: 0},
		}
	}
	return []MetricValue{
		{Value: average},
	}
}
