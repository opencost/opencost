package aggregator

import (
	"fmt"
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
	// firstTime and first record the earliest sample, so that Merge can count the interval between the last sample
	// of the block before and this one.
	firstTime time.Time
	first     float64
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
	if a.firstTime.IsZero() {
		a.firstTime = timestamp
	}
	if timestamp.Equal(a.firstTime) {
		a.first += value
	}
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

func (a *increaseAggregator) Merge(next MetricAggregator) error {
	n, ok := next.(*increaseAggregator)
	if !ok {
		return fmt.Errorf("cannot merge %T into %T", next, a)
	}
	n.lock.Lock()
	increase, firstTime, first, current, currentTime := n.getIncrease(), n.firstTime, n.first, n.current, n.currentTime
	n.lock.Unlock()

	a.lock.Lock()
	defer a.lock.Unlock()
	if currentTime.IsZero() {
		return nil
	}
	if a.currentTime.IsZero() {
		a.firstTime, a.first = firstTime, first
	} else if firstTime.After(a.currentTime) && a.current < first {
		// Without a sample on the boundary, the interval between the blocks belongs to neither of them.
		increase += first - a.current
	}
	a.increase = a.getIncrease() + increase
	// Both increases are folded into a.increase, so no interval between samples is left pending.
	a.previous, a.previousTime = 0, time.Time{}
	a.current, a.currentTime = current, currentTime
	return nil
}

func (a *increaseAggregator) Value() []MetricValue {
	a.lock.Lock()
	defer a.lock.Unlock()
	return []MetricValue{
		{Value: a.getIncrease()},
	}
}
