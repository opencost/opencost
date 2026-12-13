package aggregator

import (
	"fmt"
	"sync"
	"time"
)

// averageOverTimeAggregator is a MetricAggregator which returns the average of values it is aggregating by dividing the
// total of all values by the count of unique timestamps
type averageOverTimeAggregator struct {
	lock        sync.Mutex
	labelValues []string
	total       float64
	count       int
	currentTime *time.Time
	// firstTime and firstTotal record the earliest timestamp and the sum of its values. A sample on a block
	// boundary is recorded by both blocks, and Merge uses them to count it once.
	firstTime  *time.Time
	firstTotal float64
}

func AverageOverTime(labelValues []string) MetricAggregator {
	return &averageOverTimeAggregator{
		labelValues: labelValues,
	}
}

func (a *averageOverTimeAggregator) AdditionInfo() map[string]string {
	return nil
}

func (a *averageOverTimeAggregator) LabelValues() []string {
	return a.labelValues
}

func (a *averageOverTimeAggregator) Update(value float64, timestamp time.Time, additionalInfo map[string]string) {
	a.lock.Lock()
	defer a.lock.Unlock()
	a.total += value
	if a.currentTime == nil || !timestamp.Equal(*a.currentTime) {
		a.currentTime = &timestamp
		a.count++
	}
	if a.firstTime == nil {
		a.firstTime = &timestamp
	}
	if timestamp.Equal(*a.firstTime) {
		a.firstTotal += value
	}
}

func (a *averageOverTimeAggregator) Merge(next MetricAggregator) error {
	n, ok := next.(*averageOverTimeAggregator)
	if !ok {
		return fmt.Errorf("cannot merge %T into %T", next, a)
	}
	n.lock.Lock()
	total, count, currentTime, firstTime, firstTotal := n.total, n.count, n.currentTime, n.firstTime, n.firstTotal
	n.lock.Unlock()

	a.lock.Lock()
	defer a.lock.Unlock()
	if count == 0 {
		return nil
	}
	if a.currentTime != nil && a.currentTime.Equal(*firstTime) {
		total -= firstTotal
		count--
	}
	if a.firstTime == nil {
		a.firstTime = firstTime
		a.firstTotal = firstTotal
	}
	a.total += total
	a.count += count
	a.currentTime = currentTime
	return nil
}

func (a *averageOverTimeAggregator) Value() []MetricValue {
	a.lock.Lock()
	defer a.lock.Unlock()
	if a.count == 0 {
		return []MetricValue{
			{
				Value: 0,
			},
		}
	}
	return []MetricValue{
		{a.total / float64(a.count), nil},
	}
}
