package aggregator

import (
	"sync"
	"time"
)

// sumMaxOverTimeAggregator is a MetricAggregator which sums the values that share a timestamp and returns the largest
// of those sums. It is for series that several sources report in the same scrape, such as the file system usage of
// each container on a node. To function properly, calls to Update with the same timestamp must be consecutive.
type sumMaxOverTimeAggregator struct {
	lock        sync.Mutex
	labelValues []string
	currentTime time.Time
	current     float64
	max         float64
}

func SumMaxOverTime(labelValues []string) MetricAggregator {
	return &sumMaxOverTimeAggregator{
		labelValues: labelValues,
	}
}

func (a *sumMaxOverTimeAggregator) AdditionInfo() map[string]string {
	return nil
}

func (a *sumMaxOverTimeAggregator) LabelValues() []string {
	return a.labelValues
}

func (a *sumMaxOverTimeAggregator) Update(value float64, timestamp time.Time, additionalInfo map[string]string) {
	a.lock.Lock()
	defer a.lock.Unlock()
	if !timestamp.Equal(a.currentTime) {
		a.currentTime = timestamp
		a.current = 0
	}
	a.current += value
	if a.current > a.max {
		a.max = a.current
	}
}

func (a *sumMaxOverTimeAggregator) Value() []MetricValue {
	a.lock.Lock()
	defer a.lock.Unlock()
	return []MetricValue{
		{Value: a.max},
	}
}
