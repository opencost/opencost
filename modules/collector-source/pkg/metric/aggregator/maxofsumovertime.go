package aggregator

import (
	"sync"
	"time"
)

// maxOfSumOverTimeAggregator is a MetricAggregator which sums all values that arrive with the same timestamp and
// returns the largest of those per-timestamp sums. It is the max counterpart of averageOverTimeAggregator.
type maxOfSumOverTimeAggregator struct {
	lock        sync.Mutex
	labelValues []string
	max         float64
	sum         float64
	currentTime *time.Time
}

func MaxOfSumOverTime(labelValues []string) MetricAggregator {
	return &maxOfSumOverTimeAggregator{
		labelValues: labelValues,
	}
}

func (a *maxOfSumOverTimeAggregator) AdditionInfo() map[string]string {
	return nil
}

func (a *maxOfSumOverTimeAggregator) LabelValues() []string {
	return a.labelValues
}

func (a *maxOfSumOverTimeAggregator) Update(value float64, timestamp time.Time, additionalInfo map[string]string) {
	a.lock.Lock()
	defer a.lock.Unlock()
	if a.currentTime == nil || !timestamp.Equal(*a.currentTime) {
		// a new timestamp closes the previous sum
		a.max = max(a.max, a.sum)
		a.sum = 0
		a.currentTime = &timestamp
	}
	a.sum += value
}

func (a *maxOfSumOverTimeAggregator) Value() []MetricValue {
	a.lock.Lock()
	defer a.lock.Unlock()
	return []MetricValue{
		{Value: max(a.max, a.sum)},
	}
}
