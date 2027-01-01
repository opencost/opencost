package aggregator

import (
	"sync"
	"time"
)

// ZeroCount returns the number of zero observations followed by the total
// observation count. The caller supplies at most one observation per scrape.
func ZeroCount(labelValues []string) MetricAggregator {
	return &zeroCountAggregator{labels: labelValues}
}

type zeroCountAggregator struct {
	lock         sync.Mutex
	labels       []string
	zeros, total int
}

func (a *zeroCountAggregator) AdditionInfo() map[string]string { return nil }
func (a *zeroCountAggregator) LabelValues() []string           { return a.labels }

func (a *zeroCountAggregator) Update(value float64, _ time.Time, _ map[string]string) {
	a.lock.Lock()
	defer a.lock.Unlock()
	a.total++
	if value == 0 {
		a.zeros++
	}
}

func (a *zeroCountAggregator) Value() []MetricValue {
	a.lock.Lock()
	defer a.lock.Unlock()
	return []MetricValue{{Value: float64(a.zeros)}, {Value: float64(a.total)}}
}
