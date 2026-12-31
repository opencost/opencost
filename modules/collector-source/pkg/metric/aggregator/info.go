package aggregator

import (
	"fmt"
	"maps"
	"sync"
	"time"
)

// infoAggregator is MetricAggregator meant to record label values and addition information
type infoAggregator struct {
	lock           sync.RWMutex
	labelValues    []string
	additionalInfo map[string]string
}

func Info(labelValues []string) MetricAggregator {
	return &infoAggregator{
		labelValues: labelValues,
	}
}

func (a *infoAggregator) AdditionInfo() map[string]string {
	a.lock.Lock()
	defer a.lock.Unlock()
	return maps.Clone(a.additionalInfo)
}

func (a *infoAggregator) LabelValues() []string {
	return a.labelValues
}

func (a *infoAggregator) Update(value float64, timestamp time.Time, additionalInfo map[string]string) {
	a.lock.Lock()
	defer a.lock.Unlock()
	a.additionalInfo = additionalInfo
}

func (a *infoAggregator) Merge(next MetricAggregator) error {
	n, ok := next.(*infoAggregator)
	if !ok {
		return fmt.Errorf("cannot merge %T into %T", next, a)
	}
	additionalInfo := n.AdditionInfo()

	a.lock.Lock()
	defer a.lock.Unlock()
	a.additionalInfo = additionalInfo
	return nil
}

func (a *infoAggregator) Value() []MetricValue {
	return []MetricValue{
		{Value: 1},
	}
}
