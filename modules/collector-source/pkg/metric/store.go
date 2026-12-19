package metric

import (
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/opencost/opencost/modules/collector-source/pkg/metric/aggregator"
)

// MetricStore is an interface that defines an implementation capable of managing a collection
// of metric instances, and exposes helper methods for routing metric updates and queries to the
// proper metric instances.
type MetricStore interface {
	// Register accepts a `MetricCollector` instance and registers it for routing updates and querying.
	Register(collector *MetricCollector) error

	// Unregister accepts a `MetricCollectorID` and unregisters the metric metric instance from receiving metrics
	// updates and query availability.
	Unregister(collectorID MetricCollectorID) bool

	// Query accepts a `MetricCollectorID` and returns a slice of `MetricResult` instances for that metric.
	Query(collectorID MetricCollectorID) ([]*aggregator.MetricResult, error)

	// Update accepts the name of a metric, the label set and values to update the metric, the updated Value, and a Timestamp.
	// This method does not accept a `MetricCollectorID` because it provides updates across many potential MetricCollector instances
	// which utilize the same metric.
	Update(metricName string, labels map[string]string, value float64, timestamp time.Time, additionalInformation map[string]string)
}

type MetricStoreFactory func() MetricStore

// InMemoryMetricStore is a thread-safe implementation of the MetricStore interface that stores MetricCollector instances
// in memory.
type InMemoryMetricStore struct {
	lock          sync.Mutex
	byMetricName  map[string][]*MetricCollector
	byCollectorID map[MetricCollectorID]*MetricCollector
}

func NewInMemoryMetricStore() MetricStore {
	return &InMemoryMetricStore{
		byMetricName:  make(map[string][]*MetricCollector),
		byCollectorID: make(map[MetricCollectorID]*MetricCollector),
	}
}

func (m *InMemoryMetricStore) Register(collector *MetricCollector) error {
	m.lock.Lock()
	defer m.lock.Unlock()

	if _, ok := m.byCollectorID[collector.id]; ok {
		return fmt.Errorf("metric with ID: %s already exists", collector.id)
	}

	m.byCollectorID[collector.id] = collector
	m.byMetricName[collector.metricName] = append(m.byMetricName[collector.metricName], collector)
	return nil
}

func (m *InMemoryMetricStore) Unregister(collectorID MetricCollectorID) bool {
	m.lock.Lock()
	defer m.lock.Unlock()

	if _, ok := m.byCollectorID[collectorID]; !ok {
		return false
	}

	inst := m.byCollectorID[collectorID]
	m.byMetricName[inst.metricName] = slices.DeleteFunc(m.byMetricName[inst.metricName], func(mc *MetricCollector) bool {
		return mc == nil || mc.id == collectorID
	})

	delete(m.byCollectorID, collectorID)
	return true
}

func (m *InMemoryMetricStore) Query(collectorID MetricCollectorID) ([]*aggregator.MetricResult, error) {
	m.lock.Lock()
	defer m.lock.Unlock()

	if _, ok := m.byCollectorID[collectorID]; !ok {
		return nil, fmt.Errorf("metric with ID: %s does not exist", collectorID)
	}

	return m.byCollectorID[collectorID].Get(), nil
}

// mergeInto folds this store's series for the given collector into dst and returns it, starting from an empty copy
// of the registered collector when dst is nil.
func (m *InMemoryMetricStore) mergeInto(collectorID MetricCollectorID, dst *MetricCollector) (*MetricCollector, error) {
	m.lock.Lock()
	defer m.lock.Unlock()

	collector, ok := m.byCollectorID[collectorID]
	if !ok {
		return nil, fmt.Errorf("metric with ID: %s does not exist", collectorID)
	}
	if dst == nil {
		dst = collector.emptyCopy()
	}
	if err := dst.merge(collector); err != nil {
		return nil, err
	}
	return dst, nil
}

func (m *InMemoryMetricStore) Update(
	metricName string,
	labels map[string]string,
	value float64,
	timestamp time.Time,
	additionalInformation map[string]string,
) {
	m.lock.Lock()
	defer m.lock.Unlock()

	for _, collector := range m.byMetricName[metricName] {
		collector.Update(labels, value, timestamp, additionalInformation)
	}
}

// mergedMetricStore answers queries for a window of time that spans several adjacent blocks, each held by its own
// store, as a single store covering the whole window would. It is read-only: its blocks receive their updates
// directly, so Register, Unregister and Update change nothing.
type mergedMetricStore struct {
	stores []MetricStore
}

// NewMergedMetricStore returns a MetricStore that reports the given stores as one. The stores must hold adjacent
// blocks of time in chronological order and be created by NewInMemoryMetricStore with the same collectors registered.
func NewMergedMetricStore(stores []MetricStore) MetricStore {
	return &mergedMetricStore{stores: stores}
}

func (m *mergedMetricStore) Register(collector *MetricCollector) error {
	return fmt.Errorf("cannot register metric %s with a merged store", collector.id)
}

func (m *mergedMetricStore) Unregister(collectorID MetricCollectorID) bool {
	return false
}

func (m *mergedMetricStore) Query(collectorID MetricCollectorID) ([]*aggregator.MetricResult, error) {
	var merged *MetricCollector
	for _, store := range m.stores {
		memStore, ok := store.(*InMemoryMetricStore)
		if !ok {
			return nil, fmt.Errorf("cannot merge a %T", store)
		}
		var err error
		merged, err = memStore.mergeInto(collectorID, merged)
		if err != nil {
			return nil, err
		}
	}
	if merged == nil {
		return nil, fmt.Errorf("metric with ID: %s does not exist", collectorID)
	}
	return merged.Get(), nil
}

func (m *mergedMetricStore) Update(
	metricName string,
	labels map[string]string,
	value float64,
	timestamp time.Time,
	additionalInformation map[string]string,
) {
	// Each block's own store already receives every update.
}
