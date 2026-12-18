package metric

import (
	"fmt"
	"hash/fnv"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/modules/collector-source/pkg/util"
)

// MetricRepository is an MetricUpdater which applies calls to update to all resolutions being tracked. It holds the
// MetricStore instances for each resolution.
type MetricRepository struct {
	lock             sync.Mutex
	resolutionStores map[string]*resolutionStores
}

func NewMetricRepository(
	resolutions []*util.Resolution,
	storeFactory MetricStoreFactory,
) *MetricRepository {
	resoluationCollectors := make(map[string]*resolutionStores)
	var limitResolution *util.Resolution
	for _, resolution := range resolutions {
		if limitResolution == nil || resolution.Limit().Before(limitResolution.Limit()) {
			limitResolution = resolution
		}
		resCollector, err := newResolutionStores(resolution, storeFactory)
		if err != nil {
			log.Errorf("NewMetricRepository: failed to init resolution metric: %s", err.Error())
			continue
		}
		resoluationCollectors[resolution.Interval()] = resCollector
	}

	return &MetricRepository{
		resolutionStores: resoluationCollectors,
	}
}

func (r *MetricRepository) GetCollector(interval string, t time.Time) (MetricStore, error) {
	r.lock.Lock()
	defer r.lock.Unlock()

	resCollector, ok := r.resolutionStores[interval]
	if !ok {
		return nil, fmt.Errorf("failed to find resolution for key %s", interval)
	}

	return resCollector.getCollector(t)
}

// Update calls Update on the collectors for each resolution
func (r *MetricRepository) Update(
	updateSet *UpdateSet,
) {
	r.lock.Lock()
	defer r.lock.Unlock()
	if updateSet == nil {
		return
	}

	enriched := withReconstructedNodeRAMTotals(updateSet)

	// Call update on the collectors for each resolution
	for _, resCollector := range r.resolutionStores {
		resCollector.update(enriched)
	}
}

func (r *MetricRepository) Coverage() map[string][]time.Time {
	r.lock.Lock()
	defer r.lock.Unlock()
	result := make(map[string][]time.Time)
	for resKey, resCollector := range r.resolutionStores {
		var windowStarts []time.Time
		for _, key := range resCollector.getKeys() {
			windowStarts = append(windowStarts, time.UnixMilli(key).UTC())
		}
		result[resKey] = windowStarts
	}
	return result
}

type seriesTimeKey struct {
	metricName string
	labelsHash uint64
}

type counterBucketKey struct {
	series    seriesTimeKey
	bucketKey int64
}

type counterBaseline struct {
	labels         map[string]string
	additionalInfo map[string]string
	ts             time.Time
	total          float64
	bucketKey      int64
}

func isCumulativeCounterMetric(name string) bool {
	switch name {
	case NodeCPUSecondsTotal,
		ContainerCPUUsageSecondsTotal,
		ContainerNetworkReceiveBytesTotal,
		ContainerNetworkTransmitBytesTotal:
		return true
	default:
		return false
	}
}

func hashSeriesLabels(labels map[string]string) uint64 {
	h := fnv.New64a()
	for _, k := range slices.Sorted(maps.Keys(labels)) {
		h.Write([]byte(k))
		h.Write([]byte{0xfe})
		h.Write([]byte(labels[k]))
		h.Write([]byte{0xff})
	}
	return h.Sum64()
}

// withReconstructedNodeRAMTotals synthesizes per-node system/user RAM totals for legacy WAL
// batches (or callers) that only recorded per-container ContainerMemoryWorkingSetBytes, so
// pre-upgrade WAL history and post-upgrade scrapes merge into the same node RAM collectors.
func withReconstructedNodeRAMTotals(updateSet *UpdateSet) *UpdateSet {
	hasSystemNode := make(map[string]bool)
	hasUserNode := make(map[string]bool)
	hasContainerRAM := false

	for _, u := range updateSet.Updates {
		switch u.Name {
		case NodeRAMSystemWorkingSetBytes:
			hasSystemNode[u.Labels[source.InstanceLabel]] = true
		case NodeRAMUserWorkingSetBytes:
			hasUserNode[u.Labels[source.InstanceLabel]] = true
		case ContainerMemoryWorkingSetBytes:
			hasContainerRAM = true
		}
	}
	if !hasContainerRAM {
		return updateSet
	}

	type nodeRAMAcc struct {
		uid   string
		total float64
	}
	systemByNode := make(map[string]*nodeRAMAcc)
	userByNode := make(map[string]*nodeRAMAcc)

	for _, u := range updateSet.Updates {
		if u.Name != ContainerMemoryWorkingSetBytes {
			continue
		}
		container := u.Labels[source.ContainerLabel]
		if container == "" || container == "POD" {
			continue
		}
		instance := u.Labels[source.InstanceLabel]
		if instance == "" {
			continue
		}
		nodeUID := u.Labels[source.NodeUIDLabel]
		if u.Labels[source.NamespaceLabel] == "kube-system" {
			if hasSystemNode[instance] {
				continue
			}
			acc := systemByNode[instance]
			if acc == nil {
				acc = &nodeRAMAcc{uid: nodeUID}
				systemByNode[instance] = acc
			} else if acc.uid == "" && nodeUID != "" {
				acc.uid = nodeUID
			}
			acc.total += u.Value
		} else {
			if hasUserNode[instance] {
				continue
			}
			acc := userByNode[instance]
			if acc == nil {
				acc = &nodeRAMAcc{uid: nodeUID}
				userByNode[instance] = acc
			} else if acc.uid == "" && nodeUID != "" {
				acc.uid = nodeUID
			}
			acc.total += u.Value
		}
	}

	if len(systemByNode) == 0 && len(userByNode) == 0 {
		return updateSet
	}

	updates := make([]Update, len(updateSet.Updates), len(updateSet.Updates)+len(systemByNode)+len(userByNode))
	copy(updates, updateSet.Updates)
	for _, instance := range slices.Sorted(maps.Keys(systemByNode)) {
		acc := systemByNode[instance]
		updates = append(updates, Update{
			Name: NodeRAMSystemWorkingSetBytes,
			Labels: map[string]string{
				source.InstanceLabel: instance,
				source.UIDLabel:      acc.uid,
			},
			Value: acc.total,
		})
	}
	for _, instance := range slices.Sorted(maps.Keys(userByNode)) {
		acc := userByNode[instance]
		updates = append(updates, Update{
			Name: NodeRAMUserWorkingSetBytes,
			Labels: map[string]string{
				source.InstanceLabel: instance,
				source.UIDLabel:      acc.uid,
			},
			Value: acc.total,
		})
	}
	return &UpdateSet{
		Timestamp: updateSet.Timestamp,
		Updates:   updates,
	}
}

// resolutionStores is a grouping of a resolution and the instances of MetricStore that it is used to manage
type resolutionStores struct {
	lock             sync.Mutex
	resolution       *util.Resolution
	collectors       map[int64]MetricStore
	factory          func() MetricStore
	lastSeriesTime   map[seriesTimeKey]time.Time
	counterBaselines map[seriesTimeKey]*counterBaseline
}

func newResolutionStores(resolution *util.Resolution, factory MetricStoreFactory) (*resolutionStores, error) {
	resCol := &resolutionStores{
		resolution:       resolution,
		collectors:       map[int64]MetricStore{},
		factory:          factory,
		lastSeriesTime:   make(map[seriesTimeKey]time.Time),
		counterBaselines: make(map[seriesTimeKey]*counterBaseline),
	}

	// Start loop which will remove expired MetricStore
	go func() {
		for {
			time.Sleep(resCol.resolution.Next().Sub(time.Now().UTC()))
			resCol.clean()
		}
	}()

	return resCol, nil
}

func (r *resolutionStores) clean() {
	r.lock.Lock()
	defer r.lock.Unlock()
	limit := r.resolution.Limit()
	limitKey := limit.UnixMilli()
	for key := range r.collectors {
		if key < limitKey {
			delete(r.collectors, key)
		}
	}
	for sKey, ts := range r.lastSeriesTime {
		if ts.Before(limit) {
			delete(r.lastSeriesTime, sKey)
		}
	}
	for sKey, cb := range r.counterBaselines {
		if cb.ts.Before(limit) {
			delete(r.counterBaselines, sKey)
		}
	}
}

func (r *resolutionStores) getOrCreateCollector(key int64) MetricStore {
	collector, ok := r.collectors[key]
	if !ok {
		collector = r.factory()
		r.collectors[key] = collector
	}
	return collector
}

func (r *resolutionStores) update(
	updateSet *UpdateSet,
) {
	r.lock.Lock()
	defer r.lock.Unlock()
	limit := r.resolution.Limit()

	batchSeriesTime := make(map[seriesTimeKey]time.Time)
	seededCounters := make(map[counterBucketKey]struct{})
	batchCounters := make(map[seriesTimeKey]*counterBaseline)

	for _, update := range updateSet.Updates {
		ts := update.EffectiveTimestamp(updateSet.Timestamp)
		if ts.Before(limit) {
			continue
		}

		sKey := seriesTimeKey{
			metricName: update.Name,
			labelsHash: hashSeriesLabels(update.Labels),
		}

		// Skip cached upstream-timestamped samples that are not newer than what was already
		// ingested in a prior batch (e.g., empty scraper timestamp cache after WAL replay).
		if !update.Timestamp.IsZero() {
			if prevTS, ok := r.lastSeriesTime[sKey]; ok && !ts.After(prevTS) {
				continue
			}
		}
		if prevBatch, ok := batchSeriesTime[sKey]; !ok || ts.After(prevBatch) {
			batchSeriesTime[sKey] = ts
		}

		resolutionStart := r.resolution.Get(ts)
		key := resolutionStart.UnixMilli()
		collector := r.getOrCreateCollector(key)

		isCounter := isCumulativeCounterMetric(update.Name)
		if isCounter && !resolutionStart.Equal(ts) {
			cbKey := counterBucketKey{series: sKey, bucketKey: key}
			if _, alreadySeeded := seededCounters[cbKey]; !alreadySeeded {
				if prev, ok := r.counterBaselines[sKey]; ok && prev.bucketKey < key && ts.After(prev.ts) {
					collector.Update(update.Name, prev.labels, prev.total, prev.ts, prev.additionalInfo)
				}
				seededCounters[cbKey] = struct{}{}
			}
		}

		collector.Update(update.Name, update.Labels, update.Value, ts, update.AdditionalInfo)

		// check if update needs to be applied to previous collector, because some aggregators are inclusive
		if resolutionStart.Equal(ts) {
			prevKey := r.resolution.Get(ts.Add(-1)).UnixMilli()
			if prevCollector, ok := r.collectors[prevKey]; ok {
				prevCollector.Update(update.Name, update.Labels, update.Value, ts, update.AdditionalInfo)
			}
		}

		if isCounter {
			if existing, ok := batchCounters[sKey]; ok && existing.ts.Equal(ts) {
				existing.total += update.Value
			} else if !ok || ts.After(existing.ts) {
				batchCounters[sKey] = &counterBaseline{
					labels:         maps.Clone(update.Labels),
					additionalInfo: maps.Clone(update.AdditionalInfo),
					ts:             ts,
					total:          update.Value,
					bucketKey:      key,
				}
			}
		}
	}

	for sKey, ts := range batchSeriesTime {
		if prev, ok := r.lastSeriesTime[sKey]; !ok || ts.After(prev) {
			r.lastSeriesTime[sKey] = ts
		}
	}
	for sKey, cb := range batchCounters {
		if prev, ok := r.counterBaselines[sKey]; !ok || !cb.ts.Before(prev.ts) {
			r.counterBaselines[sKey] = cb
		}
	}
}

func (r *resolutionStores) getCollector(t time.Time) (MetricStore, error) {
	r.lock.Lock()
	defer r.lock.Unlock()
	if t.Before(r.resolution.Limit()) {
		return nil, fmt.Errorf(
			"request for metric at time '%s' for resolution '%s' is past limit of '%s'",
			t.Format(time.RFC3339),
			r.resolution.Interval(),
			r.resolution.Limit().Format(time.RFC3339),
		)
	}
	key := r.resolution.Get(t).UnixMilli()

	collector, ok := r.collectors[key]
	if !ok {
		return nil, fmt.Errorf("failed to find MetricCollector for interval '%s' for time '%s'", r.resolution.Interval(), t.Format(time.RFC3339))
	}

	return collector, nil
}

func (r *resolutionStores) getKeys() []int64 {
	r.lock.Lock()
	defer r.lock.Unlock()
	var keys []int64
	for key := range r.collectors {
		keys = append(keys, key)
	}
	return keys
}
