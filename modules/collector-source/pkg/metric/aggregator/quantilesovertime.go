package aggregator

import (
	"math"
	"sort"
	"sync"
	"time"
)

const (
	quantileSketchRelativeError = 0.02
	quantileSketchMaxBuckets    = 32
)

// QuantilesOverTime returns a factory for an aggregator that keeps a small
// log-bucketed sketch of every sample in the window and reports the given
// quantiles, in order. Quantiles are within 2% relative error until the bucket
// cap is reached; past that the lowest buckets are merged first, so high
// quantiles stay accurate.
func QuantilesOverTime(quantiles ...float64) MetricAggregatorFactory {
	qs := append([]float64(nil), quantiles...)
	return func(labelValues []string) MetricAggregator {
		gamma := (1 + quantileSketchRelativeError) / (1 - quantileSketchRelativeError)
		return &quantilesOverTimeAggregator{
			labelValues: labelValues,
			quantiles:   qs,
			gamma:       gamma,
			lnGamma:     math.Log(gamma),
		}
	}
}

type sketchBucket struct {
	index int32
	count uint32
}

type quantilesOverTimeAggregator struct {
	lock        sync.Mutex
	labelValues []string
	quantiles   []float64
	gamma       float64
	lnGamma     float64

	buckets []sketchBucket
	zeros   uint64
	count   uint64
	max     float64
}

func (a *quantilesOverTimeAggregator) AdditionInfo() map[string]string {
	return nil
}

func (a *quantilesOverTimeAggregator) LabelValues() []string {
	return a.labelValues
}

func (a *quantilesOverTimeAggregator) Update(value float64, timestamp time.Time, additionalInfo map[string]string) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return
	}
	a.lock.Lock()
	defer a.lock.Unlock()

	if a.count == 0 || value > a.max {
		a.max = value
	}
	a.count++
	if value <= 0 {
		a.zeros++
		return
	}

	index := int32(math.Ceil(math.Log(value) / a.lnGamma))
	i := sort.Search(len(a.buckets), func(i int) bool { return a.buckets[i].index >= index })
	if i < len(a.buckets) && a.buckets[i].index == index {
		a.buckets[i].count++
		return
	}
	a.buckets = append(a.buckets, sketchBucket{})
	copy(a.buckets[i+1:], a.buckets[i:])
	a.buckets[i] = sketchBucket{index: index, count: 1}

	if len(a.buckets) > quantileSketchMaxBuckets {
		a.buckets[1].count += a.buckets[0].count
		a.buckets = a.buckets[1:]
	}
}

func (a *quantilesOverTimeAggregator) Value() []MetricValue {
	a.lock.Lock()
	defer a.lock.Unlock()

	values := make([]MetricValue, len(a.quantiles))
	for i, q := range a.quantiles {
		values[i] = MetricValue{Value: a.quantile(q)}
	}
	return values
}

func (a *quantilesOverTimeAggregator) quantile(q float64) float64 {
	if a.count == 0 {
		return 0
	}
	if q >= 1 {
		return a.max
	}
	rank := uint64(math.Ceil(q * float64(a.count)))
	if rank <= a.zeros {
		return 0
	}
	seen := a.zeros
	for _, b := range a.buckets {
		seen += uint64(b.count)
		if seen >= rank {
			// Bucket midpoint, never above the largest value seen.
			return math.Min(2*math.Pow(a.gamma, float64(b.index))/(a.gamma+1), a.max)
		}
	}
	return a.max
}
