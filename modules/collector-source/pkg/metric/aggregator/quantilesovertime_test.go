package aggregator

import (
	"math"
	"math/rand"
	"sort"
	"testing"
	"time"
)

func exactQuantile(sorted []float64, q float64) float64 {
	i := int(math.Ceil(q*float64(len(sorted)))) - 1
	if i < 0 {
		i = 0
	}
	return sorted[i]
}

func feed(agg MetricAggregator, values []float64) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i, v := range values {
		agg.Update(v, start.Add(time.Duration(i)*time.Second), nil)
	}
}

func TestQuantilesOverTime_Empty(t *testing.T) {
	agg := QuantilesOverTime(0.5, 0.99, 1)(nil)
	for _, v := range agg.Value() {
		if v.Value != 0 {
			t.Fatalf("expected 0 for an empty window, got %v", v.Value)
		}
	}
}

func TestQuantilesOverTime_SingleValue(t *testing.T) {
	agg := QuantilesOverTime(0.5, 0.95, 1)(nil)
	feed(agg, []float64{3})
	for _, v := range agg.Value() {
		if math.Abs(v.Value-3)/3 > quantileSketchRelativeError {
			t.Fatalf("got %v, want 3 within 2%%", v.Value)
		}
	}
}

func TestQuantilesOverTime_MaxIsExact(t *testing.T) {
	agg := QuantilesOverTime(1)(nil)
	feed(agg, []float64{0.2, 5.75, 1, 0})
	if got := agg.Value()[0].Value; got != 5.75 {
		t.Fatalf("got max %v, want 5.75", got)
	}
}

func TestQuantilesOverTime_ZerosAndSkippedValues(t *testing.T) {
	agg := QuantilesOverTime(0.5, 1)(nil)
	feed(agg, []float64{0, 0, 0, math.NaN(), math.Inf(1), 2})
	got := agg.Value()
	if got[0].Value != 0 {
		t.Fatalf("median of mostly zeros: got %v, want 0", got[0].Value)
	}
	if got[1].Value != 2 {
		t.Fatalf("max: got %v, want 2 (NaN and Inf ignored)", got[1].Value)
	}
}

// A 5s-on / 10s-off workload over a 10m window at 1s: the case avg+max can't describe.
func TestQuantilesOverTime_BurstyWorkload(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	values := make([]float64, 600)
	for i := range values {
		if i%15 < 5 {
			values[i] = 3.5 * (1 + 0.05*(r.Float64()*2-1))
		} else {
			values[i] = 0.1 * (1 + 0.2*(r.Float64()*2-1))
		}
	}
	quantiles := []float64{0.5, 0.9, 0.95, 0.99}
	agg := QuantilesOverTime(quantiles...)(nil)
	feed(agg, values)

	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	for i, v := range agg.Value() {
		want := exactQuantile(sorted, quantiles[i])
		if math.Abs(v.Value-want)/want > quantileSketchRelativeError {
			t.Errorf("p%v: got %v, want %v within 2%%", quantiles[i]*100, v.Value, want)
		}
	}
}

func TestQuantilesOverTime_BucketCapKeepsHighQuantiles(t *testing.T) {
	values := make([]float64, 2000)
	for i := range values {
		values[i] = 0.001 * math.Pow(1.01, float64(i)) // spans ~9 orders of magnitude
	}
	agg := QuantilesOverTime(0.95, 0.99)(nil).(*quantilesOverTimeAggregator)
	feed(agg, values)

	if len(agg.buckets) > quantileSketchMaxBuckets {
		t.Fatalf("%d buckets, cap is %d", len(agg.buckets), quantileSketchMaxBuckets)
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	for i, q := range []float64{0.95, 0.99} {
		want := exactQuantile(sorted, q)
		if got := agg.Value()[i].Value; math.Abs(got-want)/want > quantileSketchRelativeError {
			t.Errorf("p%v: got %v, want %v within 2%%", q*100, got, want)
		}
	}
}

func BenchmarkQuantilesOverTime_Update(b *testing.B) {
	agg := QuantilesOverTime(0.5, 0.95, 0.99)(nil)
	r := rand.New(rand.NewSource(1))
	values := make([]float64, 1024)
	for i := range values {
		values[i] = r.Float64() * 8
	}
	ts := time.Now()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		agg.Update(values[i&1023], ts, nil)
	}
}

func BenchmarkMaxOverTime_Update(b *testing.B) {
	agg := MaxOverTime(nil)
	ts := time.Now()
	for i := 0; i < b.N; i++ {
		agg.Update(float64(i&7), ts, nil)
	}
}
