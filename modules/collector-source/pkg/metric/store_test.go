package metric

import (
	"context"
	"errors"
	"testing"

	"github.com/opencost/opencost/modules/collector-source/pkg/metric/aggregator"
)

func TestInMemoryMetricStoreQueryContextAlreadyCanceled(t *testing.T) {
	store := NewInMemoryMetricStore().(*InMemoryMetricStore)
	collector := NewMetricCollector("test", "test_metric", nil, aggregator.AverageOverTime, nil)
	if err := store.Register(collector); err != nil {
		t.Fatalf("registering collector: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := store.QueryContext(ctx, "test")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context cancellation, got %v", err)
	}
}
