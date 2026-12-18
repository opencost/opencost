package source

import "context"

// ContextualMetricsQuerier is implemented by metrics queriers that can bind
// backend work to a caller context. It is intentionally separate from
// MetricsQuerier so third-party implementations remain source compatible.
type ContextualMetricsQuerier interface {
	WithContext(context.Context) MetricsQuerier
}

// WithMetricsContext binds a context when the querier supports it. Existing
// implementations that do not support contexts continue to work unchanged.
func WithMetricsContext(ctx context.Context, querier MetricsQuerier) MetricsQuerier {
	if querier == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if contextual, ok := querier.(ContextualMetricsQuerier); ok {
		return contextual.WithContext(ctx)
	}
	return querier
}
