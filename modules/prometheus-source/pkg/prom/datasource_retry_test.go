package prom

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/source"
)

// The caller retries creating the data source while Prometheus is unavailable,
// for example while it is still starting, so that error must be retryable.
func TestNewPrometheusDataSourceUnavailableIsRetryable(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "Service Unavailable", http.StatusServiceUnavailable)
	}))
	defer server.Close()

	config := &OpenCostPrometheusConfig{
		ServerEndpoint: server.URL,
		ClientConfig: &PrometheusClientConfig{
			Timeout:          5 * time.Second,
			KeepAlive:        5 * time.Second,
			QueryConcurrency: 1,
		},
	}

	_, err := NewPrometheusDataSource(nil, config)
	if err == nil {
		t.Fatal("NewPrometheusDataSource() returned no error for an unavailable Prometheus")
	}
	if !source.IsRetryable(err) {
		t.Errorf("source.IsRetryable(%q) = false, want true", err)
	}
}
