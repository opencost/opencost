package prom

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// blockingPromClient answers every query with an empty vector, and holds the
// first query until release is closed.
type blockingPromClient struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	calls   atomic.Int32
}

func (c *blockingPromClient) URL(ep string, args map[string]string) *url.URL {
	return &url.URL{Path: ep}
}

func (c *blockingPromClient) Do(ctx context.Context, req *http.Request) (*http.Response, []byte, error) {
	c.calls.Add(1)
	first := false
	c.once.Do(func() {
		first = true
		close(c.entered)
	})
	if first {
		<-c.release
	}
	body := []byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`)
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(body)),
	}, body, nil
}

type staticClusterInfo map[string]string

func (s staticClusterInfo) GetClusterInfo() map[string]string { return s }

// StopRefresh must stop the refresh loop even when it is called while a
// refresh is in progress. A refresh against a Prometheus that does not answer
// retries for about a minute, so that is the common case when a caller
// releases a cluster map it no longer needs.
func TestClusterMapStopRefreshDuringRefreshStopsTheLoop(t *testing.T) {
	t.Setenv("PROMETHEUS_SERVER_ENDPOINT", "nowhere")
	config, err := NewOpenCostPrometheusConfigFromEnv()
	if err != nil {
		t.Fatalf("Failed to create OpenCost Prometheus config: %v", err)
	}
	client := &blockingPromClient{entered: make(chan struct{}), release: make(chan struct{})}
	cip := staticClusterInfo{"id": "cluster-one", "name": "cluster-one"}

	cm := newPrometheusClusterMap(NewContextFactory(client, config), cip, 10*time.Millisecond)

	select {
	case <-client.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the first refresh never started")
	}
	cm.(*PrometheusClusterMap).StopRefresh()
	close(client.release)

	// Let the in-progress refresh finish. A loop that is still running would
	// refresh again every 10ms from here.
	time.Sleep(100 * time.Millisecond)
	settled := client.calls.Load()
	time.Sleep(200 * time.Millisecond)
	if got := client.calls.Load(); got != settled {
		t.Fatalf("cluster map made %d more queries after StopRefresh", got-settled)
	}

	// A second call must be harmless.
	cm.(*PrometheusClusterMap).StopRefresh()
}
