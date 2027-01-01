package prom

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/url"
	"sync/atomic"
	"testing"
	"time"
)

// blockingPromClient answers every query with an empty vector, and holds
// query number blockAt (counting from 1) until release is closed.
type blockingPromClient struct {
	blockAt int32
	entered chan struct{}
	release chan struct{}
	calls   atomic.Int32
}

func newBlockingPromClient(blockAt int32) *blockingPromClient {
	return &blockingPromClient{blockAt: blockAt, entered: make(chan struct{}), release: make(chan struct{})}
}

func (c *blockingPromClient) URL(ep string, args map[string]string) *url.URL {
	return &url.URL{Path: ep}
}

func (c *blockingPromClient) Do(ctx context.Context, req *http.Request) (*http.Response, []byte, error) {
	if c.calls.Add(1) == c.blockAt {
		close(c.entered)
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

var testClusterInfo = staticClusterInfo{"id": "cluster-one", "name": "cluster-one"}

func testPrometheusConfig(t *testing.T) *OpenCostPrometheusConfig {
	t.Helper()
	t.Setenv("PROMETHEUS_SERVER_ENDPOINT", "nowhere")
	config, err := NewOpenCostPrometheusConfigFromEnv()
	if err != nil {
		t.Fatalf("Failed to create OpenCost Prometheus config: %v", err)
	}
	return config
}

// StopRefresh must stop the refresh loop even when it is called while a
// refresh is in progress. A refresh against a Prometheus that does not answer
// retries for about a minute, so that is the common case when a caller
// releases a cluster map it no longer needs.
func TestClusterMapStopRefreshDuringRefreshStopsTheLoop(t *testing.T) {
	config := testPrometheusConfig(t)
	client := newBlockingPromClient(1)
	cm := newPrometheusClusterMap(NewContextFactory(client, config), testClusterInfo, 10*time.Millisecond)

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

// A periodic refresh that outlasts the refresh interval returns with both a
// tick and stop ready. StopRefresh during that refresh must still be the last
// refresh: the loop must not start another one for the pending tick.
func TestClusterMapStopRefreshDuringALongTickRefreshStartsNoOtherRefresh(t *testing.T) {
	config := testPrometheusConfig(t)
	const interval = 10 * time.Millisecond

	// select chooses at random between ready cases, so a single map would
	// catch an extra refresh only half the time. Run enough maps that a loop
	// which prefers the tick even once in a while fails the test.
	const maps = 20
	clients := make([]*blockingPromClient, maps)
	for i := range clients {
		// Query 1 is the refresh at start; query 2 is the first tick's.
		clients[i] = newBlockingPromClient(2)
		cm := newPrometheusClusterMap(NewContextFactory(clients[i], config), testClusterInfo, interval)
		defer cm.(*PrometheusClusterMap).StopRefresh()

		select {
		case <-clients[i].entered:
		case <-time.After(5 * time.Second):
			t.Fatal("the tick refresh never started")
		}
		// Hold the tick refresh past the next tick, so one is pending.
		time.Sleep(3 * interval)
		cm.(*PrometheusClusterMap).StopRefresh()
		close(clients[i].release)
	}

	time.Sleep(20 * interval)
	for i, c := range clients {
		if got := c.calls.Load(); got != 2 {
			t.Errorf("cluster map %d made %d queries after StopRefresh during a tick refresh", i, got-2)
		}
	}
}
