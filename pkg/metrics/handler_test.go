package metrics

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	coreerrors "github.com/opencost/opencost/core/pkg/errors"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/pkg/util/httpserver"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	gatherErrorKind = "error gathering metrics:"
	encodeErrorKind = "error encoding and sending metric family:"
)

// logBuffer collects what is logged during a test.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func captureLogs(t *testing.T) *logBuffer {
	t.Helper()
	captured := &logBuffer{}
	previous := *log.GetLogger()
	logger := previous.Output(captured)
	log.SetLogger(&logger)
	t.Cleanup(func() { log.SetLogger(&previous) })
	return captured
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// messages returns the logged messages that contain substr.
func (l *logBuffer) messages(t *testing.T, substr string) []string {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()

	var found []string
	for _, line := range strings.Split(strings.TrimSpace(l.buf.String()), "\n") {
		if line == "" {
			continue
		}
		var entry struct {
			Message string `json:"message"`
		}
		require.NoError(t, json.Unmarshal([]byte(line), &entry))
		if strings.Contains(entry.Message, substr) {
			found = append(found, entry.Message)
		}
	}
	return found
}

// metricList is a collector that emits a fixed list of metrics, valid or not.
type metricList []prometheus.Metric

func (metricList) Describe(chan<- *prometheus.Desc) {}

func (m metricList) Collect(ch chan<- prometheus.Metric) {
	for _, metric := range m {
		ch <- metric
	}
}

func gauge(name, labelValue string) prometheus.Metric {
	desc := prometheus.NewDesc(name, "A test gauge.", []string{"id"}, nil)
	return prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, 1, labelValue)
}

func newTestMetricsHandler(t *testing.T, collectors ...prometheus.Collector) http.Handler {
	t.Helper()
	registry := prometheus.NewRegistry()
	for _, c := range collectors {
		require.NoError(t, registry.Register(c))
	}
	return newMetricsHandler(registry, registry, maxMetricsRequestsInFlight, metricsWriteTimeout)
}

func scrape(h http.Handler) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	h.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return recorder
}

func TestMetricsHandler_ContinuesOnCollectorError(t *testing.T) {
	invalid := prometheus.NewInvalidMetric(prometheus.NewDesc("test_invalid", "An invalid gauge.", nil, nil), errors.New("cannot be built"))

	tests := []struct {
		name string
		bad  metricList
		// wantBad is what the reply still holds of the bad collector's series.
		wantBad int
	}{
		{name: "duplicate series", bad: metricList{gauge("test_bad", "a"), gauge("test_bad", "a")}, wantBad: 1},
		{name: "invalid series", bad: metricList{invalid}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := captureLogs(t)
			h := newTestMetricsHandler(t, metricList{gauge("test_good", "a")}, tt.bad)

			first := scrape(h)
			require.Equal(t, http.StatusOK, first.Code, first.Body.String())
			assert.Contains(t, first.Body.String(), `test_good{id="a"} 1`)
			assert.Equal(t, tt.wantBad, strings.Count(first.Body.String(), `test_bad{id="a"} 1`))
			assert.NotContains(t, first.Body.String(), "test_invalid")

			second := scrape(h)
			require.Equal(t, http.StatusOK, second.Code)
			assert.Contains(t, second.Body.String(), `promhttp_metric_handler_errors_total{cause="gathering"} 1`)
			assert.Len(t, logs.messages(t, gatherErrorKind), 2)
		})
	}
}

func TestMetricsHandler_NoErrorWithoutCollectorError(t *testing.T) {
	logs := captureLogs(t)
	h := newTestMetricsHandler(t, metricList{gauge("test_good", "a"), gauge("test_good", "b")})

	scrape(h)
	reply := scrape(h)

	require.Equal(t, http.StatusOK, reply.Code)
	assert.Contains(t, reply.Body.String(), `test_good{id="b"} 1`)
	assert.Contains(t, reply.Body.String(), `promhttp_metric_handler_errors_total{cause="gathering"} 0`)
	assert.Empty(t, logs.messages(t, "metrics handler: error"))
}

func TestMetricsHandler_KeepsInstrumentation(t *testing.T) {
	h := newTestMetricsHandler(t)

	scrape(h)
	body := scrape(h).Body.String()

	assert.Contains(t, body, `promhttp_metric_handler_requests_total{code="200"} 1`)
	assert.Contains(t, body, "promhttp_metric_handler_requests_in_flight 1")
}

func TestMetricsHandler_ErrorLogIsOneShortLine(t *testing.T) {
	logs := captureLogs(t)

	// Many failed series, each with a long label value, and an error text with line breaks.
	var bad metricList
	for i := range 50 {
		value := fmt.Sprintf("%d-%s", i, strings.Repeat("v", 500))
		bad = append(bad, gauge("test_bad", value), gauge("test_bad", value))
	}
	bad = append(bad, prometheus.NewInvalidMetric(prometheus.NewDesc("test_invalid", "An invalid gauge.", nil, nil), errors.New("first\r\nsecond")))

	require.Equal(t, http.StatusOK, scrape(newTestMetricsHandler(t, bad)).Code)

	messages := logs.messages(t, gatherErrorKind)
	require.Len(t, messages, 1)
	assert.NotContains(t, messages[0], "\n")
	assert.NotContains(t, messages[0], "\r")
	assert.Contains(t, messages[0], `\n* `)
	// Quoting can lengthen what is kept, so allow for it.
	assert.Less(t, len(messages[0]), 2*maxErrorLogBytes)
}

func TestMetricsHandler_ErrorLogIsLimited(t *testing.T) {
	logs := captureLogs(t)
	h := newTestMetricsHandler(t, metricList{gauge("test_bad", "a"), gauge("test_bad", "a")})

	scrapes := maxErrorLogsPerKind + 3
	for range scrapes {
		scrape(h)
	}

	assert.Len(t, logs.messages(t, "metrics handler: "+gatherErrorKind), maxErrorLogsPerKind)
	assert.Len(t, logs.messages(t, "now at most once an hour"), 1)
	// The counter goes on counting while the log is quiet.
	assert.Contains(t, scrape(h).Body.String(), fmt.Sprintf(`promhttp_metric_handler_errors_total{cause="gathering"} %d`, scrapes))
}

func TestMetricsErrorLog_LogsAgainAfterAnHour(t *testing.T) {
	tests := []struct {
		name string
		// after is when, counted from the first five lines, the error happens again.
		after []time.Duration
		// more is how many of those are logged.
		more int
	}{
		{name: "straight away", after: []time.Duration{0}},
		{name: "just short of an hour", after: []time.Duration{time.Hour - time.Second}},
		{name: "an hour on", after: []time.Duration{time.Hour}, more: 1},
		{name: "only once within the next hour", after: []time.Duration{time.Hour, time.Hour + time.Second, 2*time.Hour - time.Second}, more: 1},
		{name: "once in every hour", after: []time.Duration{time.Hour, 2 * time.Hour, 3 * time.Hour}, more: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := captureLogs(t)
			errorLog := &metricsErrorLog{}
			start := time.Now()

			for range maxErrorLogsPerKind {
				errorLog.printlnAt(start, gatherErrorKind, "first")
			}
			for _, after := range tt.after {
				errorLog.printlnAt(start.Add(after), gatherErrorKind, "later")
			}

			assert.Len(t, logs.messages(t, "metrics handler: "+gatherErrorKind), maxErrorLogsPerKind+tt.more)
			assert.Len(t, logs.messages(t, `"later"`), tt.more)
			// The change of pace is announced once, not with every later line.
			assert.Len(t, logs.messages(t, "now at most once an hour"), 1)
		})
	}
}

// failingWriter is a client that has gone away.
type failingWriter struct{ header http.Header }

func (w failingWriter) Header() http.Header       { return w.header }
func (w failingWriter) WriteHeader(int)           {}
func (w failingWriter) Write([]byte) (int, error) { return 0, errors.New("connection reset") }

// With ContinueOnError every remaining metric family is tried after a failed write, so these
// errors need a limit too, and must not use up the one for collector errors.
func TestMetricsHandler_WriteErrorsHaveTheirOwnLimit(t *testing.T) {
	logs := captureLogs(t)

	collectors := metricList{}
	for i := range 3 * maxErrorLogsPerKind {
		collectors = append(collectors, gauge(fmt.Sprintf("test_good_%d", i), "a"))
	}
	collectors = append(collectors, gauge("test_good_0", "a"))
	h := newTestMetricsHandler(t, collectors)

	h.ServeHTTP(failingWriter{header: http.Header{}}, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	assert.Len(t, logs.messages(t, "metrics handler: "+encodeErrorKind), maxErrorLogsPerKind)

	require.Equal(t, http.StatusOK, scrape(h).Code)
	assert.Len(t, logs.messages(t, "metrics handler: "+gatherErrorKind), 2)
}

// testWait is how long a test waits for something that should happen at once.
const testWait = 10 * time.Second

// blockingCollector holds every gather until release is closed.
type blockingCollector struct {
	desc    *prometheus.Desc
	started chan struct{}
	release chan struct{}
}

func newBlockingCollector() *blockingCollector {
	return &blockingCollector{
		desc:    prometheus.NewDesc("test_blocking", "A gauge that is slow to collect.", nil, nil),
		started: make(chan struct{}, 16),
		release: make(chan struct{}),
	}
}

func (c *blockingCollector) Describe(ch chan<- *prometheus.Desc) { ch <- c.desc }

func (c *blockingCollector) Collect(ch chan<- prometheus.Metric) {
	c.started <- struct{}{}
	<-c.release
	ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, 1)
}

// assertInFlightLimit fills h with limit requests held in c and checks that one more is
// turned away, and that requests are served again once the others have finished.
func assertInFlightLimit(t *testing.T, h http.Handler, c *blockingCollector, limit int) {
	t.Helper()
	var wg sync.WaitGroup
	release := sync.OnceFunc(func() { close(c.release) })
	t.Cleanup(func() {
		release()
		wg.Wait()
	})

	start := func() <-chan *httptest.ResponseRecorder {
		done := make(chan *httptest.ResponseRecorder, 1)
		wg.Go(func() { done <- scrape(h) })
		return done
	}

	held := make([]<-chan *httptest.ResponseRecorder, 0, limit)
	for i := range limit {
		held = append(held, start())
		select {
		case <-c.started:
		case <-time.After(testWait):
			t.Fatalf("request %d did not reach the collector", i+1)
		}
	}

	select {
	case reply := <-start():
		assert.Equal(t, http.StatusServiceUnavailable, reply.Code)
		assert.Contains(t, reply.Body.String(), fmt.Sprintf("Limit of concurrent requests reached (%d)", limit))
	case <-c.started:
		t.Fatalf("request %d was let in", limit+1)
	case <-time.After(testWait):
		t.Fatal("the extra request got no reply")
	}

	release()
	for _, done := range held {
		assert.Equal(t, http.StatusOK, (<-done).Code)
	}
	assert.Equal(t, http.StatusOK, scrape(h).Code)
}

func TestMetricsHandler_InFlightLimit(t *testing.T) {
	collector := newBlockingCollector()
	registry := prometheus.NewRegistry()
	require.NoError(t, registry.Register(collector))

	assertInFlightLimit(t, newMetricsHandler(registry, registry, 1, time.Minute), collector, 1)
}

func TestNewMetricsHandler_AllowsFiveRequestsInFlight(t *testing.T) {
	collector := newBlockingCollector()
	require.NoError(t, prometheus.Register(collector))
	t.Cleanup(func() { prometheus.Unregister(collector) })

	assertInFlightLimit(t, NewMetricsHandler(), collector, 5)
}

// deadlineRecorder records the write deadlines a handler sets.
type deadlineRecorder struct {
	*httptest.ResponseRecorder
	deadlines []time.Time
}

func (r *deadlineRecorder) SetWriteDeadline(deadline time.Time) error {
	r.deadlines = append(r.deadlines, deadline)
	return nil
}

func TestNewMetricsHandler_SetsWriteDeadline(t *testing.T) {
	logs := captureLogs(t)
	recorder := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}

	before := time.Now()
	NewMetricsHandler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	after := time.Now()

	require.Len(t, recorder.deadlines, 1)
	assert.WithinRange(t, recorder.deadlines[0], before.Add(60*time.Second), after.Add(60*time.Second))
	assert.Empty(t, logs.messages(t, "no write deadline"))
}

func TestMetricsHandler_ServesWithoutWriteDeadlineSupport(t *testing.T) {
	logs := captureLogs(t)
	h := newTestMetricsHandler(t, metricList{gauge("test_good", "a")})

	// A recorder has no connection to set a deadline on.
	for range 3 {
		reply := scrape(h)
		require.Equal(t, http.StatusOK, reply.Code)
		assert.Contains(t, reply.Body.String(), `test_good{id="a"} 1`)
	}

	assert.Len(t, logs.messages(t, "no write deadline"), 1)
}

// largeCollector returns series that make a reply of about 4 MB, far more than the
// socket buffers set by newMetricsServer can take.
func largeCollector() metricList {
	padding := strings.Repeat("p", 4096)
	var series metricList
	for i := range 1000 {
		series = append(series, gauge(fmt.Sprintf("test_large_%04d", i), padding))
	}
	return series
}

// newMetricsServer serves h behind the middleware of the API server. A value is sent on the
// returned channel each time a request has been through the whole chain.
func newMetricsServer(t *testing.T, h http.Handler) (*httptest.Server, <-chan struct{}) {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle("/metrics", h)
	telemetry := ResponseMetricMiddleware(mux, NewRouteResolver(mux, nil))
	cors := httpserver.CORSMiddleware([]string{"https://ui.example.com"})(telemetry)
	chain := coreerrors.PanicHandlerMiddleware(cors)

	returned := make(chan struct{}, 16)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() { returned <- struct{}{} }()
		chain.ServeHTTP(w, r)
	}))
	server.Config.ConnState = func(conn net.Conn, state http.ConnState) {
		if tcp, ok := conn.(*net.TCPConn); ok && state == http.StateNew {
			_ = tcp.SetWriteBuffer(4096)
		}
	}
	server.Start()
	t.Cleanup(server.Close)
	return server, returned
}

// sendScrape opens a connection to server and asks for /metrics without reading the reply.
func sendScrape(t *testing.T, server *httptest.Server) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", server.Listener.Addr().String(), testWait)
	require.NoError(t, err)
	// Registered after the server's cleanup so that it runs first and frees any held write.
	t.Cleanup(func() { _ = conn.Close() })

	require.NoError(t, conn.(*net.TCPConn).SetReadBuffer(4096))
	require.NoError(t, conn.SetDeadline(time.Now().Add(testWait)))
	_, err = io.WriteString(conn, "GET /metrics HTTP/1.1\r\nHost: metrics\r\nOrigin: https://ui.example.com\r\n\r\n")
	require.NoError(t, err)
	return conn
}

func TestMetricsHandler_WriteDeadlineThroughMiddleware(t *testing.T) {
	logs := captureLogs(t)
	registry := prometheus.NewRegistry()
	require.NoError(t, registry.Register(largeCollector()))
	server, returned := newMetricsServer(t, newMetricsHandler(registry, registry, 1, 200*time.Millisecond))

	conn := sendScrape(t, server)

	select {
	case <-returned:
	case <-time.After(testWait):
		t.Fatal("the handler is still writing to a client that reads nothing")
	}
	assert.Empty(t, logs.messages(t, "no write deadline"))

	// The server closes the connection, so what the client can still read is cut short.
	reply, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err == nil {
		defer func() { _ = reply.Body.Close() }()
		_, err = io.Copy(io.Discard, reply.Body)
	}
	require.Error(t, err)
	assert.NotErrorIs(t, err, os.ErrDeadlineExceeded, "the connection was left open")
}

// A request keeps its in-flight slot until the reply is written, not only while it gathers.
func TestMetricsHandler_SlotHeldWhileReplyIsWritten(t *testing.T) {
	registry := prometheus.NewRegistry()
	require.NoError(t, registry.Register(largeCollector()))
	server, returned := newMetricsServer(t, newMetricsHandler(registry, registry, 1, time.Minute))

	stalled := sendScrape(t, server)
	// The status line shows that gathering is over and the reply is being written.
	status, err := bufio.NewReader(stalled).ReadString('\n')
	require.NoError(t, err)
	require.Contains(t, status, "200 OK")

	client := server.Client()
	client.Timeout = testWait
	reply, err := client.Get(server.URL + "/metrics")
	require.NoError(t, err)
	require.NoError(t, reply.Body.Close())
	assert.Equal(t, http.StatusServiceUnavailable, reply.StatusCode)

	require.NoError(t, stalled.Close())
	for range 2 {
		select {
		case <-returned:
		case <-time.After(testWait):
			t.Fatal("a request did not finish")
		}
	}
}

func TestMetricsHandler_ReadingClientGetsWholeReply(t *testing.T) {
	logs := captureLogs(t)
	registry := prometheus.NewRegistry()
	require.NoError(t, registry.Register(largeCollector()))
	server, _ := newMetricsServer(t, newMetricsHandler(registry, registry, 1, time.Minute))

	client := server.Client()
	client.Timeout = testWait
	reply, err := client.Get(server.URL + "/metrics")
	require.NoError(t, err)
	defer func() { _ = reply.Body.Close() }()
	body, err := io.ReadAll(reply.Body)
	require.NoError(t, err)

	assert.Equal(t, http.StatusOK, reply.StatusCode)
	assert.Contains(t, string(body), "test_large_0999{")
	assert.Empty(t, logs.messages(t, "metrics handler"))
}
