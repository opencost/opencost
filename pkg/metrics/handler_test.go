package metrics

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/log"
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
	return newMetricsHandler(registry, registry)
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
	assert.Empty(t, logs.messages(t, "metrics handler"))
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
