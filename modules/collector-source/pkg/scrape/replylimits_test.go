package scrape

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/kubecost/events"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/modules/collector-source/pkg/event"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric/aggregator"
	"github.com/opencost/opencost/modules/collector-source/pkg/scrape/target"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// maxBodyReads ends every reply read through a bodyTarget, so that a scraper which reads on after an error, or past a
// limit, fails the test instead of using up the memory.
const maxBodyReads = 300

// bodyTarget is a target whose reply records how much of it was read and whether it was closed.
type bodyTarget struct {
	reader io.Reader
	reads  atomic.Int64
	read   atomic.Int64
	closed atomic.Bool
}

func newBodyTarget(reply string) *bodyTarget {
	return &bodyTarget{reader: strings.NewReader(reply)}
}

func (t *bodyTarget) Load() (io.Reader, error) { return t, nil }

func (t *bodyTarget) Read(p []byte) (int, error) {
	if t.reads.Add(1) > maxBodyReads {
		return 0, io.EOF
	}
	n, err := t.reader.Read(p)
	t.read.Add(int64(n))
	return n, err
}

func (t *bodyTarget) Close() error {
	t.closed.Store(true)
	if closer, ok := t.reader.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}

// endlessReply repeats a comment line, which the parser does not keep, so that reading a lot of it costs little memory.
type endlessReply struct{ offset int }

func (r *endlessReply) Read(p []byte) (int, error) {
	const line = "# still going\n"
	for i := range p {
		p[i] = line[r.offset]
		r.offset = (r.offset + 1) % len(line)
	}
	return len(p), nil
}

const (
	normalReply = `kubecost_pod_network_egress_bytes_total{pod_name="normal"} 7` + "\n"

	firstLine  = `kubecost_pod_network_egress_bytes_total{pod_name="first"} 1234567` + "\n"
	secondLine = `kubecost_pod_network_egress_bytes_total{pod_name="second"} 7654321` + "\n"
	twoLines   = firstLine + secondLine
)

var scrapeSeq atomic.Int64

// uniqueName keeps the events and the deduplicated log lines of one test run apart from those of any other.
func uniqueName(t *testing.T) string {
	return fmt.Sprintf("%s-%d", t.Name(), scrapeSeq.Add(1))
}

// scrapeWithEvent runs one scrape, failing the test if it does not return in time, and returns the updates along with
// the scrape event it dispatched.
func scrapeWithEvent(t *testing.T, s *TargetScraper) ([]metric.Update, event.ScrapeEvent) {
	t.Helper()
	// The filter keeps its own copy of the name, because a test that scrapes again renames the scraper.
	name := uniqueName(t)
	s.name = name

	eventCh := make(chan event.ScrapeEvent, 1)
	dispatcher := events.GlobalDispatcherFor[event.ScrapeEvent]()
	id := dispatcher.AddFilteredEventHandler(
		func(e event.ScrapeEvent) { eventCh <- e },
		func(e event.ScrapeEvent) bool { return e.ScraperName == name },
	)
	t.Cleanup(func() { dispatcher.RemoveEventHandler(id) })

	updatesCh := make(chan []metric.Update, 1)
	go func() { updatesCh <- s.Scrape() }()

	var updates []metric.Update
	select {
	case updates = <-updatesCh:
	case <-time.After(15 * time.Second):
		require.FailNow(t, "scrape did not return")
	}
	select {
	case e := <-eventCh:
		return updates, e
	case <-time.After(5 * time.Second):
		require.FailNow(t, "no scrape event")
		return nil, event.ScrapeEvent{}
	}
}

func podNames(updates []metric.Update) []string {
	var names []string
	for _, update := range updates {
		names = append(names, update.Labels["pod_name"])
	}
	return names
}

func limitedScraper(limit int, targets ...target.ScrapeTarget) *TargetScraper {
	s := newNetworkTargetScraper(target.NewDefaultTargetProvider(targets...))
	s.maxReplyBytes = int64(limit)
	return s
}

func TestScrapeReplyWithinLimit(t *testing.T) {
	tests := map[string]struct {
		limit int
		wrap  func(io.Reader) io.Reader
	}{
		"exactly at the limit":            {limit: len(twoLines)},
		"one byte under the limit":        {limit: len(twoLines) + 1},
		"at the limit, one byte per read": {limit: len(twoLines), wrap: iotest.OneByteReader},
		"at the limit, EOF with the data": {limit: len(twoLines), wrap: iotest.DataErrReader},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			body := newBodyTarget(twoLines)
			if tt.wrap != nil {
				body.reader = tt.wrap(body.reader)
			}

			updates, e := scrapeWithEvent(t, limitedScraper(tt.limit, body))

			assert.Equal(t, []string{"first", "second"}, podNames(updates))
			assert.Empty(t, e.Errors)
			assert.True(t, body.closed.Load(), "body not closed")
		})
	}
}

func TestScrapeReplyOverLimit(t *testing.T) {
	// Each limit cuts the reply at a different place after a complete first line.
	cutAt := func(marker string, offset int) int {
		return len(firstLine) + strings.Index(secondLine, marker) + offset
	}
	tests := map[string]struct {
		limit int
		wrap  func(io.Reader) io.Reader
	}{
		"one byte over the limit":     {limit: len(twoLines) - 1},
		"one byte over, byte by byte": {limit: len(twoLines) - 1, wrap: iotest.OneByteReader},
		"cut at the end of a line":    {limit: len(firstLine)},
		"cut in a metric name":        {limit: cutAt("network", 3)},
		"cut in a label name":         {limit: cutAt("pod_name", 3)},
		"cut in a label value":        {limit: cutAt("second", 3)},
		"cut in a number":             {limit: cutAt("7654321", 3)},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			over := newBodyTarget(twoLines)
			if tt.wrap != nil {
				over.reader = tt.wrap(over.reader)
			}
			normal := newBodyTarget(normalReply)
			require.LessOrEqual(t, len(normalReply), tt.limit)

			updates, e := scrapeWithEvent(t, limitedScraper(tt.limit, over, normal))

			assert.Equal(t, []string{"normal"}, podNames(updates))
			assert.Equal(t, 2, e.Targets)
			require.Len(t, e.Errors, 1)
			assert.ErrorContains(t, e.Errors[0], fmt.Sprintf("larger than %d bytes", tt.limit))
			assert.Equal(t, int64(tt.limit+1), over.read.Load(), "bytes read from the oversized reply")
			assert.True(t, over.closed.Load(), "body not closed")
			assert.True(t, normal.closed.Load(), "body not closed")
		})
	}
}

func TestScrapeEndlessReply(t *testing.T) {
	const limit = 1024
	endless := &bodyTarget{reader: &endlessReply{}}

	updates, e := scrapeWithEvent(t, limitedScraper(limit, endless, newBodyTarget(normalReply)))

	assert.Equal(t, []string{"normal"}, podNames(updates))
	assert.Len(t, e.Errors, 1)
	assert.Equal(t, int64(limit+1), endless.read.Load(), "bytes read from the endless reply")
	assert.True(t, endless.closed.Load(), "body not closed")
}

func TestScrapeBrokenReply(t *testing.T) {
	broken := errors.New("connection reset")
	// brokenAfter returns data, and then the same error on every read, as a reply does whose connection broke.
	brokenAfter := func(data string) io.Reader {
		return io.MultiReader(strings.NewReader(data), iotest.ErrReader(broken))
	}
	tests := map[string]struct {
		limit  int
		reader io.Reader
	}{
		"after some data":                 {limit: 4096, reader: brokenAfter(twoLines)},
		"with the last data":              {limit: 4096, reader: iotest.DataErrReader(brokenAfter(twoLines))},
		"before any data":                 {limit: 4096, reader: brokenAfter("")},
		"in the middle of a line":         {limit: 4096, reader: brokenAfter(twoLines[:len(twoLines)-4])},
		"once the limit has been used up": {limit: len(twoLines), reader: brokenAfter(twoLines)},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			body := &bodyTarget{reader: tt.reader}

			updates, e := scrapeWithEvent(t, limitedScraper(tt.limit, body, newBodyTarget(normalReply)))

			assert.Equal(t, []string{"normal"}, podNames(updates))
			require.Len(t, e.Errors, 1)
			assert.ErrorIs(t, e.Errors[0], broken)
			assert.Less(t, body.reads.Load(), int64(10), "reads of the broken reply")
			assert.True(t, body.closed.Load(), "body not closed")
		})
	}
}

func TestScrapeTruncatedHTTPReply(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// The server closes the connection when the handler returns without having sent the length it declared.
		w.Header().Set("Content-Length", "1000")
		_, _ = io.WriteString(w, twoLines)
	}))
	t.Cleanup(srv.Close)

	reply, err := target.NewUrlTarget(srv.URL).Load()
	require.NoError(t, err)
	body := &bodyTarget{reader: reply}

	updates, e := scrapeWithEvent(t, limitedScraper(4096, body, newBodyTarget(normalReply)))

	assert.Equal(t, []string{"normal"}, podNames(updates))
	require.Len(t, e.Errors, 1)
	assert.ErrorIs(t, e.Errors[0], io.ErrUnexpectedEOF)
	assert.Less(t, body.reads.Load(), int64(10), "reads of the truncated reply")
	assert.True(t, body.closed.Load(), "body not closed")
}

var invalidValues = []string{"-1", "-1e-9", "NaN", "+Inf", "Inf", "-Inf"}

func TestScrapeNetworkDiscardsReplyWithInvalidSample(t *testing.T) {
	for _, metricName := range []string{metric.KubecostPodNetworkEgressBytesTotal, metric.KubecostPodNetworkIngressBytesTotal} {
		for _, value := range invalidValues {
			t.Run(metricName+" "+value, func(t *testing.T) {
				reply := twoLines + metricName + `{pod_name="bad"} ` + value + "\n" + twoLines
				invalid := newBodyTarget(reply)
				s := newNetworkTargetScraper(target.NewDefaultTargetProvider(invalid, newBodyTarget(normalReply)))
				assert.Equal(t, int64(4<<20), s.maxReplyBytes)

				updates, e := scrapeWithEvent(t, s)

				assert.Equal(t, []string{"normal"}, podNames(updates))
				assert.Equal(t, 2, e.Targets)
				require.Len(t, e.Errors, 1)
				assert.ErrorContains(t, e.Errors[0], "negative, NaN or infinite sample")
				assert.True(t, invalid.closed.Load(), "body not closed")
			})
		}
	}
}

func TestScrapeDCGMDropsInvalidSamples(t *testing.T) {
	var reply strings.Builder
	for i, value := range append([]string{"0", "0.5", "3e9"}, invalidValues...) {
		fmt.Fprintf(&reply, "%s{pod_name=\"%d_%s\"} %s\n", metric.DCGMFIPROFGRENGINEACTIVE, i, value, value)
	}
	fmt.Fprintf(&reply, "%s{pod_name=\"last\"} 1\n", metric.DCGMFIDEVDECUTIL)
	s := newDCGMTargetScraper(target.NewDefaultTargetProvider(target.NewStringTarget(reply.String())), nil)
	assert.Equal(t, int64(4<<20), s.maxReplyBytes)

	updates, e := scrapeWithEvent(t, s)

	assert.Equal(t, []string{"0_0", "1_0.5", "2_3e9", "last"}, podNames(updates))
	assert.Empty(t, e.Errors, "dropped samples are not a scrape error")
}

func TestScrapeIgnoresInvalidValuesOfOtherMetrics(t *testing.T) {
	constructors := map[string]struct {
		metric      string
		constructor func(target.TargetProvider) *TargetScraper
	}{
		"dcgm": {
			metric: metric.DCGMFIPROFGRENGINEACTIVE,
			constructor: func(p target.TargetProvider) *TargetScraper {
				return newDCGMTargetScraper(p, nil)
			},
		},
		"network": {
			metric:      metric.KubecostPodNetworkIngressBytesTotal,
			constructor: newNetworkTargetScraper,
		},
	}
	for name, tt := range constructors {
		t.Run(name, func(t *testing.T) {
			var reply strings.Builder
			for _, value := range invalidValues {
				fmt.Fprintf(&reply, "some_other_metric %s\n", value)
			}
			fmt.Fprintf(&reply, "%s{pod_name=\"kept\"} 1\n", tt.metric)
			s := tt.constructor(target.NewDefaultTargetProvider(target.NewStringTarget(reply.String())))

			updates, e := scrapeWithEvent(t, s)

			assert.Equal(t, []string{"kept"}, podNames(updates))
			assert.Empty(t, e.Errors)
		})
	}
}

// Two series of one pod are summed into one counter, so the total must not move when one of them is bad for one scrape.
func TestScrapeNetworkIncreaseAcrossInvalidSample(t *testing.T) {
	// The same definition as collector.NewPodNetworkIngressBytesMetricCollector, which cannot be imported here because
	// that package imports this one.
	store := metric.NewInMemoryMetricStore()
	require.NoError(t, store.Register(metric.NewMetricCollector(
		metric.PodNetworkIngressBytesID,
		metric.KubecostPodNetworkIngressBytesTotal,
		[]string{
			source.UIDLabel,
			source.NatGatewayLabel,
			source.ServiceLabel,
			source.SameZoneLabel,
			source.SameRegionLabel,
			source.InternetLabel,
		},
		aggregator.Increase,
		func(labels map[string]string) bool { return labels[source.UIDLabel] != "" },
	)))

	series := func(uid, podName, value string) string {
		return fmt.Sprintf("%s{%s=%q,pod_name=%q} %s\n",
			metric.KubecostPodNetworkIngressBytesTotal, source.UIDLabel, uid, podName, value)
	}
	// Each scrape has one reply from the node of pod a and one from the node of pod b.
	scrapes := [][]string{
		{series("a", "x", "100") + series("a", "y", "100"), series("b", "x", "50")},
		{series("a", "x", "NaN") + series("a", "y", "101"), series("b", "x", "52")},
		{series("a", "x", "103") + series("a", "y", "103"), series("b", "x", "55")},
	}

	s := newNetworkTargetScraper(nil)
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i, replies := range scrapes {
		var targets []target.ScrapeTarget
		for _, reply := range replies {
			targets = append(targets, target.NewStringTarget(reply))
		}
		s.targetProvider = target.NewDefaultTargetProvider(targets...)

		updates, _ := scrapeWithEvent(t, s)

		for _, u := range updates {
			store.Update(u.Name, u.Labels, u.Value, start.Add(time.Duration(i)*time.Minute), u.AdditionalInfo)
		}
	}

	results, err := store.Query(metric.PodNetworkIngressBytesID)
	require.NoError(t, err)
	increases := map[string]float64{}
	for _, result := range results {
		require.Len(t, result.Values, 1)
		increases[result.MetricLabels[source.UIDLabel]] = result.Values[0].Value
	}
	assert.Equal(t, map[string]float64{"a": 6, "b": 5}, increases)
}

func TestScrapeWithoutReplyLimits(t *testing.T) {
	s := newOpencostTargetScraper(nil)
	assert.Zero(t, s.maxReplyBytes)
	assert.Equal(t, keepSample, s.onInvalidSample)

	// Larger than the limit of the label-selected scrapers.
	const filler = "# filler\n"
	reply := strings.Repeat(filler, (4<<20)/len(filler)+1) +
		metric.NodeGPUCount + "{node=\"negative\"} -1\n" +
		metric.NodeGPUCount + "{node=\"nan\"} NaN\n"
	require.Greater(t, len(reply), 4<<20)
	s.targetProvider = target.NewDefaultTargetProvider(target.NewStringTarget(reply))

	updates, e := scrapeWithEvent(t, s)

	require.Len(t, updates, 2)
	assert.Equal(t, -1.0, updates[0].Value)
	assert.True(t, math.IsNaN(updates[1].Value))
	assert.Empty(t, e.Errors)
}

// logBuffer collects log lines, which targets write concurrently.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func captureLog(t *testing.T) *logBuffer {
	t.Helper()
	previous := *log.GetLogger()
	t.Cleanup(func() { log.SetLogger(&previous) })

	out := &logBuffer{}
	logger := previous.Output(out)
	log.SetLogger(&logger)
	return out
}

// invalidDCGMSample has a label value that must not reach the log.
const invalidDCGMSample = `DCGM_FI_PROF_GR_ENGINE_ACTIVE{pod_name="from_the_pod"} -1` + "\n"

func dcgmScraper(replies ...string) *TargetScraper {
	var targets []target.ScrapeTarget
	for _, reply := range replies {
		targets = append(targets, target.NewStringTarget(reply))
	}
	return newDCGMTargetScraper(target.NewDefaultTargetProvider(targets...), nil)
}

func networkScraper(replies ...string) *TargetScraper {
	var targets []target.ScrapeTarget
	for _, reply := range replies {
		targets = append(targets, target.NewStringTarget(reply))
	}
	return limitedScraper(256, targets...)
}

func TestScrapeReplyLimitLogging(t *testing.T) {
	const invalidNetworkSample = `kubecost_pod_network_egress_bytes_total{pod_name="from_the_pod"} -1` + "\n"

	tests := map[string]struct {
		scraper  *TargetScraper
		want     string
		level    string
		wantLogs int
	}{
		"one warning with the count for all targets": {
			scraper:  dcgmScraper(invalidDCGMSample+invalidDCGMSample, invalidDCGMSample),
			want:     "dropped 3 negative, NaN or infinite samples",
			level:    "warn",
			wantLogs: 1,
		},
		"one error for a reply with invalid samples": {
			scraper:  networkScraper(invalidNetworkSample+invalidNetworkSample, normalReply),
			want:     "negative, NaN or infinite sample, discarded",
			level:    "error",
			wantLogs: 1,
		},
		"one error for an oversized reply": {
			scraper:  networkScraper(strings.Repeat(normalReply, 10), normalReply),
			want:     "larger than 256 bytes",
			level:    "error",
			wantLogs: 1,
		},
		"nothing for a normal reply": {
			scraper: networkScraper(normalReply),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			out := captureLog(t)

			scrapeWithEvent(t, tt.scraper)

			lines := strings.Split(strings.TrimSpace(out.String()), "\n")
			if tt.wantLogs == 0 {
				assert.Empty(t, out.String())
				return
			}
			require.Len(t, lines, tt.wantLogs, out.String())
			assert.Contains(t, lines[0], tt.want)
			assert.Contains(t, lines[0], tt.scraper.name)
			assert.Contains(t, lines[0], fmt.Sprintf("%q:%q", "level", tt.level))
			assert.NotContains(t, lines[0], "from_the_pod")
		})
	}
}

func TestScrapeDroppedSampleWarningIsLimited(t *testing.T) {
	s := dcgmScraper(invalidDCGMSample)
	// The log package counts repeats for the life of the process, so each run needs its own scraper name.
	s.name = uniqueName(t)
	out := captureLog(t)

	for range 8 {
		s.Scrape()
	}

	assert.Equal(t, 5, strings.Count(out.String(), `"level":"warn"`), out.String())
	assert.Contains(t, out.String(), "suppressing future logs")
}
