package metrics

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/opencost/opencost/core/pkg/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	// maxErrorLogsPerKind is how many times the /metrics handler logs each kind of error
	// before it slows to one line per errorLogInterval.
	maxErrorLogsPerKind = 5
	// errorLogInterval is the shortest time between two of those later lines.
	errorLogInterval = time.Hour
	// maxErrorLogBytes is how much of an error's text one of those log lines keeps.
	maxErrorLogBytes = 1024

	// maxMetricsRequestsInFlight bounds the memory that /metrics replies can hold, as each
	// request keeps what it gathered until its reply is written. Five leaves room for a pair
	// of Prometheus servers and OpenCost's own collector, with some to spare.
	maxMetricsRequestsInFlight = 5
	// metricsWriteTimeout is how long a /metrics request has, from its start, to be written.
	// The server's own write timeout is far longer for the sake of slow queries.
	metricsWriteTimeout = 60 * time.Second
)

// NewMetricsHandler returns the handler for /metrics, serving the default Prometheus registry.
func NewMetricsHandler() http.Handler {
	return newMetricsHandler(prometheus.DefaultRegisterer, prometheus.DefaultGatherer, maxMetricsRequestsInFlight, metricsWriteTimeout)
}

func newMetricsHandler(reg prometheus.Registerer, g prometheus.Gatherer, maxInFlight int, writeTimeout time.Duration) http.Handler {
	// HandlerOpts.Timeout is left unset: it buffers the reply and frees the request's
	// in-flight slot before the reply has been written.
	handler := promhttp.InstrumentMetricHandler(reg, promhttp.HandlerFor(g, promhttp.HandlerOpts{
		// A collector error leaves out only the series it concerns. The reply is still a 200,
		// so the log and promhttp_metric_handler_errors_total are what show the error.
		ErrorHandling:       promhttp.ContinueOnError,
		ErrorLog:            &metricsErrorLog{},
		Registry:            reg,
		MaxRequestsInFlight: maxInFlight,
	}))
	return withWriteDeadline(handler, writeTimeout)
}

// withWriteDeadline closes the connection of a request whose reply is not written in time, so
// that a client which stops reading cannot keep the reply in memory.
func withWriteDeadline(next http.Handler, timeout time.Duration) http.Handler {
	var logFailure sync.Once

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(timeout)); err != nil {
			logFailure.Do(func() {
				log.Warnf("metrics handler: no write deadline of its own, only the server's write timeout applies: %s", err)
			})
		}
		next.ServeHTTP(w, r)
	})
}

// metricsErrorLog writes the errors of the /metrics handler to the log. Their text holds label
// values that workloads choose and lists every series that failed, so it is quoted to stay on
// one line, cut short, and after the first few times logged only now and then.
type metricsErrorLog struct {
	mu     sync.Mutex
	logged map[string]int
	last   map[string]time.Time
}

// Println implements promhttp.Logger. The first argument is promhttp's fixed description of
// what failed, and each description has its own limit. The rest is the error.
func (l *metricsErrorLog) Println(v ...any) {
	l.printlnAt(time.Now(), v...)
}

// printlnAt is Println for an error that happened at now.
func (l *metricsErrorLog) printlnAt(now time.Time, v ...any) {
	if len(v) == 0 {
		return
	}
	kind := fmt.Sprint(v[0])

	n, ok := l.count(kind, now)
	if !ok {
		return
	}

	detail := strings.TrimSuffix(fmt.Sprintln(v[1:]...), "\n")
	if len(detail) > maxErrorLogBytes {
		detail = strings.ToValidUTF8(detail[:maxErrorLogBytes], "") + "..."
	}
	log.Warnf("metrics handler: %s %q", kind, detail)

	if n == maxErrorLogsPerKind {
		log.Warnf("metrics handler: %q logged %d times, now at most once an hour; see promhttp_metric_handler_errors_total", kind, n)
	}
}

// count reports whether an error of this kind is to be logged at now and, if it is, how
// many of its kind have been logged including this one.
func (l *metricsErrorLog) count(kind string, now time.Time) (int, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.logged == nil {
		l.logged = map[string]int{}
		l.last = map[string]time.Time{}
	}
	if l.logged[kind] >= maxErrorLogsPerKind && now.Sub(l.last[kind]) < errorLogInterval {
		return 0, false
	}
	l.logged[kind]++
	l.last[kind] = now
	return l.logged[kind], true
}
