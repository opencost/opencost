package prom

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/source"
	prometheus "github.com/prometheus/client_golang/api"
	"github.com/rs/zerolog"
	zerologger "github.com/rs/zerolog/log"
)

// realPrometheusWarningReply is the unedited reply of prom/prometheus:v3.5.0 to the
// instant query quantile(9, up).
const realPrometheusWarningReply = `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1798495647.475,"+Inf"]}]},"warnings":["PromQL warning: quantile value should be between 0 and 1, got 9 (1:10)"]}`

const noStoreWarning = "No StoreAPIs matched for this query"

type warningQueryKind struct {
	name      string
	data      string
	emptyData string
	async     func(ctx *Context) source.QueryResultsChan
	sync      func(ctx *Context) ([]*source.QueryResult, []string, error)
}

func warningQueryKinds() []warningQueryKind {
	start := time.Unix(1700000000, 0).UTC()
	end := start.Add(time.Hour)

	return []warningQueryKind{
		{
			name:      "instant",
			data:      `"data":{"resultType":"vector","result":[{"metric":{"job":"a"},"value":[1700000000,"1"]}]}`,
			emptyData: `"data":{"resultType":"vector","result":[]}`,
			async: func(ctx *Context) source.QueryResultsChan {
				return ctx.QueryAtTime("up", end)
			},
			sync: func(ctx *Context) ([]*source.QueryResult, []string, error) {
				return ctx.QuerySync("up")
			},
		},
		{
			name:      "range",
			data:      `"data":{"resultType":"matrix","result":[{"metric":{"job":"a"},"values":[[1700000000,"1"],[1700003600,"2"]]}]}`,
			emptyData: `"data":{"resultType":"matrix","result":[]}`,
			async: func(ctx *Context) source.QueryResultsChan {
				return ctx.QueryRange("up", start, end, time.Hour)
			},
			sync: func(ctx *Context) ([]*source.QueryResult, []string, error) {
				return ctx.QueryRangeSync("up", start, end, time.Hour)
			},
		},
	}
}

func newReplyContext(t *testing.T, body string) *Context {
	t.Helper()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)

	client, err := prometheus.NewClient(prometheus.Config{Address: server.URL})
	if err != nil {
		t.Fatalf("creating client: %v", err)
	}

	return NewContext(client, &OpenCostPrometheusConfig{ClusterLabel: "cluster_id", JobName: "a"})
}

func TestQueryWarnings(t *testing.T) {
	cases := []struct {
		name string
		// warnings is the literal JSON that follows the data in the reply.
		warnings    string
		emptyResult bool
		want        []string
	}{
		{
			name:     "ordinary warning",
			warnings: `,"warnings":["store is unavailable"]`,
			want:     []string{"store is unavailable"},
		},
		{
			name:     "no StoreAPIs warning",
			warnings: `,"warnings":["` + noStoreWarning + `"]`,
			want:     []string{noStoreWarning},
		},
		{
			name:     "no StoreAPIs warning after another",
			warnings: `,"warnings":["store is unavailable","` + noStoreWarning + `"]`,
			want:     []string{"store is unavailable", noStoreWarning},
		},
		{
			name:        "no StoreAPIs warning with an empty result",
			warnings:    `,"warnings":["` + noStoreWarning + `"]`,
			emptyResult: true,
			want:        []string{noStoreWarning},
		},
		{name: "no warnings key", warnings: ``},
		{name: "empty list", warnings: `,"warnings":[]`},
		{name: "null", warnings: `,"warnings":null`},
		{name: "not a list", warnings: `,"warnings":"store is unavailable"`},
		{
			name:     "non-string entries are skipped",
			warnings: `,"warnings":["first",7,null,{"a":"b"},"second"]`,
			want:     []string{"first", "second"},
		},
	}

	check := func(t *testing.T, kind warningQueryKind, body string, wantResults int, want []string) {
		t.Helper()

		ctx := newReplyContext(t, body)

		results, err := kind.async(ctx).Await()
		if err != nil || len(results) != wantResults {
			t.Errorf("Await() = %d results, error %v, want %d and no error", len(results), err, wantResults)
		}
		if ctx.HasErrors() || ctx.ErrorCollection() != nil {
			t.Errorf("ErrorCollection() = %v, want nil", ctx.ErrorCollection())
		}

		var collected []string
		for _, w := range ctx.Warnings() {
			collected = append(collected, w.Warnings...)
		}
		if !slices.Equal(collected, want) {
			t.Errorf("collected warnings = %q, want %q", collected, want)
		}

		results, returned, err := kind.sync(ctx)
		if err != nil || len(results) != wantResults {
			t.Errorf("sync = %d results, error %v, want %d and no error", len(results), err, wantResults)
		}
		if !slices.Equal(returned, want) {
			t.Errorf("returned warnings = %q, want %q", returned, want)
		}
	}

	for _, kind := range warningQueryKinds() {
		t.Run(kind.name, func(t *testing.T) {
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					data, wantResults := kind.data, 1
					if tc.emptyResult {
						data, wantResults = kind.emptyData, 0
					}
					body := `{"status":"success",` + data + tc.warnings + `}`
					check(t, kind, body, wantResults, tc.want)
				})
			}
		})
	}

	t.Run("real Prometheus reply", func(t *testing.T) {
		want := []string{"PromQL warning: quantile value should be between 0 and 1, got 9 (1:10)"}
		check(t, warningQueryKinds()[0], realPrometheusWarningReply, 1, want)
	})
}

// The startup check exits the process if it fails.
func TestValidateWithNoStoreWarning(t *testing.T) {
	ctx := newReplyContext(t, `{"status":"success",`+warningQueryKinds()[0].data+`,"warnings":["`+noStoreWarning+`"]}`)

	metadata, err := Validate(ctx.Client, ctx.config)
	if err != nil {
		t.Fatalf("Validate() error = %v", err)
	}
	if !metadata.Running || !metadata.KubecostDataExists {
		t.Errorf("Validate() = %+v, want running with data", *metadata)
	}
}

// inNewProcess runs test in a new copy of the test binary. The log deduplication
// count is shared by the whole process and cannot be reset, so a test of the log
// limit would otherwise depend on which tests ran before it.
func inNewProcess(t *testing.T, test func(t *testing.T)) {
	t.Helper()

	const env = "PROM_WARNING_TEST"
	if os.Getenv(env) == t.Name() {
		test(t)
		return
	}

	parts := strings.Split(t.Name(), "/")
	for i, part := range parts {
		parts[i] = "^" + regexp.QuoteMeta(part) + "$"
	}

	cmd := exec.Command(os.Args[0], "-test.run="+strings.Join(parts, "/"), "-test.v", "-test.timeout=30s")
	cmd.Env = append(os.Environ(), env+"="+t.Name())
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "--- PASS: "+t.Name()) {
		t.Errorf("test in new process: %v\n%s", err, out)
	}
}

// captureLogs sends the log to a buffer through the console writer that OpenCost
// uses by default, which prints a message as it is given.
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()

	var logs bytes.Buffer
	previousLogger, previousLevel := zerologger.Logger, zerolog.GlobalLevel()
	zerologger.Logger = zerolog.New(zerolog.ConsoleWriter{Out: &logs, NoColor: true})
	zerolog.SetGlobalLevel(zerolog.DebugLevel)
	t.Cleanup(func() {
		zerologger.Logger = previousLogger
		zerolog.SetGlobalLevel(previousLevel)
	})

	return &logs
}

// countLines counts the lines of the log that have the level and contain text.
func countLines(logs *bytes.Buffer, level, text string) int {
	count := 0
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, level) && strings.Contains(line, text) {
			count++
		}
	}
	return count
}

// queryWithWarning runs the query the given number of times against a reply that
// carries the warning. warning is the content of a JSON string.
func queryWithWarning(t *testing.T, kind warningQueryKind, warning string, times int) {
	t.Helper()

	ctx := newReplyContext(t, `{"status":"success",`+kind.data+`,"warnings":["`+warning+`"]}`)
	for i := 0; i < times; i++ {
		if _, _, err := kind.sync(ctx); err != nil {
			t.Fatalf("query error = %v", err)
		}
	}
}

const (
	// The percent verbs check that the warning is never used as a format string.
	ordinaryWarning = "100% of %s stores failed"
	ordinaryLine    = `fetching query 'up': "100% of %s stores failed"`
	noStoreLine     = "fetching query 'up': no Thanos store matched, so the result may be incomplete"
)

func TestQueryWarningLogLimit(t *testing.T) {
	for _, kind := range warningQueryKinds() {
		t.Run(kind.name, func(t *testing.T) {
			t.Run("ordinary warning", func(t *testing.T) {
				inNewProcess(t, func(t *testing.T) {
					logs := captureLogs(t)
					queryWithWarning(t, kind, ordinaryWarning, 20)

					// the line that reports the suppression is at info level
					if got := countLines(logs, "WRN", ordinaryLine); got != 5 {
						t.Errorf("%d warning lines for 20 queries, want 5\n%s", got, logs)
					}
					if got := countLines(logs, "DBG", ordinaryLine); got != 20 {
						t.Errorf("%d debug lines for 20 queries, want 20\n%s", got, logs)
					}
				})
			})

			t.Run("no StoreAPIs warning", func(t *testing.T) {
				inNewProcess(t, func(t *testing.T) {
					logs := captureLogs(t)
					queryWithWarning(t, kind, noStoreWarning, 20)

					if got := countLines(logs, "WRN", noStoreLine); got != 5 {
						t.Errorf("%d warning lines for 20 queries, want 5\n%s", got, logs)
					}
				})
			})
		})
	}
}

func TestQueryWarningLogLimitsAreSeparate(t *testing.T) {
	cases := []struct {
		name     string
		first    string
		then     string
		thenLine string
	}{
		{name: "no StoreAPIs after others", first: ordinaryWarning, then: noStoreWarning, thenLine: noStoreLine},
		{name: "others after no StoreAPIs", first: noStoreWarning, then: ordinaryWarning, thenLine: ordinaryLine},
	}

	for _, kind := range warningQueryKinds() {
		t.Run(kind.name, func(t *testing.T) {
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					inNewProcess(t, func(t *testing.T) {
						logs := captureLogs(t)
						queryWithWarning(t, kind, tc.first, 20)
						queryWithWarning(t, kind, tc.then, 1)

						if got := countLines(logs, "WRN", tc.thenLine); got != 1 {
							t.Errorf("%d lines %q, want 1\n%s", got, tc.thenLine, logs)
						}
					})
				})
			}

			t.Run("others after no StoreAPIs in one reply", func(t *testing.T) {
				inNewProcess(t, func(t *testing.T) {
					logs := captureLogs(t)
					ctx := newReplyContext(t, `{"status":"success",`+kind.data+`,"warnings":["`+noStoreWarning+`","`+ordinaryWarning+`"]}`)
					if _, _, err := kind.sync(ctx); err != nil {
						t.Fatalf("query error = %v", err)
					}

					for _, line := range []string{noStoreLine, ordinaryLine} {
						if got := countLines(logs, "WRN", line); got != 1 {
							t.Errorf("%d lines %q, want 1\n%s", got, line, logs)
						}
					}
				})
			})
		})
	}
}

func TestQueryWarningWithNewline(t *testing.T) {
	for _, kind := range warningQueryKinds() {
		t.Run(kind.name, func(t *testing.T) {
			inNewProcess(t, func(t *testing.T) {
				logs := captureLogs(t)
				queryWithWarning(t, kind, `first\nsecond`, 1)

				// one warning line and one debug line, each with the newline escaped
				lines := strings.Split(strings.TrimSuffix(logs.String(), "\n"), "\n")
				if len(lines) != 2 || countLines(logs, "", `"first\nsecond"`) != 2 {
					t.Errorf("want 2 lines that each hold the whole warning, got %q", lines)
				}
			})
		})
	}
}
