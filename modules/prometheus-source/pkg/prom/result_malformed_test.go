package prom

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/util"
	"github.com/opencost/opencost/core/pkg/util/json"
	prometheus "github.com/prometheus/client_golang/api"
)

// parseResponse decodes body as a query response is decoded and parses it. A
// panic is reported as a test failure so that the other cases still run.
func parseResponse(t *testing.T, query, body string) (qrs *source.QueryResults) {
	t.Helper()

	var response interface{}
	if err := json.Unmarshal([]byte(body), &response); err != nil {
		t.Fatalf("decoding test body: %v", err)
	}

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("NewQueryResults panicked: %v", r)
		}
	}()

	return NewQueryResults(query, response, nil)
}

func TestNewQueryResultsMalformedResponse(t *testing.T) {
	const (
		query         = "up"
		unexpectedErr = "unexpected response. Query: 'up'"
		dataPointErr  = "improperly formatted datapoint. Query: 'up'"
	)

	// The bad sample follows a good series, to show that no partial results are kept.
	vector := func(sample string) string {
		return `{"data":{"resultType":"vector","result":[
			{"metric":{"pod":"a"},"value":[1700000000,"1"]},
			{"metric":{"pod":"b"},"value":` + sample + `}]}}`
	}
	matrix := func(sample string) string {
		return `{"data":{"resultType":"matrix","result":[
			{"metric":{"pod":"a"},"values":[[1700000000,"1"]]},
			{"metric":{"pod":"b"},"values":[[1700000000,"1"],` + sample + `]}]}}`
	}

	type series struct {
		pod     string
		vectors []*util.Vector
	}

	testCases := []struct {
		name    string
		body    string
		wantErr string
		want    []series
	}{
		{name: "no response", body: `null`, wantErr: "Communication error: up"},
		{name: "neither data nor error", body: `{}`, wantErr: unexpectedErr},
		{name: "data not an object", body: `{"data":[]}`, wantErr: "'data' field improperly formatted"},
		{name: "no result field", body: `{"data":{}}`, wantErr: "'result' field does not exist"},
		{name: "result not an array", body: `{"data":{"result":{}}}`, wantErr: "'result' field improperly formatted"},
		{name: "series not an object", body: `{"data":{"result":[1]}}`, wantErr: "'result' field improperly formatted"},
		{name: "no metric field", body: `{"data":{"result":[{}]}}`, wantErr: "'metric' field does not exist"},
		{name: "metric not an object", body: `{"data":{"result":[{"metric":1}]}}`, wantErr: "'metric' field improperly formatted"},
		{name: "no value field", body: `{"data":{"result":[{"metric":{}}]}}`, wantErr: "'value' field does not exist"},
		{name: "values not an array", body: `{"data":{"result":[{"metric":{},"values":null}]}}`, wantErr: "Values field is improperly formatted"},
		{name: "sample not a pair", body: vector(`[1700000000]`), wantErr: dataPointErr},
		{name: "unparsable sample value", body: vector(`[1700000000,"one"]`), wantErr: "invalid syntax"},
		{name: "top level array", body: `[]`, wantErr: unexpectedErr},
		{name: "top level string", body: `"ok"`, wantErr: unexpectedErr},
		{name: "top level number", body: `1`, wantErr: unexpectedErr},
		{name: "numeric sample value", body: vector(`[1700000000,1]`), wantErr: dataPointErr},
		{name: "null sample value", body: vector(`[1700000000,null]`), wantErr: dataPointErr},
		{name: "string timestamp", body: vector(`["1700000000","1"]`), wantErr: dataPointErr},
		{name: "null timestamp", body: vector(`[null,"1"]`), wantErr: dataPointErr},
		{name: "numeric sample value in range", body: matrix(`[1700000060,1]`), wantErr: dataPointErr},
		{name: "null sample value in range", body: matrix(`[1700000060,null]`), wantErr: dataPointErr},
		{name: "string timestamp in range", body: matrix(`["1700000060","1"]`), wantErr: dataPointErr},
		{name: "null timestamp in range", body: matrix(`[null,"1"]`), wantErr: dataPointErr},
		{
			name:    "non-string error field",
			body:    `{"status":"error","error":42}`,
			wantErr: "'42' parsing query 'up'",
		},
		{
			name:    "string error field",
			body:    `{"status":"error","error":"bad query"}`,
			wantErr: "'bad query' parsing query 'up'",
		},
		{
			name: "empty result",
			body: `{"data":{"resultType":"vector","result":[]}}`,
		},
		{
			name: "empty series beside a good one",
			body: `{"data":{"resultType":"matrix","result":[
				{"metric":{"pod":"a"},"values":[]},
				{"metric":{"pod":"b"},"values":[[1700000000,"1"]]}]}}`,
			want: []series{{pod: "b", vectors: []*util.Vector{{Timestamp: 1700000000, Value: 1}}}},
		},
		{
			name: "only an empty series",
			body: `{"data":{"resultType":"matrix","result":[{"metric":{"pod":"a"},"values":[]}]}}`,
		},
		{
			name: "valid vector",
			body: `{"data":{"resultType":"vector","result":[
				{"metric":{"pod":"a"},"value":[1700000004.999,"1.5"]},
				{"metric":{"pod":"b"},"value":[1700000005,"2"]}]}}`,
			want: []series{
				{pod: "a", vectors: []*util.Vector{{Timestamp: 1700000000, Value: 1.5}}},
				{pod: "b", vectors: []*util.Vector{{Timestamp: 1700000010, Value: 2}}},
			},
		},
		{
			name: "valid matrix",
			body: `{"data":{"resultType":"matrix","result":[
				{"metric":{"pod":"a"},"values":[[1700000000,"1"],[1700000060,"2.5"]]}]}}`,
			want: []series{
				{pod: "a", vectors: []*util.Vector{
					{Timestamp: 1700000000, Value: 1},
					{Timestamp: 1700000060, Value: 2.5},
				}},
			},
		},
		{
			name: "NaN sample value",
			body: `{"data":{"resultType":"vector","result":[{"metric":{"pod":"a"},"value":[1700000000,"NaN"]}]}}`,
			want: []series{{pod: "a", vectors: []*util.Vector{{Timestamp: 1700000000}}}},
		},
		{
			name: "+Inf sample value",
			body: `{"data":{"resultType":"vector","result":[{"metric":{"pod":"a"},"value":[1700000000,"+Inf"]}]}}`,
			want: []series{{pod: "a", vectors: []*util.Vector{{Timestamp: 1700000000}}}},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			qrs := parseResponse(t, query, tc.body)

			if tc.wantErr != "" {
				if qrs.Error == nil || !strings.Contains(qrs.Error.Error(), tc.wantErr) {
					t.Errorf("error = %v, want one containing %q", qrs.Error, tc.wantErr)
				}
				if len(qrs.Results) != 0 {
					t.Errorf("got %d results with an error, want none", len(qrs.Results))
				}
				return
			}

			if qrs.Error != nil {
				t.Fatalf("unexpected error: %v", qrs.Error)
			}
			if len(qrs.Results) != len(tc.want) {
				t.Fatalf("got %d results, want %d", len(qrs.Results), len(tc.want))
			}
			for i, want := range tc.want {
				got := qrs.Results[i]
				if pod, err := got.GetString("pod"); err != nil || pod != want.pod {
					t.Errorf("result %d: pod = %q (%v), want %q", i, pod, err, want.pod)
				}
				if !reflect.DeepEqual(got.Values, want.vectors) {
					gotJSON, _ := json.Marshal(got.Values)
					wantJSON, _ := json.Marshal(want.vectors)
					t.Errorf("result %d: values = %s, want %s", i, gotJSON, wantJSON)
				}
			}
		})
	}
}

// The uptime decoder reads the first and last sample of every series it is given.
func TestMalformedEmptySeriesDecodedAsUptime(t *testing.T) {
	body := `{"data":{"resultType":"matrix","result":[
		{"metric":{"uid":"a"},"values":[]},
		{"metric":{"uid":"b"},"values":[[1700000000,"1"],[1700000060,"1"]]}]}}`

	results := make(source.QueryResultsChan, 1)
	results <- parseResponse(t, "up", body)

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("decoding uptime panicked: %v", r)
		}
	}()

	got, err := source.NewFuture(source.DecodeUptimeResult, results).Await()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []*source.UptimeResult{{
		UID:   "b",
		First: time.Unix(1700000000, 0).UTC(),
		Last:  time.Unix(1700000060, 0).UTC(),
	}}
	if !reflect.DeepEqual(got, want) {
		gotJSON, _ := json.Marshal(got)
		wantJSON, _ := json.Marshal(want)
		t.Errorf("uptime = %s, want %s", gotJSON, wantJSON)
	}
}

// A query is parsed on its own goroutine, where a test cannot recover a panic and
// the whole test binary would exit. The query therefore runs in a subprocess.
func TestMalformedReplyQueryDoesNotExitProcess(t *testing.T) {
	const subprocessEnv = "OPENCOST_TEST_MALFORMED_REPLY_SUBPROCESS"

	if os.Getenv(subprocessEnv) == "" {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+t.Name()+"$", "-test.v")
		cmd.Env = append(os.Environ(), subprocessEnv+"=1")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("query subprocess: %v\n%s", err, out)
		}
		// A subprocess that ran no test also exits normally.
		if !strings.Contains(string(out), "--- PASS: "+t.Name()) {
			t.Fatalf("query subprocess did not run the test:\n%s", out)
		}
		return
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1700000000,1]}]}}`))
	}))
	t.Cleanup(server.Close)

	client, err := prometheus.NewClient(prometheus.Config{Address: server.URL})
	if err != nil {
		t.Fatalf("creating client: %v", err)
	}
	queryCtx := NewContext(client, &OpenCostPrometheusConfig{})

	const wantErr = "improperly formatted datapoint. Query: 'up'"

	results, err := queryCtx.QueryAtTime("up", time.Unix(1700000000, 0)).Await()
	if err == nil || !strings.Contains(err.Error(), wantErr) {
		t.Errorf("error = %v, want one containing %q", err, wantErr)
	}
	if len(results) != 0 {
		t.Errorf("got %d results with an error, want none", len(results))
	}

	collected := queryCtx.Errors()
	if len(collected) != 1 {
		t.Fatalf("error collector has %d errors, want 1", len(collected))
	}
	if got := collected[0].ParseError; got == nil || !strings.Contains(got.Error(), wantErr) {
		t.Errorf("collected parse error = %v, want one containing %q", got, wantErr)
	}
}
