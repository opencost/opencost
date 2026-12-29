package prom

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	prometheus "github.com/prometheus/client_golang/api"
	prometheusAPI "github.com/prometheus/client_golang/api/prometheus/v1"
)

func TestDetectRangeOffset(t *testing.T) {
	for _, tc := range []struct {
		name       string
		version    string
		probeValue string
		wantOffset bool
	}{
		{name: "Prometheus 2", version: "2.53.5"},
		{name: "Prometheus 3", version: "3.11.3", wantOffset: true},
		{name: "left-open range", version: "r409-4d1cd395", probeValue: "1", wantOffset: true},
		{name: "inclusive range", version: "r409-4d1cd395", probeValue: "2"},
		{name: "stalled probe", version: "r409-4d1cd395", probeValue: "stall"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var probed atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				probed.Store(true)
				if got := r.FormValue("query"); got != rangeSemanticsProbe {
					t.Errorf("unexpected query %q", got)
				}
				evaluationTime, err := strconv.ParseInt(r.FormValue("time"), 10, 64)
				if err != nil || evaluationTime%int64(time.Minute/time.Second) != 0 {
					t.Errorf("expected a minute-aligned probe time, got %q", r.FormValue("time"))
				}
				if tc.probeValue == "stall" {
					select {
					case <-r.Context().Done():
					case <-time.After(2 * time.Second):
						t.Error("probe request was not canceled")
					}
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[0,%q]}]}}`, tc.probeValue)
			}))
			defer server.Close()

			client, err := prometheus.NewClient(prometheus.Config{Address: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			timeout := time.Second
			var wantErr error
			if tc.probeValue == "stall" {
				timeout = 100 * time.Millisecond
				wantErr = context.DeadlineExceeded
			}
			got, err := detectRangeOffset(prometheusAPI.NewAPI(client), tc.version, timeout)
			if !errors.Is(err, wantErr) || got != tc.wantOffset {
				t.Errorf("got (%t, %v), want (%t, %v)", got, err, tc.wantOffset, wantErr)
			}
			if probed.Load() != (tc.probeValue != "") {
				t.Errorf("unexpected probe behavior for version %q: probed=%t", tc.version, probed.Load())
			}
		})
	}
}

func TestRateLimitedRangeProbe(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.PostFormValue("query"); got != rangeSemanticsProbe {
			t.Errorf("probe form query = %q, want %q", got, rangeSemanticsProbe)
		}
		switch requests.Add(1) {
		case 1:
			w.Header().Set("Retry-After", "3")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		case 2:
			// Force a fresh connection so transport-level retries cannot mask an empty form.
			w.Header().Set("Connection", "close")
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[0,"1"]}]}}`)
	}))
	defer server.Close()

	client, err := NewPrometheusClient(server.URL, &PrometheusClientConfig{
		QueryConcurrency:   1,
		RateLimitRetryOpts: newTestRetryOpts(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.(*RateLimitedPrometheusClient).queue.Enqueue(&workRequest{closer: true})

	api := prometheusAPI.NewAPI(client)
	start := time.Now()
	offset, err := detectRangeOffset(api, "r409-4d1cd395", 100*time.Millisecond)
	if offset || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("rate-limited probe returned (%t, %v), want (false, deadline exceeded)", offset, err)
	}
	if time.Since(start) >= 3*time.Second {
		t.Fatal("probe waited for Retry-After despite its deadline")
	}

	// The only worker must handle the next probe and resend its form on retry.
	offset, err = detectRangeOffset(api, "r409-4d1cd395", time.Second)
	if !offset || err != nil || requests.Load() != 3 {
		t.Fatalf("next probe returned (%t, %v) after %d requests", offset, err, requests.Load())
	}
}
