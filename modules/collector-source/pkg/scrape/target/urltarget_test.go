package target

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestUrlTarget_Load(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("metric 1\n"))
	}))
	defer srv.Close()

	r, err := NewUrlTarget(srv.URL).Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	body, err := io.ReadAll(r)
	if err != nil || string(body) != "metric 1\n" {
		t.Errorf("body = %q, err %v", body, err)
	}
}

func TestUrlTarget_LoadUnreachable(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()

	if _, err := NewUrlTarget(url).Load(); err == nil {
		t.Error("expected an error for an unreachable URL")
	}
}

// testTarget returns a target with its own client, so a test can shorten the timeouts without changing the client
// every other target shares.
func testTarget(url string, headerTimeout, idle time.Duration) *UrlTarget {
	transport := sharedURLTargetClient().Transport.(*http.Transport).Clone()
	transport.ResponseHeaderTimeout = headerTimeout
	return &UrlTarget{url: url, client: &http.Client{Transport: transport}, idleTimeout: idle}
}

// Connect, handshake and response header waits are bounded, and the whole request is not, so that a slow body that
// is still progressing is not cut off.
func TestUrlTarget_BoundsConnectionPhasesButNotTheBody(t *testing.T) {
	target := NewUrlTarget("http://example.invalid")
	if target.client.Timeout != 0 {
		t.Errorf("client Timeout = %v, want none (it would cut off a slow body read)", target.client.Timeout)
	}
	tr, ok := target.client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport is %T, want *http.Transport", target.client.Transport)
	}
	if tr.ResponseHeaderTimeout != urlTargetResponseHeaderTimeout {
		t.Errorf("ResponseHeaderTimeout = %v, want %v", tr.ResponseHeaderTimeout, urlTargetResponseHeaderTimeout)
	}
	if tr.TLSHandshakeTimeout != urlTargetTLSHandshakeTimeout {
		t.Errorf("TLSHandshakeTimeout = %v, want %v", tr.TLSHandshakeTimeout, urlTargetTLSHandshakeTimeout)
	}
	if tr.DialContext == nil {
		t.Error("DialContext is not set, so connecting is not bounded")
	}
	if target.idleTimeout != urlTargetBodyIdleTimeout {
		t.Errorf("idle timeout = %v, want %v", target.idleTimeout, urlTargetBodyIdleTimeout)
	}
}

// Providers build new targets on every scrape; they must share one client so connections are reused.
func TestUrlTarget_TargetsShareOneClient(t *testing.T) {
	a, b := NewUrlTarget("http://a.invalid"), NewUrlTarget("http://b.invalid")
	if a.client != b.client {
		t.Error("each target got its own client; connections would not be reused between scrapes")
	}
}

func TestUrlTarget_ReusesConnectionsAcrossTargets(t *testing.T) {
	var mu sync.Mutex
	conns := map[string]bool{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		conns[r.RemoteAddr] = true
		mu.Unlock()
		_, _ = w.Write([]byte("metric 1\n"))
	}))
	defer srv.Close()

	for i := 0; i < 3; i++ {
		r, err := NewUrlTarget(srv.URL).Load()
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.ReadAll(r)
		_ = r.(io.Closer).Close()
	}
	if len(conns) != 1 {
		t.Errorf("three scrapes used %d connections, want 1", len(conns))
	}
}

func TestUrlTarget_LoadTimesOutWaitingForHeaders(t *testing.T) {
	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-block:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(block)

	if _, err := testTarget(srv.URL, 50*time.Millisecond, time.Minute).Load(); err == nil {
		t.Error("expected a timeout error")
	}
}

// A body that keeps arriving must be read completely, however long it takes in total.
func TestUrlTarget_ProgressingBodyIsNotCutOff(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for i := 0; i < 5; i++ {
			_, _ = fmt.Fprintf(w, "metric_%d 1\n", i)
			w.(http.Flusher).Flush()
			time.Sleep(60 * time.Millisecond)
		}
	}))
	defer srv.Close()

	// 5 chunks 60ms apart: 300ms in total, well past both the header timeout and the idle timeout of 150ms.
	r, err := testTarget(srv.URL, 50*time.Millisecond, 150*time.Millisecond).Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	defer r.(io.Closer).Close()
	body, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("reading a progressing body failed: %v", err)
	}
	if got := strings.Count(string(body), "\n"); got != 5 {
		t.Errorf("read %d lines, want 5: %q", got, body)
	}
}

// A target that sends its headers and then stops sending must not block the scrape.
func TestUrlTarget_StalledBodyIsAbandoned(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("metric_a 1\n"))
		w.(http.Flusher).Flush()
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(release)

	r, err := testTarget(srv.URL, time.Second, 100*time.Millisecond).Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	defer r.(io.Closer).Close()

	done := make(chan error, 1)
	go func() {
		_, err := io.ReadAll(r)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Error("expected an error for a stalled body")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("reading a stalled body did not return")
	}
}

func TestUrlTarget_CloseStopsTheIdleTimer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("metric 1\n"))
	}))
	defer srv.Close()

	r, err := testTarget(srv.URL, time.Second, time.Hour).Load()
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(r)
	if err := r.(io.Closer).Close(); err != nil {
		t.Fatal(err)
	}
	if r.(*idleTimeoutBody).timer.Stop() {
		t.Error("the idle timer was still running after Close")
	}
}
