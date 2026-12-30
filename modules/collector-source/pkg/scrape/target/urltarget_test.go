package target

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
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

// assertRefused fails the test unless Load returned no reader and an error that names the status.
func assertRefused(t *testing.T, r io.Reader, err error, status int) {
	t.Helper()
	if err == nil {
		_ = r.(io.Closer).Close()
		t.Errorf("Load() accepted a %d reply, want an error", status)
		return
	}
	if r != nil {
		t.Errorf("Load() returned a reader together with the error %v", err)
	}
	if want := fmt.Sprintf("status %d", status); !strings.Contains(err.Error(), want) {
		t.Errorf("error = %q, want it to contain %q", err, want)
	}
}

func TestUrlTarget_RefusesRedirectToAnotherServer(t *testing.T) {
	statuses := []int{
		http.StatusMovedPermanently,
		http.StatusFound,
		http.StatusSeeOther,
		http.StatusTemporaryRedirect,
		http.StatusPermanentRedirect,
	}
	for _, status := range statuses {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var requests atomic.Int32
			other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				_, _ = w.Write([]byte("metric 1\n"))
			}))
			defer other.Close()
			srv := httptest.NewServer(http.RedirectHandler(other.URL+"/elsewhere", status))
			defer srv.Close()

			r, err := NewUrlTarget(srv.URL).Load()
			assertRefused(t, r, err, status)
			if got := requests.Load(); got != 0 {
				t.Errorf("the redirect destination got %d requests, want 0", got)
			}
		})
	}
}

func TestUrlTarget_RefusesRedirectToTheSameServer(t *testing.T) {
	var requests atomic.Int32
	mux := http.NewServeMux()
	mux.Handle("/metrics", http.RedirectHandler("/elsewhere", http.StatusFound))
	mux.HandleFunc("/elsewhere", func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = w.Write([]byte("metric 1\n"))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	r, err := NewUrlTarget(srv.URL + "/metrics").Load()
	assertRefused(t, r, err, http.StatusFound)
	if got := requests.Load(); got != 0 {
		t.Errorf("the redirect destination got %d requests, want 0", got)
	}
}

// An error page can parse as metrics, so the status decides, not the body.
func TestUrlTarget_RefusesErrorReplies(t *testing.T) {
	statuses := []int{
		http.StatusMultipleChoices,
		http.StatusNotFound,
		http.StatusInternalServerError,
		http.StatusServiceUnavailable,
	}
	for _, status := range statuses {
		t.Run(http.StatusText(status), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(status)
				_, _ = w.Write([]byte("metric 1\n"))
			}))
			defer srv.Close()

			r, err := NewUrlTarget(srv.URL).Load()
			assertRefused(t, r, err, status)
		})
	}
}

// A 101 reply that names a new protocol leaves the connection readable, so what follows it would be read as metrics.
func TestUrlTarget_RefusesSwitchingProtocols(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		_, _ = io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\n"+
			"Connection: Upgrade\r\n"+
			"Upgrade: other\r\n\r\n"+
			"metric 1\n")
	}))
	defer srv.Close()

	r, err := NewUrlTarget(srv.URL).Load()
	assertRefused(t, r, err, http.StatusSwitchingProtocols)
}

// The error for a Location value that cannot be parsed quotes it, so headers over the limit must be refused first.
func TestUrlTarget_RefusesOversizedHeaders(t *testing.T) {
	// The invalid escape makes the value impossible to parse, and the padding puts it just over 16 KiB.
	location := "%zz" + strings.Repeat("x", 17<<10)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", location)
		w.WriteHeader(http.StatusFound)
	}))
	defer srv.Close()

	r, err := NewUrlTarget(srv.URL).Load()
	if err == nil {
		_ = r.(io.Closer).Close()
		t.Fatal("Load() accepted headers over the limit, want an error")
	}
	// The error itself is not printed, because without a limit it is as long as the headers.
	if got := len(err.Error()); got > 512 {
		t.Errorf("error is %d bytes long, want at most 512", got)
	}
	if strings.Contains(err.Error(), "xxxxxxxx") {
		t.Error("the error quotes the Location header")
	}
}

func TestUrlTarget_AcceptsLargeHeaders(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Padding", strings.Repeat("x", 8<<10))
		_, _ = w.Write([]byte("metric 1\n"))
	}))
	defer srv.Close()

	r, err := NewUrlTarget(srv.URL).Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	defer r.(io.Closer).Close()
	body, err := io.ReadAll(r)
	if err != nil || string(body) != "metric 1\n" {
		t.Errorf("body = %q, err %v", body, err)
	}
}

func TestUrlTarget_AcceptsSuccessReplies(t *testing.T) {
	tests := []struct {
		status int
		body   string
	}{
		{status: http.StatusOK, body: "metric 1\n"},
		{status: http.StatusNoContent, body: ""},
		{status: 299, body: "metric 1\n"},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprint(tt.status), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tt.status)
				_, _ = io.WriteString(w, tt.body)
			}))
			defer srv.Close()

			r, err := NewUrlTarget(srv.URL).Load()
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			defer r.(io.Closer).Close()
			body, err := io.ReadAll(r)
			if err != nil || string(body) != tt.body {
				t.Errorf("body = %q, err %v, want %q", body, err, tt.body)
			}
		})
	}
}

// The error is logged, so it must not repeat the status text, headers or body that the target sent.
func TestUrlTarget_RefusalLeavesOutTheReply(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		_, _ = io.WriteString(conn, "HTTP/1.1 302 reason-from-target\r\n"+
			"Location: /location-from-target\r\n"+
			"Content-Length: 17\r\n\r\n"+
			"body-from-target\n")
	}))
	defer srv.Close()

	r, err := NewUrlTarget(srv.URL).Load()
	assertRefused(t, r, err, http.StatusFound)
	if err == nil {
		return
	}
	for _, text := range []string{"reason-from-target", "location-from-target", "body-from-target"} {
		if strings.Contains(err.Error(), text) {
			t.Errorf("error = %q, it repeats %q from the target", err, text)
		}
	}
}

// recordingTransport keeps the context of the request it sent and records whether the reply body was closed.
type recordingTransport struct {
	next   http.RoundTripper
	ctx    context.Context
	closed bool
}

func (rt *recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := rt.next.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	rt.ctx = req.Context()
	resp.Body = &recordingBody{ReadCloser: resp.Body, closed: &rt.closed}
	return resp, nil
}

type recordingBody struct {
	io.ReadCloser
	closed *bool
}

func (b *recordingBody) Close() error {
	*b.closed = true
	return b.ReadCloser.Close()
}

// A refused reply is not returned to the caller, so Load has to release it: here the target never finishes its body.
func TestUrlTarget_RefusedReplyIsReleased(t *testing.T) {
	for _, status := range []int{http.StatusFound, http.StatusInternalServerError} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			stop := make(chan struct{})
			released := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/metrics" {
					return
				}
				w.Header().Set("Location", "/elsewhere")
				w.WriteHeader(status)
				w.(http.Flusher).Flush()
				select {
				case <-r.Context().Done():
					close(released)
				case <-stop:
				case <-time.After(8 * time.Second):
					// A client that reads the body to its end must not hang the test.
				}
			}))
			defer srv.Close()
			defer close(stop)

			client := *sharedURLTargetClient()
			transport := &recordingTransport{next: client.Transport.(*http.Transport).Clone()}
			client.Transport = transport
			target := &UrlTarget{url: srv.URL + "/metrics", client: &client, idleTimeout: time.Hour}

			r, err := target.Load()
			assertRefused(t, r, err, status)
			if err == nil {
				return
			}
			if !transport.closed {
				t.Error("the reply body was not closed")
			}
			if transport.ctx.Err() != context.Canceled {
				t.Errorf("request context error = %v, want it canceled", transport.ctx.Err())
			}
			select {
			case <-released:
			case <-time.After(5 * time.Second):
				t.Error("the connection to the target was not released")
			}
		})
	}
}
