package target

import (
	"io"
	"net/http"
	"net/http/httptest"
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

// Connect, handshake and response header waits are bounded, and the whole request is not, so that a slow body is not
// cut off.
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

	target := NewUrlTarget(srv.URL)
	target.client.Transport.(*http.Transport).ResponseHeaderTimeout = 50 * time.Millisecond
	if _, err := target.Load(); err == nil {
		t.Error("expected a timeout error")
	}
}

// A body that takes longer to arrive than the header timeout must still be read completely.
func TestUrlTarget_SlowBodyIsNotCutOff(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("metric_a 1\n"))
		w.(http.Flusher).Flush()
		time.Sleep(300 * time.Millisecond)
		_, _ = w.Write([]byte("metric_b 2\n"))
	}))
	defer srv.Close()

	target := NewUrlTarget(srv.URL)
	target.client.Transport.(*http.Transport).ResponseHeaderTimeout = 50 * time.Millisecond
	r, err := target.Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	body, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("reading a slow body failed: %v", err)
	}
	if string(body) != "metric_a 1\nmetric_b 2\n" {
		t.Errorf("body = %q, want both metrics", body)
	}
}
