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

func TestUrlTarget_HasTimeout(t *testing.T) {
	if got := NewUrlTarget("http://example.invalid").client.Timeout; got != urlTargetTimeout {
		t.Errorf("client timeout = %v, want %v", got, urlTargetTimeout)
	}
}

func TestUrlTarget_LoadTimesOut(t *testing.T) {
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
	target.client.Timeout = 50 * time.Millisecond
	if _, err := target.Load(); err == nil {
		t.Error("expected a timeout error")
	}
}
