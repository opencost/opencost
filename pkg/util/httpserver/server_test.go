package httpserver

import (
	"net/http"
	"testing"
)

func TestNewServer(t *testing.T) {
	h := http.NewServeMux()
	s := NewServer(":9003", h)

	if s.Addr != ":9003" {
		t.Errorf("Addr = %q", s.Addr)
	}
	if s.Handler != http.Handler(h) {
		t.Error("Handler was not set")
	}
	if s.ReadHeaderTimeout <= 0 || s.ReadTimeout <= 0 || s.WriteTimeout <= 0 || s.IdleTimeout <= 0 {
		t.Errorf("all timeouts must be set: %+v", s)
	}
	if s.ReadHeaderTimeout > s.ReadTimeout {
		t.Errorf("ReadHeaderTimeout %v should not exceed ReadTimeout %v", s.ReadHeaderTimeout, s.ReadTimeout)
	}
	if s.MaxHeaderBytes <= 0 || s.MaxHeaderBytes > http.DefaultMaxHeaderBytes {
		t.Errorf("MaxHeaderBytes = %d, want a limit no larger than the default", s.MaxHeaderBytes)
	}
}
