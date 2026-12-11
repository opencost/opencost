package httpserver

import (
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/opencost/opencost/core/pkg/filter/ast"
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

func TestNewServer_ReadTimeout(t *testing.T) {
	s := NewServer(":9003", http.NewServeMux())
	if s.ReadTimeout != ReadTimeout || ReadTimeout.Minutes() != 5 {
		t.Errorf("ReadTimeout = %v (const %v), want 5m", s.ReadTimeout, ReadTimeout)
	}
}

// A filter at the parser's length limit, URL-encoded as a query parameter, must fit in the header limit.
func TestNewServer_AcceptsLongestEncodedFilter(t *testing.T) {
	// every byte becomes "%XX" once encoded, the worst case for growth
	filter := strings.Repeat("\"", ast.MaxFilterLength)
	encoded := url.QueryEscape(filter)
	if len(encoded) != 3*ast.MaxFilterLength {
		t.Fatalf("expected a worst-case encoding of %d bytes, got %d", 3*ast.MaxFilterLength, len(encoded))
	}
	if MaxHeaderBytes < 3*ast.MaxFilterLength+16<<10 {
		t.Fatalf("MaxHeaderBytes = %d leaves no room beyond the worst-case encoded filter (%d)", MaxHeaderBytes, 3*ast.MaxFilterLength)
	}

	var gotFilter string
	s := NewServer("", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotFilter = r.URL.Query().Get("filter")
		w.WriteHeader(http.StatusOK)
	}))
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = s.Serve(ln) }()
	defer s.Close()

	resp, err := http.Get("http://" + ln.Addr().String() + "/allocation/compute?window=1d&filter=" + encoded)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200 (a filter within the parser's limit must not be refused as a large header)", resp.StatusCode)
	}
	if gotFilter != filter {
		t.Errorf("handler received a filter of %d bytes, want %d", len(gotFilter), len(filter))
	}
}
