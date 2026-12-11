package httpserver

import (
	"net/http"
	"time"
)

// Timeouts applied to every server built by NewServer. A client that is slow to send headers
// or a body, or that never reads the response, cannot hold a connection (and its goroutine and
// buffers) open indefinitely.
const (
	ReadHeaderTimeout = 10 * time.Second
	// ReadTimeout covers reading the whole request, body included, so it also bounds slow uploads.
	ReadTimeout = 5 * time.Minute
	// WriteTimeout covers the whole response, including computing it. Allocation and cloud
	// cost queries over large windows can legitimately run for minutes.
	WriteTimeout = 15 * time.Minute
	IdleTimeout  = 2 * time.Minute
	// MaxHeaderBytes caps the request line and headers (the net/http default is 1 MiB). Filters arrive in the URL
	// query of GET requests, where a byte can grow to three ("%XX") once encoded, so the cap has to stay above three
	// times the longest filter the parser accepts (ast.MaxFilterLength, 32 KiB) plus the other parameters and headers.
	MaxHeaderBytes = 128 << 10
)

// NewServer returns an http.Server for addr and handler with read, write and idle timeouts and
// a header size limit set.
func NewServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: ReadHeaderTimeout,
		ReadTimeout:       ReadTimeout,
		WriteTimeout:      WriteTimeout,
		IdleTimeout:       IdleTimeout,
		MaxHeaderBytes:    MaxHeaderBytes,
	}
}
