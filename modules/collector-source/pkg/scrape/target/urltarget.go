package target

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"time"
)

// Connecting, the TLS handshake and waiting for the response headers are bounded, so an unresponsive target cannot hold
// a scrape open. Reading the body is not bounded here: the body is read while it is parsed, a large cluster can
// legitimately take longer than any fixed limit, and the scrape interval is the natural bound for it.
const (
	urlTargetDialTimeout           = 10 * time.Second
	urlTargetTLSHandshakeTimeout   = 10 * time.Second
	urlTargetResponseHeaderTimeout = 30 * time.Second
)

type UrlTarget struct {
	url    string
	client *http.Client
}

func NewUrlTarget(url string) *UrlTarget {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = (&net.Dialer{Timeout: urlTargetDialTimeout, KeepAlive: 30 * time.Second}).DialContext
	transport.TLSHandshakeTimeout = urlTargetTLSHandshakeTimeout
	transport.ResponseHeaderTimeout = urlTargetResponseHeaderTimeout

	// No http.Client.Timeout: it would also cut off a slow read of the body.
	return &UrlTarget{
		url:    url,
		client: &http.Client{Transport: transport},
	}
}

func (t *UrlTarget) Load() (io.Reader, error) {
	resp, err := t.client.Get(t.url)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch URL: %w", err)
	}

	return resp.Body, nil
}
