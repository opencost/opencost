package target

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"time"
)

// Connecting, the TLS handshake and waiting for the response headers are bounded, so an unresponsive target cannot hold
// a scrape open. The body has no overall limit, because a large cluster can legitimately take longer than any fixed
// one; instead a body that stops arriving for urlTargetBodyIdleTimeout is abandoned, so one stalled target cannot pause
// collection, while a large response that keeps progressing is read to the end.
const (
	urlTargetDialTimeout           = 10 * time.Second
	urlTargetTLSHandshakeTimeout   = 10 * time.Second
	urlTargetResponseHeaderTimeout = 30 * time.Second
	urlTargetBodyIdleTimeout       = 60 * time.Second

	// Go quotes a reply header it cannot parse in its error, and that error is logged. Go's default limit is 10 MiB.
	urlTargetMaxResponseHeaderBytes = 16 << 10
)

// sharedURLTargetClient is used by every UrlTarget. Target providers create new targets on every scrape, so a client
// per target would throw its connection pool away each time; a shared one keeps connections to a target alive
// between scrapes. http.Client and http.Transport are safe for concurrent use.
var sharedURLTargetClient = sync.OnceValue(func() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = (&net.Dialer{Timeout: urlTargetDialTimeout, KeepAlive: 30 * time.Second}).DialContext
	transport.TLSHandshakeTimeout = urlTargetTLSHandshakeTimeout
	transport.ResponseHeaderTimeout = urlTargetResponseHeaderTimeout
	transport.MaxResponseHeaderBytes = urlTargetMaxResponseHeaderBytes

	// No http.Client.Timeout: it would also cut off a slow body that is still progressing.
	return &http.Client{
		Transport: transport,
		// A target serves its own metrics. Following a redirect would let it choose where the collector sends its next
		// request, so the redirect is returned to Load as the reply, and Load refuses it.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
})

type UrlTarget struct {
	url         string
	client      *http.Client
	idleTimeout time.Duration
}

func NewUrlTarget(url string) *UrlTarget {
	return &UrlTarget{
		url:         url,
		client:      sharedURLTargetClient(),
		idleTimeout: urlTargetBodyIdleTimeout,
	}
}

// Load starts the request and returns its body. The caller must close the returned reader (it is an io.ReadCloser).
func (t *UrlTarget) Load() (io.Reader, error) {
	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, t.url, nil)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("failed to build request: %w", err)
	}
	resp, err := t.client.Do(req)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("failed to fetch URL: %w", err)
	}
	// Neither a redirect nor an error page is metrics. Only the numeric code is reported, because the target chooses the
	// status text.
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		_ = resp.Body.Close()
		cancel()
		return nil, fmt.Errorf("failed to fetch URL: %q returned status %d", req.URL.Redacted(), resp.StatusCode)
	}

	return newIdleTimeoutBody(resp.Body, t.idleTimeout, cancel), nil
}

// idleTimeoutBody cancels the request, which makes a pending Read return an error, when no Read has returned for the
// idle timeout.
type idleTimeoutBody struct {
	body   io.ReadCloser
	timer  *time.Timer
	idle   time.Duration
	cancel context.CancelFunc
}

func newIdleTimeoutBody(body io.ReadCloser, idle time.Duration, cancel context.CancelFunc) *idleTimeoutBody {
	return &idleTimeoutBody{body: body, timer: time.AfterFunc(idle, cancel), idle: idle, cancel: cancel}
}

func (b *idleTimeoutBody) Read(p []byte) (int, error) {
	n, err := b.body.Read(p)
	if n > 0 {
		b.timer.Reset(b.idle)
	}
	return n, err
}

func (b *idleTimeoutBody) Close() error {
	b.timer.Stop()
	err := b.body.Close()
	b.cancel()
	return err
}
