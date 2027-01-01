package httpserver

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/opencost/opencost/core/pkg/log"
)

// CertificateCheckInterval is the most often a CertReloader looks at its files for changes.
// Handshakes in between are served the cached certificate without touching the file system.
const CertificateCheckInterval = 10 * time.Second

// CertReloader serves a certificate and key pair loaded from files, and loads them again when
// either file's modification time changes. This lets a certificate be rotated on disk, for
// example by cert-manager updating a mounted Secret, without a restart.
type CertReloader struct {
	certFile string
	keyFile  string

	// checkInterval and now are fields so tests can control the rate limit.
	checkInterval time.Duration
	now           func() time.Time

	mu        sync.Mutex
	cert      *tls.Certificate
	certMod   time.Time
	keyMod    time.Time
	lastCheck time.Time
}

// NewCertReloader loads the certificate and key pair from certFile and keyFile, and returns a
// CertReloader that serves it. It fails if the pair cannot be loaded.
func NewCertReloader(certFile, keyFile string) (*CertReloader, error) {
	r := &CertReloader{
		certFile:      certFile,
		keyFile:       keyFile,
		checkInterval: CertificateCheckInterval,
		now:           time.Now,
	}
	certMod, keyMod, err := r.modTimes()
	if err != nil {
		return nil, err
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("loading TLS certificate %s and key %s: %w", certFile, keyFile, err)
	}
	r.cert, r.certMod, r.keyMod, r.lastCheck = &cert, certMod, keyMod, r.now()
	return r, nil
}

// GetCertificate returns the current certificate, for use as tls.Config.GetCertificate. At most
// once per check interval it looks at the files, and loads the pair again if either file's
// modification time has changed. If the new pair cannot be loaded, for example because only one
// of the two files has been replaced so far, it keeps serving the previous certificate and tries
// again at the next check.
func (r *CertReloader) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := r.now()
	if now.Sub(r.lastCheck) < r.checkInterval {
		return r.cert, nil
	}
	r.lastCheck = now

	certMod, keyMod, err := r.modTimes()
	if err != nil {
		log.Warnf("Checking TLS certificate files for changes: %s", err)
		return r.cert, nil
	}
	if certMod.Equal(r.certMod) && keyMod.Equal(r.keyMod) {
		return r.cert, nil
	}

	cert, err := tls.LoadX509KeyPair(r.certFile, r.keyFile)
	if err != nil {
		log.Warnf("Reloading TLS certificate %s and key %s, keeping the current certificate: %s", r.certFile, r.keyFile, err)
		return r.cert, nil
	}
	r.cert, r.certMod, r.keyMod = &cert, certMod, keyMod
	log.Infof("Reloaded TLS certificate from %s", r.certFile)
	return r.cert, nil
}

func (r *CertReloader) modTimes() (certMod, keyMod time.Time, err error) {
	certInfo, err := os.Stat(r.certFile)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	keyInfo, err := os.Stat(r.keyFile)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	return certInfo.ModTime(), keyInfo.ModTime(), nil
}

// NewTLSConfig returns the server TLS configuration for a certificate and key pair on disk, with
// TLS 1.2 as the minimum version and the pair reloaded when the files change. It returns nil when
// both paths are empty, and an error when only one is set or the pair cannot be loaded.
func NewTLSConfig(certFile, keyFile string) (*tls.Config, error) {
	if certFile == "" && keyFile == "" {
		return nil, nil
	}
	if certFile == "" || keyFile == "" {
		return nil, errors.New("a TLS certificate file and key file must be set together")
	}
	reloader, err := NewCertReloader(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion:     tls.VersionTLS12,
		GetCertificate: reloader.GetCertificate,
	}, nil
}

// ListenAndServe serves server on its address over HTTPS with tlsConfig, or over plain HTTP when
// tlsConfig is nil.
func ListenAndServe(server *http.Server, tlsConfig *tls.Config) error {
	if tlsConfig == nil {
		return server.ListenAndServe()
	}
	server.TLSConfig = tlsConfig
	return server.ListenAndServeTLS("", "")
}

// Serve serves server on listener over HTTPS with tlsConfig, or over plain HTTP when tlsConfig is
// nil.
func Serve(server *http.Server, listener net.Listener, tlsConfig *tls.Config) error {
	if tlsConfig == nil {
		return server.Serve(listener)
	}
	server.TLSConfig = tlsConfig
	return server.ServeTLS(listener, "", "")
}
