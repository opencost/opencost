package httpserver

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// selfSigned returns a PEM certificate for 127.0.0.1 with the given serial number, its key, and the
// parsed certificate.
func selfSigned(t *testing.T, serial int64) (certPEM, keyPEM []byte, cert *x509.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: "opencost-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err = x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM, cert
}

// writePair writes a certificate and key and sets both files' modification time to mod.
func writePair(t *testing.T, certFile, keyFile string, certPEM, keyPEM []byte, mod time.Time) {
	t.Helper()
	if err := os.WriteFile(certFile, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{certFile, keyFile} {
		if err := os.Chtimes(f, mod, mod); err != nil {
			t.Fatal(err)
		}
	}
}

// servedSerial connects to addr with a fresh TLS connection, trusting roots, and returns the serial
// number of the certificate the server presented.
func servedSerial(t *testing.T, addr string, roots *x509.CertPool) int64 {
	t.Helper()
	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig:   &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
			DisableKeepAlives: true,
		},
	}
	resp, err := client.Get("https://" + addr + "/")
	if err != nil {
		t.Fatalf("HTTPS request failed: %s", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	return resp.TLS.PeerCertificates[0].SerialNumber.Int64()
}

func TestNewTLSConfig(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	certPEM, keyPEM, _ := selfSigned(t, 1)
	writePair(t, certFile, keyFile, certPEM, keyPEM, time.Now())

	if cfg, err := NewTLSConfig("", ""); cfg != nil || err != nil {
		t.Errorf("neither file set: got (%v, %v), want (nil, nil)", cfg, err)
	}
	if _, err := NewTLSConfig(certFile, ""); err == nil {
		t.Error("only the certificate set: expected an error")
	}
	if _, err := NewTLSConfig("", keyFile); err == nil {
		t.Error("only the key set: expected an error")
	}
	if _, err := NewTLSConfig(filepath.Join(dir, "missing.crt"), keyFile); err == nil {
		t.Error("missing certificate file: expected an error")
	}
	if _, err := NewTLSConfig(keyFile, certFile); err == nil {
		t.Error("swapped files: expected an error")
	}

	cfg, err := NewTLSConfig(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MinVersion != tls.VersionTLS12 {
		t.Errorf("MinVersion = %x, want TLS 1.2", cfg.MinVersion)
	}
	if cfg.GetCertificate == nil {
		t.Error("GetCertificate is not set")
	}
}

// Serve a self-signed certificate, rotate the files on disk, and check that new connections get the
// new certificate without a restart, and that TLS below 1.2 and plain HTTP are refused.
func TestServeTLSReloadsRotatedCertificate(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	cert1PEM, key1PEM, cert1 := selfSigned(t, 1)
	cert2PEM, key2PEM, cert2 := selfSigned(t, 2)
	start := time.Now().Add(-time.Hour).Truncate(time.Second)
	writePair(t, certFile, keyFile, cert1PEM, key1PEM, start)

	reloader, err := NewCertReloader(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	// The clock is read in the server's handshake goroutine, so it is atomic.
	var clock atomic.Int64
	clock.Store(time.Now().UnixNano())
	reloader.now = func() time.Time { return time.Unix(0, clock.Load()) }
	advance := func(d time.Duration) { clock.Add(int64(d)) }
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12, GetCertificate: reloader.GetCertificate}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := NewServer("", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	serveErr := make(chan error, 1)
	go func() { serveErr <- Serve(server, listener, tlsConfig) }()
	t.Cleanup(func() {
		server.Close()
		if err := <-serveErr; err != http.ErrServerClosed {
			t.Errorf("Serve returned %v", err)
		}
	})
	addr := listener.Addr().String()

	roots := x509.NewCertPool()
	roots.AddCert(cert1)
	roots.AddCert(cert2)

	if got := servedSerial(t, addr, roots); got != 1 {
		t.Fatalf("served serial %d, want 1", got)
	}

	// Rotate the files. Within the check interval the cached certificate is still served.
	writePair(t, certFile, keyFile, cert2PEM, key2PEM, start.Add(time.Minute))
	advance(CertificateCheckInterval / 2)
	if got := servedSerial(t, addr, roots); got != 1 {
		t.Errorf("within the check interval: served serial %d, want 1", got)
	}

	// After the check interval, the next handshake picks up the rotated pair.
	advance(CertificateCheckInterval)
	if got := servedSerial(t, addr, roots); got != 2 {
		t.Errorf("after rotation: served serial %d, want 2", got)
	}

	// A half-written rotation (new certificate, old key) keeps the current certificate.
	cert3PEM, _, _ := selfSigned(t, 3)
	writePair(t, certFile, keyFile, cert3PEM, key2PEM, start.Add(2*time.Minute))
	advance(2 * CertificateCheckInterval)
	if got := servedSerial(t, addr, roots); got != 2 {
		t.Errorf("mismatched pair: served serial %d, want 2", got)
	}

	// TLS 1.1 is refused by the server: the client offers only TLS 1.1, and the server's alert comes back as a
	// remote error (a client-side version error would not test the server).
	conn, err := tls.Dial("tcp", addr, &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS11, MaxVersion: tls.VersionTLS11})
	if err == nil {
		conn.Close()
		t.Error("a TLS 1.1 handshake succeeded")
	} else if !strings.Contains(err.Error(), "remote error") {
		t.Errorf("TLS 1.1 handshake failed on the client, not by the server's refusal: %v", err)
	}

	// Plain HTTP is not served.
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Get("http://" + addr + "/")
	if err == nil {
		resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			t.Error("plain HTTP was served on the TLS listener")
		}
	}
}

func TestServeWithoutTLS(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := NewServer("", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	serveErr := make(chan error, 1)
	go func() { serveErr <- Serve(server, listener, nil) }()
	defer func() {
		server.Close()
		<-serveErr
	}()

	resp, err := (&http.Client{Timeout: 5 * time.Second}).Get("http://" + listener.Addr().String() + "/")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("status %d", resp.StatusCode)
	}
}
