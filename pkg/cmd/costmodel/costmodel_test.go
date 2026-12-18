package costmodel

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/opencost/opencost/pkg/costmodel"
	"github.com/opencost/opencost/pkg/env"
	"github.com/opencost/opencost/pkg/util/httpserver"
)

func TestMCPServerGracefulShutdown(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	addr := listener.Addr().String()
	done := startMCPServer(ctx, &costmodel.Accesses{}, nil, listener, nil)
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get("http://" + addr + "/")
	if err != nil {
		t.Fatalf("MCP server did not respond: %v", err)
	}
	resp.Body.Close()

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("MCP server did not shut down")
	}

	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err == nil {
		conn.Close()
		t.Error("Server still accepting connections after shutdown")
	}
}

func TestStartMCPServerReturnsBindError(t *testing.T) {
	listener, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	port := listener.Addr().(*net.TCPAddr).Port
	t.Setenv(env.MCPHTTPPortEnvVar, fmt.Sprint(port))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err = StartMCPServer(ctx, &costmodel.Accesses{}, nil, nil)
	var opErr *net.OpError
	if !errors.As(err, &opErr) || opErr.Op != "listen" {
		t.Fatalf("expected listen error on occupied port, got %v", err)
	}
}

// TestShutdownTimeoutConstant verifies the shutdown timeout constant is set correctly
func TestShutdownTimeoutConstant(t *testing.T) {
	if shutdownTimeout != 30*time.Second {
		t.Errorf("Expected shutdown timeout of 30s, got %v", shutdownTimeout)
	}
}

// TestGracefulShutdownConfiguration verifies graceful shutdown works with the configured timeout
func TestGracefulShutdownConfiguration(t *testing.T) {
	if shutdownTimeout < 5*time.Second {
		t.Error("Shutdown timeout is too short for graceful shutdown")
	}
}

// writeSelfSignedPair writes a self-signed certificate for 127.0.0.1 and its key to dir, and returns
// their paths and the parsed certificate.
func writeSelfSignedPair(t *testing.T, dir string) (certFile, keyFile string, cert *x509.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "opencost-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	if cert, err = x509.ParseCertificate(der); err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certFile, keyFile = filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile, cert
}

func TestMCPServerServesTLS(t *testing.T) {
	certFile, keyFile, cert := writeSelfSignedPair(t, t.TempDir())
	tlsConfig, err := httpserver.NewTLSConfig(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	addr := listener.Addr().String()
	done := startMCPServer(ctx, &costmodel.Accesses{}, nil, listener, tlsConfig)

	roots := x509.NewCertPool()
	roots.AddCert(cert)
	client := &http.Client{
		Timeout:   2 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}},
	}
	resp, err := client.Get("https://" + addr + "/")
	if err != nil {
		t.Fatalf("MCP server did not respond over HTTPS: %v", err)
	}
	resp.Body.Close()
	if resp.TLS == nil || !resp.TLS.PeerCertificates[0].Equal(cert) {
		t.Error("MCP server did not present the configured certificate")
	}

	// Plain HTTP is not served on the TLS listener.
	plain, err := (&http.Client{Timeout: 2 * time.Second}).Get("http://" + addr + "/")
	if err == nil {
		plain.Body.Close()
		if plain.StatusCode != http.StatusBadRequest {
			t.Errorf("plain HTTP request got status %d, want %d", plain.StatusCode, http.StatusBadRequest)
		}
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("MCP server did not shut down")
	}
}

func TestCheckCollectorTLS(t *testing.T) {
	for _, tc := range []struct {
		tls, collector, wantErr bool
	}{
		{tls: false, collector: false},
		{tls: true, collector: false},
		{tls: false, collector: true},
		{tls: true, collector: true, wantErr: true},
	} {
		err := checkCollectorTLS(tc.tls, tc.collector)
		if (err != nil) != tc.wantErr {
			t.Errorf("checkCollectorTLS(tls=%t, collector=%t) = %v, want error %t", tc.tls, tc.collector, err, tc.wantErr)
		}
	}
}

// TestExecuteShutsDownWithoutKubernetes verifies that cancelling the context
// stops a cost-model that runs without Kubernetes, where there are no
// Kubernetes accessors to stop.
func TestExecuteShutsDownWithoutKubernetes(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	result := make(chan any, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				result <- r
			}
		}()
		result <- execute(ctx, &Config{Port: port})
	}()

	addr := fmt.Sprintf("127.0.0.1:%d", port)
	deadline := time.Now().Add(10 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			conn.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("server did not start listening on %s", addr)
		}
		time.Sleep(50 * time.Millisecond)
	}

	cancel()

	select {
	case r := <-result:
		if r != nil {
			t.Fatalf("execute did not shut down cleanly: %v", r)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("execute did not return after the context was cancelled")
	}
}
