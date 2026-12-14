package prom

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

const systemCertPoolChildEnv = "OPENCOST_TEST_SYSTEM_CERT_POOL_CHILD"

// TestSystemCertPoolReadsSSLCertFile checks that the CA pool used for
// Prometheus mTLS is built from the system roots, which Go reads from
// SSL_CERT_FILE (set by the distroless base image) rather than from an
// Alpine-only path. Go loads the system roots once per process, so the check
// runs in a child process with its own environment.
func TestSystemCertPoolReadsSSLCertFile(t *testing.T) {
	// Go reads SSL_CERT_FILE only on Unix systems other than macOS; macOS and
	// Windows use the platform trust store. The image runs on Linux.
	if runtime.GOOS != "linux" {
		t.Skip("Go does not read SSL_CERT_FILE on macOS or Windows; this test covers the Linux image")
	}
	if os.Getenv(systemCertPoolChildEnv) == "1" {
		data, err := os.ReadFile(os.Getenv("SSL_CERT_FILE"))
		if err != nil {
			t.Fatalf("reading SSL_CERT_FILE: %v", err)
		}
		block, _ := pem.Decode(data)
		if block == nil {
			t.Fatal("SSL_CERT_FILE holds no PEM block")
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			t.Fatalf("parsing certificate: %v", err)
		}
		if _, err := cert.Verify(x509.VerifyOptions{Roots: systemCertPool()}); err != nil {
			t.Fatalf("certificate from SSL_CERT_FILE is not in the pool: %v", err)
		}
		return
	}

	dir := t.TempDir()
	certFile := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(certFile, newTestCACertPEM(t), 0o600); err != nil {
		t.Fatal(err)
	}
	emptyDir := filepath.Join(dir, "certs")
	if err := os.Mkdir(emptyDir, 0o700); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestSystemCertPoolReadsSSLCertFile$")
	cmd.Env = append(os.Environ(),
		systemCertPoolChildEnv+"=1",
		"SSL_CERT_FILE="+certFile,
		"SSL_CERT_DIR="+emptyDir,
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("child process failed: %v\n%s", err, out)
	}
}

func newTestCACertPEM(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "opencost-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}
