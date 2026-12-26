package storage

import (
	"crypto/md5"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
)

// TestS3Storage_protocol tests the protocol() method returns correct values based on insecure flag
func TestS3Storage_protocol(t *testing.T) {
	tests := []struct {
		name     string
		insecure bool
		want     string
	}{
		{
			name:     "secure connection returns HTTPS",
			insecure: false,
			want:     "HTTPS",
		},
		{
			name:     "insecure connection returns HTTP",
			insecure: true,
			want:     "HTTP",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s3 := &S3Storage{
				insecure: tt.insecure,
			}
			got := s3.protocol()
			if got != tt.want {
				t.Errorf("S3Storage.protocol() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestSetGetObjectRange(t *testing.T) {
	tests := []struct {
		name      string
		off       int64
		length    int64
		expectErr bool
	}{
		{
			name:      "full object range",
			off:       0,
			length:    -1,
			expectErr: false,
		},
		{
			name:      "offset to EOF range",
			off:       100,
			length:    -1,
			expectErr: false,
		},
		{
			name:      "bounded range",
			off:       128,
			length:    4096,
			expectErr: false,
		},
		{
			name:      "negative offset rejected",
			off:       -1,
			length:    -1,
			expectErr: true,
		},
		{
			name:      "zero length rejected",
			off:       0,
			length:    0,
			expectErr: true,
		},
		{
			name:      "invalid negative length rejected",
			off:       0,
			length:    -2,
			expectErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := &minio.GetObjectOptions{}
			err := setGetObjectRange(opts, tt.off, tt.length)
			if tt.expectErr && err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !tt.expectErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

// TestS3Storage_StatSendsSSECKey checks that Exists and Stat send the SSE-C key,
// which S3 requires on HEAD requests for objects stored with a customer key.
func TestS3Storage_StatSendsSSECKey(t *testing.T) {
	key := []byte(strings.Repeat("k", 32))
	sum := md5.Sum(key)
	keyMD5 := base64.StdEncoding.EncodeToString(sum[:])

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Amz-Server-Side-Encryption-Customer-Key-Md5") != keyMD5 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Length", "5")
		w.Header().Set("ETag", `"x"`)
		w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	keyFile := filepath.Join(t.TempDir(), "sse-c.key")
	if err := os.WriteFile(keyFile, key, 0600); err != nil {
		t.Fatal(err)
	}
	s3, err := NewS3Storage([]byte(fmt.Sprintf(`
bucket: opencost
endpoint: %s
region: us-east-1
access_key: test
secret_key: test
http_config:
  insecure_skip_verify: true
sse_config:
  type: SSE-C
  encryption_key: %s
`, strings.TrimPrefix(srv.URL, "https://"), keyFile)))
	if err != nil {
		t.Fatal(err)
	}

	exists, err := s3.Exists("object")
	if err != nil {
		t.Errorf("Exists: unexpected error: %v", err)
	} else if !exists {
		t.Errorf("Exists = false, want true")
	}

	info, err := s3.Stat("object")
	if err != nil {
		t.Fatalf("Stat: unexpected error: %v", err)
	}
	if info.Size != 5 {
		t.Errorf("Stat size = %d, want 5", info.Size)
	}
}
