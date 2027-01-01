package azure

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
)

func TestStreamReader_ExactBlockMultipleNoOutOfRangeRequest(t *testing.T) {
	for _, tc := range []struct {
		name      string
		blocks    int
		wantCount int
	}{
		{"one exact block", 1, 1},
		{"two exact blocks", 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blobSize := int64(tc.blocks * defaultBlockSize)
			payload := bytes.Repeat([]byte("a"), int(blobSize))

			var (
				mu         sync.Mutex
				rangeReqs  []string
				outOfRange int
			)

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodHead {
					w.Header().Set("Content-Length", fmt.Sprintf("%d", blobSize))
					w.WriteHeader(http.StatusOK)
					return
				}
				rng := r.Header.Get("x-ms-range")
				if rng == "" {
					rng = r.Header.Get("Range")
				}
				mu.Lock()
				rangeReqs = append(rangeReqs, rng)
				mu.Unlock()

				var start, end int64
				if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end); err == nil {
					if start >= blobSize {
						mu.Lock()
						outOfRange++
						mu.Unlock()
						w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
						return
					}
					if end >= blobSize {
						end = blobSize - 1
					}
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, blobSize))
					w.Header().Set("Content-Length", fmt.Sprintf("%d", end-start+1))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(payload[start : end+1])
					return
				}
				if _, err := fmt.Sscanf(rng, "bytes=%d-", &start); err == nil && start >= blobSize {
					mu.Lock()
					outOfRange++
					mu.Unlock()
					w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
					return
				}
				w.Header().Set("Content-Length", fmt.Sprintf("%d", blobSize))
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(payload)
			}))
			defer srv.Close()

			client, err := azblob.NewClientWithNoCredential(srv.URL, nil)
			if err != nil {
				t.Fatalf("NewClientWithNoCredential: %v", err)
			}

			sr, err := NewStreamReader(client, "container", "blob.csv")
			if err != nil {
				t.Fatalf("NewStreamReader: %v", err)
			}

			got, err := io.ReadAll(sr)
			if err != nil {
				t.Fatalf("ReadAll: %v", err)
			}
			if int64(len(got)) != blobSize {
				t.Fatalf("read %d bytes, want %d", len(got), blobSize)
			}

			// Give any buggy detached prefetch goroutine time to hit the server.
			time.Sleep(150 * time.Millisecond)

			mu.Lock()
			defer mu.Unlock()
			if outOfRange > 0 || len(rangeReqs) != tc.wantCount {
				t.Fatalf("expected %d in-range GET request(s) and 0 out-of-range requests, got %d requests (%v) with %d out-of-range", tc.wantCount, len(rangeReqs), rangeReqs, outOfRange)
			}
		})
	}
}
