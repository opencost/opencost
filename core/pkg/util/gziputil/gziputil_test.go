package gziputil

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"math"
	"strings"
	"testing"
	"testing/iotest"
)

func gzipBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write(data); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return buf.Bytes()
}

const limit = 1024

// sizes covers inputs under, at and over the limit.
var sizes = []struct {
	name    string
	size    int
	wantErr bool
}{
	{"empty", 0, false},
	{"under limit", limit - 1, false},
	{"at limit", limit, false},
	{"one byte over limit", limit + 1, true},
	{"far over limit", 100 * limit, true},
}

func assertLimitError(t *testing.T, err error) {
	t.Helper()
	var le *LimitError
	if !errors.As(err, &le) {
		t.Fatalf("expected *LimitError, got %v", err)
	}
	if le.Limit != limit {
		t.Errorf("LimitError.Limit = %d, want %d", le.Limit, limit)
	}
	if !strings.Contains(err.Error(), "MAX_DECOMPRESSED_BYTES") {
		t.Errorf("error %q does not name the setting that raises the limit", err)
	}
}

func TestLimitReader(t *testing.T) {
	for _, tt := range sizes {
		for _, oneByte := range []bool{false, true} {
			name := tt.name
			if oneByte {
				name += "/one byte reads"
			}
			t.Run(name, func(t *testing.T) {
				data := bytes.Repeat([]byte("a"), tt.size)
				var src io.Reader = bytes.NewReader(data)
				if oneByte {
					src = iotest.OneByteReader(src)
				}
				got, err := io.ReadAll(LimitReader(src, limit))
				if tt.wantErr {
					assertLimitError(t, err)
					if len(got) > limit {
						t.Errorf("read %d bytes, more than the limit of %d", len(got), limit)
					}
					return
				}
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if !bytes.Equal(got, data) {
					t.Errorf("read %d bytes, want %d", len(got), len(data))
				}
			})
		}
	}
}

func TestLimitReaderKeepsFailing(t *testing.T) {
	r := LimitReader(strings.NewReader("abcdef"), 3)
	buf := make([]byte, 10)
	n, err := r.Read(buf)
	if n != 3 || err == nil {
		t.Fatalf("first read = (%d, %v), want (3, *LimitError)", n, err)
	}
	n, err = r.Read(buf)
	var le *LimitError
	if n != 0 || !errors.As(err, &le) {
		t.Fatalf("second read = (%d, %v), want (0, *LimitError)", n, err)
	}
}

func TestLimitReaderNegativeLimit(t *testing.T) {
	_, err := io.ReadAll(LimitReader(strings.NewReader("a"), -1))
	var le *LimitError
	if !errors.As(err, &le) || le.Limit != 0 {
		t.Fatalf("expected *LimitError with limit 0, got %v", err)
	}
	got, err := io.ReadAll(LimitReader(strings.NewReader(""), -1))
	if err != nil || len(got) != 0 {
		t.Fatalf("empty input: got (%q, %v), want no data and no error", got, err)
	}
}

func TestLimitReaderMaxInt64(t *testing.T) {
	data := []byte("abcdef")
	got, err := io.ReadAll(LimitReader(bytes.NewReader(data), math.MaxInt64))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Errorf("got %q, want %q", got, data)
	}

	got, err = Decompress(gzipBytes(t, data), math.MaxInt64)
	if err != nil {
		t.Fatalf("Decompress: unexpected error: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Errorf("Decompress: got %q, want %q", got, data)
	}
}

// TestLimitReaderNearMaxInt64 starts a reader one byte short of a math.MaxInt64 limit, which
// cannot be reached by reading, to check that the byte count does not overflow.
func TestLimitReaderNearMaxInt64(t *testing.T) {
	var le *LimitError
	r := &limitedReader{r: strings.NewReader("ab"), limit: math.MaxInt64, read: math.MaxInt64 - 1}
	buf := make([]byte, 10)
	n, err := r.Read(buf)
	if n != 1 || !errors.As(err, &le) || le.Limit != math.MaxInt64 {
		t.Fatalf("first read = (%d, %v), want (1, *LimitError)", n, err)
	}
	n, err = r.Read(buf)
	if n != 0 || !errors.As(err, &le) {
		t.Fatalf("second read = (%d, %v), want (0, *LimitError)", n, err)
	}

	// Exactly at the limit is not an error.
	r = &limitedReader{r: strings.NewReader("a"), limit: math.MaxInt64, read: math.MaxInt64 - 1}
	got, err := io.ReadAll(r)
	if err != nil || string(got) != "a" {
		t.Fatalf("at the limit: got (%q, %v), want (\"a\", nil)", got, err)
	}
}

func TestNewReader(t *testing.T) {
	for _, tt := range sizes {
		t.Run(tt.name, func(t *testing.T) {
			data := bytes.Repeat([]byte("b"), tt.size)
			r, err := NewReader(bytes.NewReader(gzipBytes(t, data)), limit)
			if err != nil {
				t.Fatalf("NewReader: %v", err)
			}
			defer r.Close()
			got, err := io.ReadAll(r)
			if tt.wantErr {
				assertLimitError(t, err)
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !bytes.Equal(got, data) {
				t.Errorf("read %d bytes, want %d", len(got), len(data))
			}
		})
	}
}

func TestNewReaderNotGzip(t *testing.T) {
	if _, err := NewReader(strings.NewReader("not gzip"), limit); err == nil {
		t.Fatal("expected an error for input that is not gzip")
	}
}

func TestDecompress(t *testing.T) {
	for _, tt := range sizes {
		t.Run(tt.name, func(t *testing.T) {
			data := bytes.Repeat([]byte("c"), tt.size)
			got, err := Decompress(gzipBytes(t, data), limit)
			if tt.wantErr {
				assertLimitError(t, err)
				if got != nil {
					t.Errorf("expected no data on error, got %d bytes", len(got))
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !bytes.Equal(got, data) {
				t.Errorf("got %d bytes, want %d", len(got), len(data))
			}
		})
	}
}
