package compressutil

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/opencost/opencost/core/pkg/env"
)

func gzipBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestReadAll(t *testing.T) {
	tests := map[string]struct {
		input   string
		limit   int64
		want    string
		wantErr bool
	}{
		"under the limit":       {input: "hello", limit: 10, want: "hello"},
		"exactly at the limit":  {input: "hello", limit: 5, want: "hello"},
		"one byte over":         {input: "hello!", limit: 5, wantErr: true},
		"empty input":           {input: "", limit: 5, want: ""},
		"zero disables limit":   {input: "hello", limit: 0, want: "hello"},
		"negative disables cap": {input: "hello", limit: -1, want: "hello"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := ReadAll(strings.NewReader(tt.input), tt.limit)
			if tt.wantErr {
				if !errors.Is(err, ErrDecompressedSizeExceeded) {
					t.Fatalf("expected ErrDecompressedSizeExceeded, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if string(got) != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestLimitReaderKeepsFailing(t *testing.T) {
	r := LimitReader(strings.NewReader("abcdef"), 3)
	buf := make([]byte, 10)
	n, err := r.Read(buf)
	if n != 3 || err != nil {
		t.Fatalf("first read: n=%d err=%v", n, err)
	}
	for i := 0; i < 2; i++ {
		if _, err := r.Read(buf); !errors.Is(err, ErrDecompressedSizeExceeded) {
			t.Fatalf("read %d past the limit: expected ErrDecompressedSizeExceeded, got %v", i, err)
		}
	}
}

func TestNewGzipReaderStopsDecompressionBomb(t *testing.T) {
	compressed := gzipBytes(t, make([]byte, 8<<20))
	if len(compressed) > 64<<10 {
		t.Fatalf("test input unexpectedly large: %d bytes", len(compressed))
	}

	r, err := NewGzipReader(bytes.NewReader(compressed), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	n, err := io.Copy(io.Discard, r)
	if !errors.Is(err, ErrDecompressedSizeExceeded) {
		t.Fatalf("expected ErrDecompressedSizeExceeded, got %v", err)
	}
	if n > 1<<20 {
		t.Fatalf("read %d bytes, more than the 1 MiB limit", n)
	}
}

func TestNewGzipReaderWithinLimit(t *testing.T) {
	want := []byte("some,csv,data\n1,2,3\n")
	r, err := NewGzipReader(bytes.NewReader(gzipBytes(t, want)), int64(len(want)))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestNewGzipReaderInvalidInput(t *testing.T) {
	if _, err := NewGzipReader(strings.NewReader("not gzip"), 10); err == nil {
		t.Fatal("expected an error for non-gzip input")
	}
}

func TestMaxDecompressedBytes(t *testing.T) {
	tests := map[string]struct {
		value string
		want  int64
	}{
		"unset":    {value: "", want: env.DefaultMaxDecompressedBytes},
		"custom":   {value: "1048576", want: 1 << 20},
		"zero":     {value: "0", want: env.DefaultMaxDecompressedBytes},
		"negative": {value: "-5", want: env.DefaultMaxDecompressedBytes},
		"invalid":  {value: "lots", want: env.DefaultMaxDecompressedBytes},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Setenv(env.MaxDecompressedBytesEnvVar, tt.value)
			if got := MaxDecompressedBytes(); got != tt.want {
				t.Fatalf("got %d, want %d", got, tt.want)
			}
		})
	}
}
