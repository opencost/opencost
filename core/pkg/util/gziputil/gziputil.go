// Package gziputil decompresses gzip data with a cap on the decompressed size.
//
// io.LimitReader on its own silently truncates its input, which would turn an oversized file
// into a partial result. The readers here read at most one byte past the limit instead, and fail
// with a *LimitError when that byte exists.
package gziputil

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"

	"github.com/opencost/opencost/core/pkg/env"
)

// LimitError is returned when decompressed data is larger than the limit.
type LimitError struct {
	Limit int64
}

func (e *LimitError) Error() string {
	return fmt.Sprintf("decompressed data exceeds the limit of %d bytes; set %s to raise it", e.Limit, env.MaxDecompressedBytesEnvVar)
}

// limitedReader reads from r and returns a *LimitError once r yields more than limit bytes.
// read never exceeds limit; exceeded records that r went past it.
type limitedReader struct {
	r        io.Reader
	limit    int64
	read     int64
	exceeded bool
}

// LimitReader returns a reader that yields the first limit bytes of r. When r holds more than
// limit bytes, the read that would go past the limit returns a *LimitError, so the excess is
// reported rather than silently dropped. A reader with exactly limit bytes reads to io.EOF.
func LimitReader(r io.Reader, limit int64) io.Reader {
	if limit < 0 {
		limit = 0
	}
	return &limitedReader{r: r, limit: limit}
}

func (l *limitedReader) Read(p []byte) (int, error) {
	if l.exceeded {
		return 0, &LimitError{Limit: l.limit}
	}
	// remaining is never negative, because read never exceeds limit. Read at most one byte past
	// it: enough to tell whether there is more. remaining+1 cannot overflow, because it is at most
	// len(p). Comparing n with remaining, rather than adding n to read first, keeps read from
	// overflowing for any limit up to math.MaxInt64.
	remaining := l.limit - l.read
	if int64(len(p)) > remaining {
		p = p[:remaining+1]
	}
	n, err := l.r.Read(p)
	if int64(n) > remaining {
		l.read = l.limit
		l.exceeded = true
		return int(remaining), &LimitError{Limit: l.limit}
	}
	l.read += int64(n)
	return n, err
}

type limitedGzipReader struct {
	io.Reader
	gz *gzip.Reader
}

func (l *limitedGzipReader) Close() error {
	return l.gz.Close()
}

// NewReader returns a gzip reader over r whose decompressed output is capped at limit bytes.
// Reading past the limit returns a *LimitError. Closing the result closes the gzip reader, not r.
func NewReader(r io.Reader, limit int64) (io.ReadCloser, error) {
	gz, err := gzip.NewReader(r)
	if err != nil {
		return nil, err
	}
	return &limitedGzipReader{Reader: LimitReader(gz, limit), gz: gz}, nil
}

// Decompress decompresses gzip data in memory. It returns a *LimitError, and no data, when the
// decompressed size is larger than limit.
func Decompress(data []byte, limit int64) ([]byte, error) {
	reader, err := NewReader(bytes.NewReader(data), limit)
	if err != nil {
		return nil, fmt.Errorf("failed to decompress gzip: %w", err)
	}
	defer reader.Close()

	decompressed, err := io.ReadAll(reader)
	if err != nil {
		return nil, fmt.Errorf("failed to read decompressed gzip: %w", err)
	}
	return decompressed, nil
}
