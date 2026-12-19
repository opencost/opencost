package compressutil

import (
	"compress/gzip"
	"errors"
	"fmt"
	"io"

	"github.com/opencost/opencost/core/pkg/env"
)

var ErrDecompressedSizeExceeded = errors.New("decompressed data exceeds size limit")

// LimitReader is like io.LimitReader but returns ErrDecompressedSizeExceeded
// instead of truncating. A limit <= 0 disables it.
func LimitReader(r io.Reader, limit int64) io.Reader {
	if limit <= 0 {
		return r
	}
	return &limitedReader{r: r, limit: limit, remaining: limit}
}

type limitedReader struct {
	r         io.Reader
	limit     int64
	remaining int64
	err       error
}

func (l *limitedReader) Read(p []byte) (int, error) {
	if l.err != nil {
		return 0, l.err
	}
	if l.remaining <= 0 {
		var probe [1]byte
		n, err := l.r.Read(probe[:])
		if n > 0 {
			l.err = fmt.Errorf("%w: limit is %d bytes", ErrDecompressedSizeExceeded, l.limit)
			return 0, l.err
		}
		return 0, err
	}
	if int64(len(p)) > l.remaining {
		p = p[:l.remaining]
	}
	n, err := l.r.Read(p)
	l.remaining -= int64(n)
	return n, err
}

func ReadAll(r io.Reader, limit int64) ([]byte, error) {
	return io.ReadAll(LimitReader(r, limit))
}

type gzipReadCloser struct {
	io.Reader
	gz *gzip.Reader
}

func (g *gzipReadCloser) Close() error {
	return g.gz.Close()
}

func NewGzipReader(r io.Reader, limit int64) (io.ReadCloser, error) {
	gz, err := gzip.NewReader(r)
	if err != nil {
		return nil, err
	}
	return &gzipReadCloser{Reader: LimitReader(gz, limit), gz: gz}, nil
}

func MaxDecompressedBytes() int64 {
	return env.GetMaxDecompressedBytes()
}
