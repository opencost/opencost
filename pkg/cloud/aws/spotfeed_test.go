package aws

import (
	"bytes"
	"compress/gzip"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jszwec/csvutil"
	"github.com/opencost/opencost/core/pkg/util/compressutil"
)

const testSpotFeed = "#Version: 1.0\n" +
	"#Fields: Timestamp UsageType Operation InstanceID MyBidID MyMaxPrice MarketPrice Charge Version\n" +
	"2026-12-01 00:00:00 UTC\tUSE1-SpotUsage:m5.large\tRunInstances:SV002\ti-0123456789abcdef0\tsir-abc\t0.096 USD\t0.035 USD\t0.035 USD\t1\n" +
	"2026-12-01 00:00:00 UTC\tUSE1-SpotUsage:c5.xlarge\tRunInstances:SV002\ti-0fedcba9876543210\tsir-def\t0.170 USD\t0.068 USD\t0.068 USD\t1\n"

func gzipString(t *testing.T, s string) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write([]byte(s)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func spotHeader(t *testing.T) []string {
	t.Helper()
	header, err := csvutil.Header(spotInfo{}, "csv")
	if err != nil {
		t.Fatal(err)
	}
	return header
}

func decodeWithTimeout(t *testing.T, data []byte) (map[string]*spotInfo, error) {
	t.Helper()
	spots := map[string]*spotInfo{}
	done := make(chan error, 1)
	go func() { done <- decodeSpotFeed(bytes.NewReader(data), spotHeader(t), spots) }()
	select {
	case err := <-done:
		return spots, err
	case <-time.After(10 * time.Second):
		t.Fatal("decodeSpotFeed did not return")
		return nil, nil
	}
}

func TestDecodeSpotFeed(t *testing.T) {
	spots, err := decodeWithTimeout(t, gzipString(t, testSpotFeed))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(spots) != 2 {
		t.Fatalf("expected 2 spot records, got %d", len(spots))
	}
	if got := spots["i-0123456789abcdef0"]; got == nil || got.MarketPrice != "0.035 USD" {
		t.Fatalf("unexpected record: %+v", got)
	}
}

func TestDecodeSpotFeedTruncatedFileReturnsError(t *testing.T) {
	full := gzipString(t, strings.Repeat(testSpotFeed, 200))
	_, err := decodeWithTimeout(t, full[:len(full)/2])
	if err == nil {
		t.Fatal("expected an error for a truncated gzip file")
	}
}

func TestDecodeSpotFeedSizeLimit(t *testing.T) {
	t.Setenv("MAX_DECOMPRESSED_BYTES", "200")
	_, err := decodeWithTimeout(t, gzipString(t, testSpotFeed))
	if !errors.Is(err, compressutil.ErrDecompressedSizeExceeded) {
		t.Fatalf("expected ErrDecompressedSizeExceeded, got %v", err)
	}
}
