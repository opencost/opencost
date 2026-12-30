//go:build linux || darwin

package aws

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestPricingCacheOpenRejectsFIFO(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fifo")
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Fatalf("creating FIFO: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		f, err := openPricingCacheFile(path)
		if err == nil {
			f.Close()
		}
		done <- err
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Error("a FIFO was opened as a cache file")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("opening a FIFO blocked")
	}
}

func TestPricingCacheDirOwnership(t *testing.T) {
	asAnotherUser := func(t *testing.T) {
		t.Helper()
		pricingCacheUID = func() int { return os.Geteuid() + 1 }
		t.Cleanup(func() { pricingCacheUID = os.Geteuid })
	}

	t.Run("the default directory is accepted when this user owns it", func(t *testing.T) {
		t.Setenv("TMPDIR", t.TempDir())
		t.Setenv("AWS_PRICING_CACHE_DIR", "")
		if _, err := pricingCacheDir(); err != nil {
			t.Errorf("pricingCacheDir: %v", err)
		}
	})

	t.Run("the default directory is rejected when another user owns it", func(t *testing.T) {
		t.Setenv("TMPDIR", t.TempDir())
		t.Setenv("AWS_PRICING_CACHE_DIR", "")
		asAnotherUser(t)
		if dir, err := pricingCacheDir(); err == nil {
			t.Errorf("pricingCacheDir accepted %q, which another user owns", dir)
		}
	})

	t.Run("a configured directory may have another owner", func(t *testing.T) {
		t.Setenv("AWS_PRICING_CACHE_DIR", t.TempDir())
		asAnotherUser(t)
		if _, err := pricingCacheDir(); err != nil {
			t.Errorf("pricingCacheDir: %v", err)
		}
	})
}
