//go:build unix

package aws

import (
	"fmt"
	"os"
	"syscall"
)

// openPricingCacheFile opens a file from the pricing cache without following a symlink, so
// a link planted at a cache path cannot have the exporter read and parse whatever it
// points at. O_NONBLOCK stops a planted FIFO from blocking the open indefinitely.
func openPricingCacheFile(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		f.Close()
		return nil, fmt.Errorf("%q is not a regular file", path)
	}
	return f, nil
}

func ownedByUID(fi os.FileInfo, uid int) bool {
	st, ok := fi.Sys().(*syscall.Stat_t)
	return ok && int(st.Uid) == uid
}
