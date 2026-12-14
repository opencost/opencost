package fileutil

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"

	"github.com/opencost/opencost/core/pkg/log"
)

const (
	// PrivateFileMode is the mode for files that hold credentials or configuration with secrets.
	PrivateFileMode os.FileMode = 0600
)

// renameFile and chmodFile are variables so tests can simulate failures that are hard to provoke portably.
var (
	renameFile = os.Rename
	chmodFile  = func(f *os.File, mode os.FileMode) error { return f.Chmod(mode) }
	chmodPath  = os.Chmod
)

// restrictMode sets f to PrivateFileMode, with the policy described on tolerateChmodError.
func restrictMode(f *os.File) error {
	return tolerateChmodError(f.Name(), chmodFile(f, PrivateFileMode))
}

// RestrictPath sets the file at path to PrivateFileMode, for a file that already exists and is kept as it is (for
// example a downloaded copy written world-readable by an earlier version). It applies the same policy as the writers
// in this package: a permission error is logged and tolerated, any other error is returned.
func RestrictPath(path string) error {
	return tolerateChmodError(path, chmodPath(path, PrivateFileMode))
}

// tolerateChmodError applies the policy for a failed chmod to PrivateFileMode. A file that belongs to another user
// and is writable only through group permissions (a shared volume with fsGroup, for example) cannot be chmod'ed. The
// file itself works, so that case is logged and tolerated rather than turning an operation that used to succeed into
// a failure.
func tolerateChmodError(name string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, fs.ErrPermission) {
		log.Warnf("could not restrict permissions of %s to %o: %s", name, PrivateFileMode, err)
		return nil
	}
	return fmt.Errorf("setting mode of %s: %w", name, err)
}

// WriteFilePrivate writes data to path with mode 0600. The data goes to a temporary file in the same directory,
// which is synced and then renamed over path, so a reader sees either the old or the new content and a crash never
// leaves a truncated file. Because the result is always a new file, an existing file with looser permissions ends
// up as 0600 too. The file is never visible with a mode wider than 0600.
//
// Where the rename is not possible because path is a mount point of its own (a single file mounted with subPath, or
// a path on another filesystem), the data is written in place instead, which is not atomic but keeps working.
//
// shortcut: the rename replaces a symlink at path instead of writing through it.
func WriteFilePrivate(path string, data []byte) (err error) {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("creating temporary file in %s: %w", dir, err)
	}
	tmpPath := tmp.Name()
	defer func() {
		if err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	// CreateTemp already uses 0600; set it explicitly so the result does not depend on that.
	if err = tmp.Chmod(PrivateFileMode); err != nil {
		return fmt.Errorf("setting mode of temporary file for %s: %w", path, err)
	}
	if _, err = tmp.Write(data); err != nil {
		return fmt.Errorf("writing temporary file for %s: %w", path, err)
	}
	if err = tmp.Sync(); err != nil {
		return fmt.Errorf("syncing temporary file for %s: %w", path, err)
	}
	if err = tmp.Close(); err != nil {
		return fmt.Errorf("closing temporary file for %s: %w", path, err)
	}
	if err = renameFile(tmpPath, path); err != nil {
		if errors.Is(err, syscall.EBUSY) || errors.Is(err, syscall.EXDEV) {
			_ = os.Remove(tmpPath)
			return writeInPlacePrivate(path, data)
		}
		return fmt.Errorf("replacing %s: %w", path, err)
	}
	return nil
}

// writeInPlacePrivate truncates and rewrites path with data, creating it as 0600 and tightening an existing file.
func writeInPlacePrivate(path string, data []byte) error {
	f, err := CreatePrivate(path)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return fmt.Errorf("writing %s: %w", path, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("syncing %s: %w", path, err)
	}
	return f.Close()
}

// CreatePrivate creates or truncates the file at path for writing with mode 0600. The mode of an existing file
// is tightened to 0600 as well, unless the file belongs to another user, in which case a warning is logged and the
// file is opened as it is.
func CreatePrivate(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, PrivateFileMode)
	if err != nil {
		return nil, err
	}
	if err := restrictMode(f); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}
