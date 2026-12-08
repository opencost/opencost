package fileutil

import (
	"fmt"
	"os"
	"path/filepath"
)

const (
	// PrivateFileMode is the mode for files that hold credentials or configuration with secrets.
	PrivateFileMode os.FileMode = 0600
	// PrivateDirMode is the mode for directories that hold such files.
	PrivateDirMode os.FileMode = 0700
)

// WriteFilePrivate writes data to path with mode 0600. The data goes to a temporary file in the same directory,
// which is synced and then renamed over path, so a reader sees either the old or the new content and a crash never
// leaves a truncated file. Because the result is always a new file, an existing file with looser permissions ends
// up as 0600 too. The file is never visible with a mode wider than 0600.
//
// shortcut: the rename replaces a symlink at path instead of writing through it, and fails for a path that is a
// bind-mounted single file; neither applies to the config and key paths this is used for.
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
	if err = os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("replacing %s: %w", path, err)
	}
	return nil
}

// CreatePrivate creates or truncates the file at path for writing with mode 0600. The mode of an existing file
// is tightened to 0600 as well.
func CreatePrivate(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, PrivateFileMode)
	if err != nil {
		return nil, err
	}
	if err := f.Chmod(PrivateFileMode); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("setting mode of %s: %w", path, err)
	}
	return f, nil
}
