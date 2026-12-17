package fileutil

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
)

// The functions in this file write files through an os.Root, so that a write cannot land outside the directory
// the root was opened at: a name that leaves it with "..", an absolute name, or a symbolic link that points out
// of it, all fail instead.

// renameInRoot is a variable so tests can simulate failures that are hard to provoke portably.
var renameInRoot = func(root *os.Root, oldname, newname string) error { return root.Rename(oldname, newname) }

// NameInRoot returns path relative to dir, for use with an os.Root opened at dir. Both are made absolute first.
// A path that is not inside dir gives a name that starts with "..", which os.Root refuses.
func NameInRoot(dir, path string) (string, error) {
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	absPath, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	return filepath.Rel(absDir, absPath)
}

// openRootFor opens an os.Root at dir and returns it together with the name of path inside it.
func openRootFor(dir, path string) (*os.Root, string, error) {
	name, err := NameInRoot(dir, path)
	if err != nil {
		return nil, "", fmt.Errorf("resolving %s in %s: %w", path, dir, err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, "", err
	}
	return root, name, nil
}

// WriteFileIn writes data to path with os.WriteFile semantics and mode perm, through an os.Root opened at dir.
// path must be inside dir, which must exist.
func WriteFileIn(dir, path string, data []byte, perm os.FileMode) error {
	root, name, err := openRootFor(dir, path)
	if err != nil {
		return err
	}
	defer root.Close()
	return root.WriteFile(name, data, perm)
}

// WriteFilePrivateIn writes data to path like WriteFilePrivate, through an os.Root opened at dir. path must be
// inside dir, which must exist.
func WriteFilePrivateIn(dir, path string, data []byte) error {
	root, name, err := openRootFor(dir, path)
	if err != nil {
		return err
	}
	defer root.Close()
	return WriteFilePrivateInRoot(root, name, data)
}

// WriteFilePrivateInRoot is WriteFilePrivate for name inside root. The temporary file, the rename and the in-place
// fallback all go through root.
func WriteFilePrivateInRoot(root *os.Root, name string, data []byte) (err error) {
	tmpName, tmp, err := createTempInRoot(root, name)
	if err != nil {
		return fmt.Errorf("creating temporary file for %s: %w", name, err)
	}
	defer func() {
		if err != nil {
			_ = tmp.Close()
			_ = root.Remove(tmpName)
		}
	}()

	// The temporary file is created with 0600; set it explicitly so the result does not depend on the umask.
	if err = tmp.Chmod(PrivateFileMode); err != nil {
		return fmt.Errorf("setting mode of temporary file for %s: %w", name, err)
	}
	if _, err = tmp.Write(data); err != nil {
		return fmt.Errorf("writing temporary file for %s: %w", name, err)
	}
	if err = tmp.Sync(); err != nil {
		return fmt.Errorf("syncing temporary file for %s: %w", name, err)
	}
	if err = tmp.Close(); err != nil {
		return fmt.Errorf("closing temporary file for %s: %w", name, err)
	}
	if err = renameInRoot(root, tmpName, name); err != nil {
		if errors.Is(err, syscall.EBUSY) || errors.Is(err, syscall.EXDEV) {
			_ = root.Remove(tmpName)
			return writeInPlacePrivateInRoot(root, name, data)
		}
		return fmt.Errorf("replacing %s: %w", name, err)
	}
	return nil
}

// createTempInRoot creates a new file next to name, inside root, with mode 0600, named like os.CreateTemp would
// name it.
func createTempInRoot(root *os.Root, name string) (string, *os.File, error) {
	dir, base := filepath.Split(name)
	for range 100 {
		tmpName := filepath.Join(dir, "."+base+".tmp-"+rand.Text())
		f, err := root.OpenFile(tmpName, os.O_RDWR|os.O_CREATE|os.O_EXCL, PrivateFileMode)
		if errors.Is(err, fs.ErrExist) {
			continue
		}
		if err != nil {
			return "", nil, err
		}
		return tmpName, f, nil
	}
	return "", nil, &fs.PathError{Op: "createtemp", Path: name, Err: fs.ErrExist}
}

// writeInPlacePrivateInRoot is writeInPlacePrivate for name inside root.
func writeInPlacePrivateInRoot(root *os.Root, name string, data []byte) error {
	f, err := CreatePrivateInRoot(root, name)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return fmt.Errorf("writing %s: %w", name, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("syncing %s: %w", name, err)
	}
	return f.Close()
}

// CreatePrivateInRoot is CreatePrivate for name inside root.
func CreatePrivateInRoot(root *os.Root, name string) (*os.File, error) {
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, PrivateFileMode)
	if err != nil {
		return nil, err
	}
	if err := restrictMode(f); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// RestrictInRoot is RestrictPath for name inside root: a name that leads out of root fails instead of changing the
// mode of a file elsewhere.
func RestrictInRoot(root *os.Root, name string) error {
	return tolerateChmodError(name, root.Chmod(name, PrivateFileMode))
}

// WriteLockedInRoot is WriteLocked for name inside root: a new file is created with mode 0600 and an existing file
// keeps its mode.
func WriteLockedInRoot(root *os.Root, name string, data []byte) (int, error) {
	return writeLockedInRoot(root, name, data, false)
}

// WriteLockedPrivateInRoot is WriteLockedPrivate for name inside root: an existing file with looser permissions is
// tightened to PrivateFileMode before the data is written.
func WriteLockedPrivateInRoot(root *os.Root, name string, data []byte) (int, error) {
	return writeLockedInRoot(root, name, data, true)
}

func writeLockedInRoot(root *os.Root, name string, data []byte, private bool) (int, error) {
	file, err := root.OpenFile(name, os.O_RDWR|os.O_CREATE, PrivateFileMode)
	if err != nil {
		return 0, fmt.Errorf("opening %s: %w", name, err)
	}
	defer file.Close()

	if private {
		// the mode above only applies to a new file; tighten one that already existed with looser permissions
		if err := restrictMode(file); err != nil {
			return 0, err
		}
	}

	return WriteLockedFD(file, data)
}

// NewLockedFileWriterInRoot is NewLockedFileWriter for name inside root: a new file is created with mode 0666 less
// the umask and an existing file keeps its mode.
func NewLockedFileWriterInRoot(root *os.Root, name string) (io.WriteCloser, error) {
	return newLockedFileWriterInRoot(root, name, 0666, false)
}

// NewPrivateLockedFileWriterInRoot is NewPrivateLockedFileWriter for name inside root: a new file is created with
// PrivateFileMode and an existing file with looser permissions is tightened to it.
func NewPrivateLockedFileWriterInRoot(root *os.Root, name string) (io.WriteCloser, error) {
	return newLockedFileWriterInRoot(root, name, PrivateFileMode, true)
}

func newLockedFileWriterInRoot(root *os.Root, name string, mode os.FileMode, private bool) (io.WriteCloser, error) {
	f, err := root.OpenFile(name, os.O_CREATE|os.O_WRONLY, mode)
	if err != nil {
		return nil, err
	}
	return lockForWriting(f, private)
}
