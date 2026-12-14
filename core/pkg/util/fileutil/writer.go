package fileutil

import (
	"io"
	"os"
)

// LockedFileWriter is an io.WriteCloser implementation of a writer that will use flock
// for file locking during the write and unlock on close.
type LockedFileWriter struct {
	f *os.File
}

// Creates a new FLocking file writer that will flock a file on open, and unlock when the writer is
// closed.
func NewLockedFileWriter(path string) (io.WriteCloser, error) {
	return newLockedFileWriter(path, 0666, false)
}

// NewPrivateLockedFileWriter is NewLockedFileWriter for files that hold credentials: a new file is created with
// PrivateFileMode and an existing file with looser permissions is tightened to it.
func NewPrivateLockedFileWriter(path string) (io.WriteCloser, error) {
	return newLockedFileWriter(path, PrivateFileMode, true)
}

func newLockedFileWriter(path string, mode os.FileMode, private bool) (io.WriteCloser, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, mode)
	if err != nil {
		return nil, err
	}
	return lockForWriting(f, private)
}

// lockForWriting takes the flock of f, truncates it, and returns it as a LockedFileWriter. With private, it first
// tightens the mode of a file that already existed with looser permissions. f is closed on error.
func lockForWriting(f *os.File, private bool) (io.WriteCloser, error) {
	if private {
		// tighten the mode of a file that already existed with looser permissions
		if err := restrictMode(f); err != nil {
			f.Close()
			return nil, err
		}
	}

	if err := LockFile(f); err != nil {
		f.Close()
		return nil, err
	}

	if err := f.Truncate(0); err != nil {
		UnlockFile(f)
		f.Close()
		return nil, err
	}

	if _, err := f.Seek(0, io.SeekStart); err != nil {
		UnlockFile(f)
		f.Close()
		return nil, err
	}

	return &LockedFileWriter{
		f: f,
	}, nil
}

func (lf *LockedFileWriter) Write(p []byte) (int, error) {
	return lf.f.Write(p)
}

func (lf *LockedFileWriter) Close() error {
	if err := UnlockFile(lf.f); err != nil {
		lf.f.Close()
		return err
	}
	return lf.f.Close()
}
