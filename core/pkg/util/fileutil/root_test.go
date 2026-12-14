package fileutil

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
)

// escapeCases returns paths that try to leave dir: by "..", as an absolute path elsewhere, and (where
// symlinks are available) through a link inside dir that points outside. outside is the directory those
// paths target, which must stay empty.
func escapeCases(t *testing.T, dir string) (cases map[string]string, outside string) {
	t.Helper()
	outside = t.TempDir()
	cases = map[string]string{
		"dot-dot":       filepath.Join(dir, "..", filepath.Base(outside), "escaped"),
		"absolute path": filepath.Join(outside, "escaped"),
	}
	if runtime.GOOS != "windows" {
		if err := os.Symlink(outside, filepath.Join(dir, "link")); err != nil {
			t.Fatal(err)
		}
		cases["symlink"] = filepath.Join(dir, "link", "escaped")
		if err := os.Symlink(filepath.Join(outside, "escaped"), filepath.Join(dir, "leaf")); err != nil {
			t.Fatal(err)
		}
		cases["symlinked file"] = filepath.Join(dir, "leaf")
	}
	return cases, outside
}

func requireEmptyDir(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		t.Errorf("%s was written outside the root", filepath.Join(dir, e.Name()))
	}
}

func TestNameInRoot(t *testing.T) {
	dir := t.TempDir()
	for path, want := range map[string]string{
		filepath.Join(dir, "a.json"):              "a.json",
		filepath.Join(dir, "sub", "b.json"):       filepath.Join("sub", "b.json"),
		filepath.Join(dir, "sub", "..", "c.json"): "c.json",
		filepath.Join(dir, "..", "d.json"):        filepath.Join("..", "d.json"),
	} {
		got, err := NameInRoot(dir, path)
		if err != nil {
			t.Fatalf("NameInRoot(%q): %s", path, err)
		}
		if got != want {
			t.Errorf("NameInRoot(%q) = %q, want %q", path, got, want)
		}
	}
}

func TestWriteFilePrivateIn(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "key.json")
	if err := WriteFilePrivateIn(dir, path, []byte("secret")); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "secret" {
		t.Fatalf("read back %q, %v", got, err)
	}
	requireMode(t, path, 0600)

	// replacing a looser existing file leaves only the target, with 0600
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if err := WriteFilePrivateIn(dir, path, []byte("new")); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(path); string(got) != "new" {
		t.Errorf("content %q, want new", got)
	}
	requireMode(t, path, 0600)
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 {
		t.Errorf("expected only the target file, found %v", entries)
	}

	// a relative path is resolved against the working directory, like the other writers
	t.Chdir(dir)
	if err := WriteFilePrivateIn(dir, "relative.json", []byte("x")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "relative.json")); err != nil {
		t.Error(err)
	}
}

func TestWriteFilePrivateInStaysInRoot(t *testing.T) {
	dir := t.TempDir()
	cases, outside := escapeCases(t, dir)
	for name, path := range cases {
		t.Run(name, func(t *testing.T) {
			err := WriteFilePrivateIn(dir, path, []byte("x"))
			if name == "symlinked file" {
				// the rename replaces the link itself instead of writing through it
				if err != nil {
					t.Errorf("expected the link to be replaced: %s", err)
				}
				return
			}
			if err == nil {
				t.Errorf("expected an error writing %s outside %s", path, dir)
			}
		})
	}
	requireEmptyDir(t, outside)

	// no temporary files are left behind in the root either
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if e.Name() != "link" && e.Name() != "leaf" {
			t.Errorf("unexpected file %s left in the root", e.Name())
		}
	}
}

func TestWriteFileIn(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "metrics.json")
	if err := WriteFileIn(dir, path, []byte("{}"), 0644); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(path); string(got) != "{}" {
		t.Errorf("content %q", got)
	}

	cases, outside := escapeCases(t, dir)
	for name, path := range cases {
		t.Run(name, func(t *testing.T) {
			if err := WriteFileIn(dir, path, []byte("x"), 0644); err == nil {
				t.Errorf("expected an error writing %s outside %s", path, dir)
			}
		})
	}
	requireEmptyDir(t, outside)
}

func TestRootedWritersStayInRoot(t *testing.T) {
	dir := t.TempDir()
	cases, outside := escapeCases(t, dir)
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	for name, path := range cases {
		t.Run(name, func(t *testing.T) {
			rel, err := NameInRoot(dir, path)
			if err != nil {
				t.Fatal(err)
			}
			if f, err := CreatePrivateInRoot(root, rel); err == nil {
				f.Close()
				t.Error("CreatePrivateInRoot: expected an error")
			}
			if _, err := WriteLockedInRoot(root, rel, []byte("x")); err == nil {
				t.Error("WriteLockedInRoot: expected an error")
			}
			if w, err := NewLockedFileWriterInRoot(root, rel); err == nil {
				w.Close()
				t.Error("NewLockedFileWriterInRoot: expected an error")
			}
			if _, err := WriteLockedPrivateInRoot(root, rel, []byte("x")); err == nil {
				t.Error("WriteLockedPrivateInRoot: expected an error")
			}
			if w, err := NewPrivateLockedFileWriterInRoot(root, rel); err == nil {
				w.Close()
				t.Error("NewPrivateLockedFileWriterInRoot: expected an error")
			}
			// WriteFilePrivateInRoot replaces a symlinked file instead of writing through it, so only the
			// other cases fail; requireEmptyDir below checks that none of them wrote outside.
			if err := WriteFilePrivateInRoot(root, rel, []byte("x")); err == nil && name != "symlinked file" {
				t.Error("WriteFilePrivateInRoot: expected an error")
			}
		})
	}
	requireEmptyDir(t, outside)
}

func TestRestrictInRoot(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "billing.csv"), []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	if err := RestrictInRoot(root, "billing.csv"); err != nil {
		t.Fatalf("RestrictInRoot() = %v", err)
	}
	requireMode(t, filepath.Join(dir, "billing.csv"), PrivateFileMode)

	if err := RestrictInRoot(root, "missing.csv"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("expected an error that wraps fs.ErrNotExist for a missing file, got %v", err)
	}
}

func TestRestrictInRootStaysInRoot(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mode bits are not meaningful on windows")
	}
	dir := t.TempDir()
	cases, outside := escapeCases(t, dir)
	target := filepath.Join(outside, "escaped")
	if err := os.WriteFile(target, []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	for name, path := range cases {
		t.Run(name, func(t *testing.T) {
			rel, err := NameInRoot(dir, path)
			if err != nil {
				t.Fatal(err)
			}
			if err := RestrictInRoot(root, rel); err == nil {
				t.Error("expected an error")
			}
		})
	}
	requireMode(t, target, 0644)
}

// writeStreamInRoot writes data to name through a writer from newWriter and closes it.
func writeStreamInRoot(t *testing.T, root *os.Root, name string, data string,
	newWriter func(*os.Root, string) (io.WriteCloser, error)) {
	t.Helper()
	w, err := newWriter(root, name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte(data)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// writeLoose writes path with mode 0644, whatever the umask, as an earlier version may have left it.
func writeLoose(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("old"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
}

// The private writers create files 0600 and tighten an existing file with looser permissions, as
// WriteLockedPrivate and NewPrivateLockedFileWriter do.
func TestPrivateRootedWritersInsideRoot(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("flock is not implemented on windows")
	}
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	if _, err := WriteLockedPrivateInRoot(root, "locked.json", []byte("locked")); err != nil {
		t.Fatal(err)
	}
	requireMode(t, filepath.Join(dir, "locked.json"), 0600)
	writeStreamInRoot(t, root, "stream.json", "streamed", NewPrivateLockedFileWriterInRoot)
	if got, _ := os.ReadFile(filepath.Join(dir, "stream.json")); string(got) != "streamed" {
		t.Errorf("content %q", got)
	}
	requireMode(t, filepath.Join(dir, "stream.json"), 0600)

	writeLoose(t, filepath.Join(dir, "locked.json"))
	if _, err := WriteLockedPrivateInRoot(root, "locked.json", []byte("new")); err != nil {
		t.Fatal(err)
	}
	requireMode(t, filepath.Join(dir, "locked.json"), 0600)
	writeLoose(t, filepath.Join(dir, "stream.json"))
	writeStreamInRoot(t, root, "stream.json", "new", NewPrivateLockedFileWriterInRoot)
	requireMode(t, filepath.Join(dir, "stream.json"), 0600)
}

// The ordinary writers back FileStorage, which holds data that other processes may read through group
// permissions, so, like WriteLocked and NewLockedFileWriter, they keep the mode of an existing file and never call
// chmod.
func TestRootedWritersLeaveExistingModeAlone(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("flock is not implemented on windows")
	}
	orig := chmodFile
	chmodFile = func(*os.File, os.FileMode) error { return syscall.ENOTSUP }
	defer func() { chmodFile = orig }()

	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	path := filepath.Join(dir, "export.bin")
	if err := os.WriteFile(path, []byte("old"), 0640); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0640); err != nil {
		t.Fatal(err)
	}

	if _, err := WriteLockedInRoot(root, "export.bin", []byte("new")); err != nil {
		t.Fatalf("WriteLockedInRoot() = %v", err)
	}
	requireMode(t, path, 0640)
	writeStreamInRoot(t, root, "export.bin", "streamed", NewLockedFileWriterInRoot)
	requireMode(t, path, 0640)
	if got, _ := os.ReadFile(path); string(got) != "streamed" {
		t.Errorf("content %q, want streamed", got)
	}

	// A new file gets the mode its path-based counterpart gives it: 0600 from WriteLocked.
	if _, err := WriteLockedInRoot(root, "new.json", []byte("x")); err != nil {
		t.Fatal(err)
	}
	requireMode(t, filepath.Join(dir, "new.json"), 0600)
}

// As with WriteFilePrivate, a file mounted on its own cannot be replaced by rename, so the write falls back to
// writing in place, still through the root.
func TestWriteFilePrivateInRoot_RenameFallback(t *testing.T) {
	for name, renameErr := range map[string]error{"EBUSY": syscall.EBUSY, "EXDEV": syscall.EXDEV} {
		t.Run(name, func(t *testing.T) {
			orig := renameInRoot
			renameInRoot = func(*os.Root, string, string) error { return &os.LinkError{Op: "rename", Err: renameErr} }
			defer func() { renameInRoot = orig }()

			dir := t.TempDir()
			path := filepath.Join(dir, "key.json")
			if err := os.WriteFile(path, []byte("old content that is longer"), 0644); err != nil {
				t.Fatal(err)
			}
			if err := WriteFilePrivateIn(dir, path, []byte("new")); err != nil {
				t.Fatalf("expected the in-place fallback to succeed: %s", err)
			}
			if got, _ := os.ReadFile(path); string(got) != "new" {
				t.Errorf("content %q, want new (file must be truncated)", got)
			}
			requireMode(t, path, 0600)
			entries, _ := os.ReadDir(dir)
			if len(entries) != 1 {
				t.Errorf("expected only the target file, found %d entries", len(entries))
			}
		})
	}
}

func TestWriteFilePrivateInRoot_OtherRenameErrorsAreReturned(t *testing.T) {
	orig := renameInRoot
	renameInRoot = func(*os.Root, string, string) error { return syscall.EACCES }
	defer func() { renameInRoot = orig }()

	dir := t.TempDir()
	if err := WriteFilePrivateIn(dir, filepath.Join(dir, "k.json"), []byte("x")); err == nil {
		t.Fatal("expected the rename error")
	}
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		t.Errorf("temporary file %s was left behind", e.Name())
	}
}
