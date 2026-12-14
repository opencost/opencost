package fileutil

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
)

func requireMode(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("mode bits are not meaningful on windows")
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %s", path, err)
	}
	if got := info.Mode().Perm(); got != want {
		t.Errorf("%s: mode is %o, want %o", path, got, want)
	}
}

func TestWriteFilePrivate_NewFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "key.json")
	if err := WriteFilePrivate(path, []byte("secret")); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != "secret" {
		t.Fatalf("read back %q, %v", got, err)
	}
	requireMode(t, path, 0600)
}

func TestWriteFilePrivate_TightensExistingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "key.json")
	if err := os.WriteFile(path, []byte("old"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0644); err != nil { // defeat the umask
		t.Fatal(err)
	}
	if err := WriteFilePrivate(path, []byte("new")); err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(path)
	if string(got) != "new" {
		t.Errorf("content %q, want new", got)
	}
	requireMode(t, path, 0600)
}

func TestWriteFilePrivate_LeavesNoTempFiles(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "key.json")
	for i := 0; i < 3; i++ {
		if err := WriteFilePrivate(path, []byte(strings.Repeat("x", i+1))); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "key.json" {
		t.Errorf("unexpected directory content: %v", entries)
	}
}

func TestWriteFilePrivate_Errors(t *testing.T) {
	dir := t.TempDir()

	// missing directory
	if err := WriteFilePrivate(filepath.Join(dir, "missing", "key.json"), []byte("x")); err == nil {
		t.Error("expected error for a missing directory")
	}

	// the target is a non-empty directory, so the rename fails and the temporary file is removed
	target := filepath.Join(dir, "target")
	if err := os.MkdirAll(filepath.Join(target, "child"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := WriteFilePrivate(target, []byte("x")); err == nil {
		t.Error("expected error when the target is a directory")
	}
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if strings.Contains(e.Name(), ".tmp-") {
			t.Errorf("temporary file %s was left behind", e.Name())
		}
	}
}

func TestCreatePrivate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "out.bin")
	if err := os.WriteFile(path, []byte("old content"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	f, err := CreatePrivate(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("new"); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(path)
	if string(got) != "new" {
		t.Errorf("content %q, want new (file must be truncated)", got)
	}
	requireMode(t, path, 0600)

	if _, err := CreatePrivate(filepath.Join(t.TempDir(), "missing", "out.bin")); err == nil {
		t.Error("expected error for a missing directory")
	}
}

// A file that is mounted on its own (a Kubernetes subPath mount) cannot be replaced by rename; the write must
// fall back to writing in place rather than failing.
func TestWriteFilePrivate_RenameFallback(t *testing.T) {
	for name, renameErr := range map[string]error{"EBUSY": syscall.EBUSY, "EXDEV": syscall.EXDEV} {
		t.Run(name, func(t *testing.T) {
			orig := renameFile
			renameFile = func(string, string) error { return &os.LinkError{Op: "rename", Err: renameErr} }
			defer func() { renameFile = orig }()

			dir := t.TempDir()
			path := filepath.Join(dir, "key.json")
			if err := os.WriteFile(path, []byte("old content that is longer"), 0644); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(path, 0644); err != nil {
				t.Fatal(err)
			}

			if err := WriteFilePrivate(path, []byte("new")); err != nil {
				t.Fatalf("expected the in-place fallback to succeed: %s", err)
			}
			got, _ := os.ReadFile(path)
			if string(got) != "new" {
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

func TestWriteFilePrivate_RenameFallbackCreatesMissingFile(t *testing.T) {
	orig := renameFile
	renameFile = func(string, string) error { return syscall.EBUSY }
	defer func() { renameFile = orig }()

	path := filepath.Join(t.TempDir(), "new.json")
	if err := WriteFilePrivate(path, []byte("data")); err != nil {
		t.Fatal(err)
	}
	requireMode(t, path, 0600)
}

// Other rename failures are still reported.
func TestWriteFilePrivate_OtherRenameErrorsAreReturned(t *testing.T) {
	orig := renameFile
	renameFile = func(string, string) error { return syscall.EACCES }
	defer func() { renameFile = orig }()

	dir := t.TempDir()
	if err := WriteFilePrivate(filepath.Join(dir, "k.json"), []byte("x")); err == nil {
		t.Fatal("expected the rename error")
	}
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		t.Errorf("temporary file %s was left behind", e.Name())
	}
}

// A file owned by another user, writable through group permissions, cannot be chmod'ed. The write must still
// succeed, with a warning, as it did before permissions were tightened.
func TestCreatePrivate_ChmodPermissionDeniedIsTolerated(t *testing.T) {
	orig := chmodFile
	chmodFile = func(*os.File, os.FileMode) error { return fs.ErrPermission }
	defer func() { chmodFile = orig }()

	path := filepath.Join(t.TempDir(), "shared.bin")
	f, err := CreatePrivate(path)
	if err != nil {
		t.Fatalf("a permission error from chmod must not fail the open: %s", err)
	}
	if _, err := f.WriteString("data"); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if got, _ := os.ReadFile(path); string(got) != "data" {
		t.Errorf("content %q", got)
	}
}

func TestRestrictPath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "billing.csv")
	if err := os.WriteFile(path, []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := RestrictPath(path); err != nil {
		t.Fatalf("RestrictPath() = %v", err)
	}
	requireMode(t, path, PrivateFileMode)
}

func TestRestrictPath_MissingFileIsAnError(t *testing.T) {
	err := RestrictPath(filepath.Join(t.TempDir(), "missing"))
	if err == nil {
		t.Fatal("expected an error for a file that does not exist")
	}
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("error %v does not wrap fs.ErrNotExist", err)
	}
}

func TestRestrictPath_PermissionDeniedIsTolerated(t *testing.T) {
	orig := chmodPath
	chmodPath = func(string, os.FileMode) error { return fs.ErrPermission }
	defer func() { chmodPath = orig }()

	if err := RestrictPath("/shared/volume/file"); err != nil {
		t.Errorf("a permission error must be tolerated, got %v", err)
	}
}

func TestRestrictPath_OtherErrorsAreReturned(t *testing.T) {
	orig := chmodPath
	chmodPath = func(string, os.FileMode) error { return syscall.EIO }
	defer func() { chmodPath = orig }()

	if err := RestrictPath("/some/file"); !errors.Is(err, syscall.EIO) {
		t.Errorf("expected EIO to be returned, got %v", err)
	}
}

func TestCreatePrivate_OtherChmodErrorsFail(t *testing.T) {
	orig := chmodFile
	chmodFile = func(*os.File, os.FileMode) error { return syscall.EIO }
	defer func() { chmodFile = orig }()

	if _, err := CreatePrivate(filepath.Join(t.TempDir(), "x.bin")); err == nil {
		t.Error("expected a non-permission chmod error to be returned")
	}
}

func TestPrivateLockedWriters_TightenExistingFile(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("flock is not implemented on windows")
	}
	path := filepath.Join(t.TempDir(), "default.json")
	loosen := func() {
		t.Helper()
		if err := os.WriteFile(path, []byte("old"), 0644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path, 0644); err != nil {
			t.Fatal(err)
		}
	}

	loosen()
	if _, err := WriteLockedPrivate(path, []byte("new")); err != nil {
		t.Fatalf("WriteLockedPrivate() = %v", err)
	}
	requireMode(t, path, PrivateFileMode)

	loosen()
	w, err := NewPrivateLockedFileWriter(path)
	if err != nil {
		t.Fatalf("NewPrivateLockedFileWriter() = %v", err)
	}
	if _, err := w.Write([]byte("streamed")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	requireMode(t, path, PrivateFileMode)
	if got, _ := os.ReadFile(path); string(got) != "streamed" {
		t.Errorf("content %q, want streamed", got)
	}
}

// A credential file on a filesystem that cannot set modes fails rather than being written with whatever mode the
// mount gives it; only a permission error (a file owned by another user) is tolerated.
func TestPrivateLockedWriters_UnsupportedChmodFails(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("flock is not implemented on windows")
	}
	orig := chmodFile
	chmodFile = func(*os.File, os.FileMode) error { return syscall.ENOTSUP }
	defer func() { chmodFile = orig }()

	if _, err := WriteLockedPrivate(filepath.Join(t.TempDir(), "a.json"), []byte("x")); !errors.Is(err, syscall.ENOTSUP) {
		t.Errorf("WriteLockedPrivate() = %v, want ENOTSUP", err)
	}
	if _, err := NewPrivateLockedFileWriter(filepath.Join(t.TempDir(), "b.json")); !errors.Is(err, syscall.ENOTSUP) {
		t.Errorf("NewPrivateLockedFileWriter() = %v, want ENOTSUP", err)
	}

	chmodFile = func(*os.File, os.FileMode) error { return fs.ErrPermission }
	if _, err := WriteLockedPrivate(filepath.Join(t.TempDir(), "c.json"), []byte("x")); err != nil {
		t.Errorf("WriteLockedPrivate() must tolerate a permission error, got %v", err)
	}
}

// The locked writers back FileStorage, which holds ordinary data that other processes may read through group
// permissions, so they must not change the mode of an existing file or call chmod at all.
func TestLockedWriters_LeaveExistingModeAlone(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("flock is not implemented on windows")
	}
	orig := chmodFile
	chmodFile = func(*os.File, os.FileMode) error { return syscall.ENOTSUP }
	defer func() { chmodFile = orig }()

	path := filepath.Join(t.TempDir(), "export.bin")
	if err := os.WriteFile(path, []byte("old"), 0640); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0640); err != nil {
		t.Fatal(err)
	}

	if _, err := WriteLocked(path, []byte("new")); err != nil {
		t.Fatalf("WriteLocked() = %v", err)
	}
	requireMode(t, path, 0640)

	w, err := NewLockedFileWriter(path)
	if err != nil {
		t.Fatalf("NewLockedFileWriter() = %v", err)
	}
	if _, err := w.Write([]byte("streamed")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	requireMode(t, path, 0640)
	if got, _ := os.ReadFile(path); string(got) != "streamed" {
		t.Errorf("content %q, want streamed", got)
	}
}
