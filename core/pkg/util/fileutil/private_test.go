package fileutil

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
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
