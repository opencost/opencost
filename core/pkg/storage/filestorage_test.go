package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func TestFileStorageListDirectoriesSymlink(t *testing.T) {
	storageBaseDir := t.TempDir()
	subdirName := "sub"
	slFileName := "sl"
	symlinkTargetDir := t.TempDir()

	if err := os.MkdirAll(filepath.Join(storageBaseDir, subdirName), 0700); err != nil {
		t.Fatalf("failed to construct subdir: %s", err)
	}

	if err := os.Symlink(symlinkTargetDir, filepath.Join(storageBaseDir, subdirName, slFileName)); err != nil {
		t.Fatalf("failed to create symlink at '%s' which points to '%s': %s", filepath.Join(storageBaseDir, subdirName, slFileName), symlinkTargetDir, err)
	}

	store := FileStorage{baseDir: storageBaseDir}
	dirs, err := store.ListDirectories(subdirName)
	if err != nil {
		t.Fatalf("failed to list directories: %s", err)
	}
	if len(dirs) != 1 {
		t.Fatalf("dirs should have 1 entry")
	}
	dir := dirs[0]
	// This condition is important -- the returned path should be relative to
	// the storage base dir, not the symlink's target dir.
	if dir.Name != filepath.Join(subdirName, slFileName) {
		t.Errorf("Expected dir.Name to be '%s' but it was '%s'", filepath.Join(subdirName, slFileName), dir.Name)
	}
}

func TestFileStorage_ReadToLocalFile(t *testing.T) {
	storeBaseDir := t.TempDir()
	store := NewFileStorage(storeBaseDir)
	TestStorageReadToLocalFile(t, store)
}

func TestFileStorage_ReadStream(t *testing.T) {
	storeBaseDir := t.TempDir()
	store := NewFileStorage(storeBaseDir)
	TestStorageReadStream(t, store)
}

func TestFileStorage_WriteStream(t *testing.T) {
	storeBaseDir := t.TempDir()
	store := NewFileStorage(storeBaseDir)
	TestStorageWriteStream(t, store)
}

func requirePerm(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %s", path, err)
	}
	if got := info.Mode().Perm(); got != want {
		t.Errorf("%s: mode is %o, want %o", path, got, want)
	}
}

// FileStorage holds ordinary data (exports, ETL files), which a sidecar may read through group permissions, so it
// must keep the mode of an existing file. Credential files are written by the private writers in fileutil instead.
func TestFileStorage_KeepsExistingFileModes(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mode bits are not meaningful on windows")
	}
	base := t.TempDir()
	store := NewFileStorage(base)

	shared := filepath.Join(base, "export.json")
	if err := os.WriteFile(shared, []byte("old"), 0640); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(shared, 0640); err != nil {
		t.Fatal(err)
	}

	if err := store.Write("export.json", []byte("new")); err != nil {
		t.Fatal(err)
	}
	requirePerm(t, shared, 0640)

	w, err := store.WriteStream("export.json")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("streamed")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	requirePerm(t, shared, 0640)
	if got, _ := store.Read("export.json"); string(got) != "streamed" {
		t.Errorf("content %q, want streamed", got)
	}

	dest := filepath.Join(t.TempDir(), "copy.json")
	if err := os.WriteFile(dest, []byte("old"), 0640); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dest, 0640); err != nil {
		t.Fatal(err)
	}
	if err := store.ReadToLocalFile("export.json", dest); err != nil {
		t.Fatal(err)
	}
	requirePerm(t, dest, 0640)
}

// A private FileStorage holds credentials (configuration files), so it writes new files 0600 and tightens existing
// ones.
func TestPrivateFileStorage_WritePermissions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mode bits are not meaningful on windows")
	}
	base := t.TempDir()
	store := NewPrivateFileStorage(base)

	if err := store.Write("sub/dir/default.json", []byte("secret")); err != nil {
		t.Fatal(err)
	}
	requirePerm(t, filepath.Join(base, "sub", "dir", "default.json"), 0600)

	loose := filepath.Join(base, "loose.json")
	if err := os.WriteFile(loose, []byte("old"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(loose, 0644); err != nil {
		t.Fatal(err)
	}
	if err := store.Write("loose.json", []byte("new")); err != nil {
		t.Fatal(err)
	}
	requirePerm(t, loose, 0600)

	if err := os.Chmod(loose, 0644); err != nil {
		t.Fatal(err)
	}
	w, err := store.WriteStream("loose.json")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("streamed")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	requirePerm(t, loose, 0600)
	if got, _ := store.Read("loose.json"); string(got) != "streamed" {
		t.Errorf("content %q, want streamed", got)
	}

	created := filepath.Join(base, "streamed-new.json")
	w, err = store.WriteStream("streamed-new.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	requirePerm(t, created, 0600)
}

// Write and WriteStream both take the file's flock, so a Write issued while a stream is open must wait for the
// stream to finish instead of replacing the file underneath it (which would leave the stream writing to a
// deleted inode and lose its data).
func TestFileStorage_WriteWaitsForOpenWriteStream(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("flock is not implemented on windows")
	}
	store := NewFileStorage(t.TempDir())

	stream, err := store.WriteStream("data.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Write([]byte("streamed")); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- store.Write("data.bin", []byte("written")) }()

	select {
	case err := <-done:
		t.Fatalf("Write returned (%v) while the stream still held the lock", err)
	case <-time.After(200 * time.Millisecond):
	}

	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Write did not complete after the stream was closed")
	}

	got, err := store.Read("data.bin")
	if err != nil || string(got) != "written" {
		t.Errorf("content %q, %v; want the Write that ran after the stream closed", got, err)
	}
}

// Write must not leave temporary files in the listing.
func TestFileStorage_WriteLeavesOnlyTheTarget(t *testing.T) {
	base := t.TempDir()
	store := NewFileStorage(base)
	for i := 0; i < 5; i++ {
		if err := store.Write("a.json", []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	files, err := store.List("")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0].Name != "a.json" {
		t.Errorf("unexpected listing: %+v", files)
	}
}
