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

func requireNoEntries(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		t.Errorf("%s was written outside the storage directory", filepath.Join(dir, e.Name()))
	}
}

// Writes and removals are confined to the storage directory: a path that leaves it with ".." or
// through a symbolic link fails, and nothing is written or removed outside.
func TestFileStorage_StaysInBaseDir(t *testing.T) {
	parent := t.TempDir()
	base := filepath.Join(parent, "base")
	if err := os.MkdirAll(base, 0o755); err != nil {
		t.Fatal(err)
	}
	store := NewFileStorage(base)

	for _, path := range []string{"../escaped.json", "sub/../../escaped.json"} {
		if err := store.Write(path, []byte("x")); err == nil {
			t.Errorf("Write(%q): expected an error", path)
		}
		if w, err := store.WriteStream(path); err == nil {
			w.Close()
			t.Errorf("WriteStream(%q): expected an error", path)
		}
	}
	if _, err := os.Stat(filepath.Join(parent, "escaped.json")); !os.IsNotExist(err) {
		t.Errorf("a file was written next to the storage directory: %v", err)
	}

	victim := filepath.Join(parent, "victim.json")
	if err := os.WriteFile(victim, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := store.Remove("../victim.json"); err == nil {
		t.Error("Remove: expected an error")
	}
	if _, err := os.Stat(victim); err != nil {
		t.Errorf("a file outside the storage directory was removed: %v", err)
	}

	// An absolute path is resolved inside the storage directory, as before.
	if err := store.Write("/abs/inside.json", []byte("x")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(base, "abs", "inside.json")); err != nil {
		t.Error(err)
	}

	if runtime.GOOS == "windows" {
		return
	}
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(base, "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(outside, "target.json"), filepath.Join(base, "leaf.json")); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"link/escaped.json", "link/sub/escaped.json", "leaf.json"} {
		if err := store.Write(path, []byte("x")); err == nil {
			t.Errorf("Write(%q): expected an error", path)
		}
		if w, err := store.WriteStream(path); err == nil {
			w.Close()
			t.Errorf("WriteStream(%q): expected an error", path)
		}
	}
	requireNoEntries(t, outside)

	// Reading through the link still works.
	if err := os.WriteFile(filepath.Join(outside, "readable.json"), []byte("r"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := store.Read("link/readable.json"); err != nil || string(got) != "r" {
		t.Errorf("Read through a link: %q, %v", got, err)
	}
}

func TestFileStorageWithin(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses absolute POSIX paths")
	}
	for name, newStore := range map[string]func(baseDir, rootDir string) Storage{
		"ordinary": NewFileStorageWithin,
		"private":  NewPrivateFileStorageWithin,
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			store := newStore("/", root)

			inside := filepath.Join(root, "sub", "inside.json")
			if err := store.Write(inside, []byte("x")); err != nil {
				t.Fatal(err)
			}
			if got, err := store.Read(inside); err != nil || string(got) != "x" {
				t.Errorf("read back %q, %v", got, err)
			}
			if name == "private" {
				requirePerm(t, inside, 0600)
			}
			if err := store.Remove(inside); err != nil {
				t.Errorf("Remove inside the root: %v", err)
			}

			outside := t.TempDir()
			if err := store.Write(filepath.Join(outside, "escaped.json"), []byte("x")); err == nil {
				t.Error("Write outside the root: expected an error")
			}
			if w, err := store.WriteStream(filepath.Join(outside, "escaped.json")); err == nil {
				w.Close()
				t.Error("WriteStream outside the root: expected an error")
			}
			requireNoEntries(t, outside)
		})
	}
}
