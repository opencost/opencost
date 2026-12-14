package config

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// Configuration files can carry cloud credentials, so the default store writes them readable by their owner only,
// and tightens a file that an earlier version left with looser permissions.
func TestNewConfigFileManager_DefaultStoreWritesPrivateFiles(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mode bits are not meaningful on windows")
	}
	dir := t.TempDir()
	cfm := NewConfigFileManager(nil)

	path := filepath.Join(dir, "default.json")
	if err := cfm.ConfigFileAt(path).Write([]byte(`{"awsServiceKeySecret":"x"}`)); err != nil {
		t.Fatal(err)
	}
	requireMode(t, path, 0600)

	loose := filepath.Join(dir, "azure.json")
	if err := os.WriteFile(loose, []byte("{}"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(loose, 0644); err != nil {
		t.Fatal(err)
	}
	if err := cfm.ConfigFileAt(loose).Write([]byte(`{"azureClientSecret":"x"}`)); err != nil {
		t.Fatal(err)
	}
	requireMode(t, loose, 0600)
}

func requireMode(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %s", path, err)
	}
	if got := info.Mode().Perm(); got != want {
		t.Errorf("%s: mode is %o, want %o", path, got, want)
	}
}
