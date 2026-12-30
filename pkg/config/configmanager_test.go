package config

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	coreenv "github.com/opencost/opencost/core/pkg/env"
)

// With the default storage, config files are addressed by absolute path, and writes are confined to
// the config directory.
func TestNewConfigFileManagerConfinesWritesToConfigPath(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses absolute POSIX paths")
	}
	configDir := t.TempDir()
	t.Setenv(coreenv.ConfigPathEnvVar, configDir)
	manager := NewConfigFileManager(nil)

	inside := manager.ConfigFileAt(filepath.Join(configDir, "aws.json"))
	if err := inside.Write([]byte(`{"provider":"aws"}`)); err != nil {
		t.Fatalf("write inside the config directory: %s", err)
	}
	if got, err := inside.Read(); err != nil || string(got) != `{"provider":"aws"}` {
		t.Errorf("read back %q, %v", got, err)
	}

	outsideDir := t.TempDir()
	for name, path := range map[string]string{
		"absolute path": filepath.Join(outsideDir, "aws.json"),
		"dot-dot":       filepath.Join(configDir, "..", filepath.Base(outsideDir), "aws.json"),
	} {
		if err := manager.ConfigFileAt(path).Write([]byte("x")); err == nil {
			t.Errorf("%s: expected an error writing %s", name, path)
		}
	}

	if err := os.Symlink(outsideDir, filepath.Join(configDir, "link")); err != nil {
		t.Fatal(err)
	}
	if err := manager.ConfigFileAt(filepath.Join(configDir, "link", "aws.json")).Write([]byte("x")); err == nil {
		t.Error("symlink: expected an error")
	}

	entries, err := os.ReadDir(outsideDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		t.Errorf("%s was written outside the config directory", e.Name())
	}
}

// Configuration files can carry cloud credentials, so the default store writes them readable by their owner only,
// and tightens a file that an earlier version left with looser permissions.
func TestNewConfigFileManager_DefaultStoreWritesPrivateFiles(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mode bits are not meaningful on windows")
	}
	dir := t.TempDir()
	// The default store only writes inside the config directory.
	t.Setenv(coreenv.ConfigPathEnvVar, dir)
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
