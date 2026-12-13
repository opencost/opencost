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
