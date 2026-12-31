package repo

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFind(t *testing.T) {
	root := t.TempDir()
	deep := filepath.Join(root, "pkg", "costmodel")
	for dir, file := range map[string]string{deep: "", filepath.Join(root, "tools", "regression"): "versions.json"} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if file != "" {
			if err := os.WriteFile(filepath.Join(dir, file), []byte("{}"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	got, err := Find(deep)
	if err != nil || got != root {
		t.Fatalf("Find(%s) = %q, %v; want %q", deep, got, err, root)
	}
	if _, err := Find(t.TempDir()); err == nil {
		t.Fatal("a directory outside any checkout was accepted")
	}
}
