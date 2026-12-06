package attribution

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeConfig(t *testing.T, path, producerName string, modTime time.Time) {
	t.Helper()
	yaml := "producers:\n" +
		"  - name: " + producerName + "\n" +
		"    inputTokensSeries: " + producerName + "_in\n" +
		"    outputTokensSeries: " + producerName + "_out\n"
	if err := os.WriteFile(path, []byte(yaml), 0o644); err != nil {
		t.Fatalf("writing config: %v", err)
	}
	if err := os.Chtimes(path, modTime, modTime); err != nil {
		t.Fatalf("setting mtime: %v", err)
	}
}

// An unchanged file is served from the memo: the second call returns the
// same parsed mappings (same pointers) without re-reading the file.
func TestLoadFileCached_MemoizesUnchangedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "attribution.yaml")
	writeConfig(t, path, "p1", time.Now().Add(-time.Hour))

	first, err := LoadFileCached(path)
	if err != nil {
		t.Fatalf("first load: %v", err)
	}
	if len(first) != 1 || first[0].Name != "p1" {
		t.Fatalf("unexpected first load: %+v", first)
	}

	second, err := LoadFileCached(path)
	if err != nil {
		t.Fatalf("second load: %v", err)
	}
	if len(second) != len(first) || first[0] != second[0] {
		t.Errorf("unchanged file must be served from the memo (same mappings), got different parses")
	}
}

// A modification-time change triggers a reload: the new producer is visible.
func TestLoadFileCached_ReloadsOnModification(t *testing.T) {
	path := filepath.Join(t.TempDir(), "attribution.yaml")
	writeConfig(t, path, "p1", time.Now().Add(-2*time.Hour))

	if m, _ := LoadFileCached(path); m[0].Name != "p1" {
		t.Fatalf("unexpected initial load: %+v", m)
	}

	writeConfig(t, path, "p2", time.Now())
	m, err := LoadFileCached(path)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if len(m) != 1 || m[0].Name != "p2" {
		t.Errorf("modified file must be reloaded, got %+v", m)
	}
}

// A file that becomes unreadable after a good parse keeps serving the last
// good configuration (with a warning) rather than dropping attribution.
func TestLoadFileCached_ServesStaleWhenFileRemoved(t *testing.T) {
	path := filepath.Join(t.TempDir(), "attribution.yaml")
	writeConfig(t, path, "p1", time.Now().Add(-time.Hour))

	if m, err := LoadFileCached(path); err != nil || m[0].Name != "p1" {
		t.Fatalf("initial load: mappings=%+v err=%v", m, err)
	}

	if err := os.Remove(path); err != nil {
		t.Fatalf("removing config: %v", err)
	}
	m, err := LoadFileCached(path)
	if err != nil {
		t.Fatalf("removed file with a previous good parse must serve stale, got error: %v", err)
	}
	if len(m) != 1 || m[0].Name != "p1" {
		t.Errorf("stale mappings must be the last good parse, got %+v", m)
	}
}

// A file that was never parsed successfully returns an error.
func TestLoadFileCached_ErrorWhenNeverLoaded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.yaml")
	if _, err := LoadFileCached(path); err == nil {
		t.Error("expected an error for a file that was never loaded")
	}
}

// Defaults are applied to parsed mappings.
func TestLoadFileCached_AppliesDefaults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "attribution.yaml")
	if err := os.WriteFile(path, []byte("producers:\n  - inputTokensSeries: in_total\n"), 0o644); err != nil {
		t.Fatalf("writing config: %v", err)
	}

	m, err := LoadFileCached(path)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(m) != 1 {
		t.Fatalf("expected 1 producer, got %d", len(m))
	}
	p := m[0]
	if p.Name != "default" || p.TenantLabel != "tenant_id" || p.ModelLabel != "serving_model" ||
		p.NamespaceLabel != "deployment_namespace" || p.IdentitySentinel != "unattributed" {
		t.Errorf("defaults not applied: %+v", p)
	}
}
