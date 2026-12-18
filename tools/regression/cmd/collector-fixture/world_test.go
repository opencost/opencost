package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestSanitizedPodLabelsKeepBothCollidingKeys(t *testing.T) {
	// kube-state-metrics rewrites both keys to label_app_kubernetes_io_name.
	got := sanitizedPodLabels(map[string]string{"app.kubernetes.io/name": "a", "app_kubernetes_io_name": "b"})
	want := map[string]string{"label_app_kubernetes_io_name": "a", "label_app_kubernetes_io_name_conflict1": "b"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestRunWorldRefusesMultiClusterWorlds(t *testing.T) {
	dir := t.TempDir()
	out := filepath.Join(dir, "wal")
	if err := os.Mkdir(out, 0o755); err != nil {
		t.Fatal(err)
	}
	world := filepath.Join(dir, "world.json")
	body := `{"resolution_seconds":300,"days":1,"node":{"name":"n"},"clusters":[{"id":"pilot","node_uid":"u"},{"id":"other","node_uid":"v"}]}`
	if err := os.WriteFile(world, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	err := runWorld("2026-12-17T00:00:00Z", out, world)
	if err == nil || !strings.Contains(err.Error(), "Prometheus-only") {
		t.Fatalf("expected a multi-cluster refusal, got %v", err)
	}
}
