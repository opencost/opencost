package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

func TestApprovedOneMinuteReplay(t *testing.T) {
	root := t.TempDir()
	if err := run("2026-12-13T00:00:00Z", root, "../../resolution-1m.json", "node-uid", "pod-uid", "namespace-uid", "container-0"); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "Opencost", "pilot", "collector")
	files, err := os.ReadDir(path)
	if err != nil || len(files) != 1441 {
		t.Fatalf("expected 1441 one-minute WAL updates, got %d: %v", len(files), err)
	}
	var previous int64
	for i, file := range files {
		data, err := os.ReadFile(filepath.Join(path, file.Name()))
		if err != nil {
			t.Fatal(err)
		}
		var set metric.UpdateSet
		if err := set.UnmarshalBinary(data); err != nil {
			t.Fatal(err)
		}
		timestamp := set.Timestamp.Unix()
		if i > 0 && timestamp-previous != 60 {
			t.Fatalf("timestamp spacing is %d seconds, want 60", timestamp-previous)
		}
		previous = timestamp
	}
}
