package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

func TestApprovedPartialLifetimeLimitsWorkloadHistory(t *testing.T) {
	root := t.TempDir()
	anchor := time.Now().UTC().Truncate(24 * time.Hour).Format(time.RFC3339)
	if err := run(anchor, root, "../../partial-lifetime.json", "node-uid", "pod-uid", "namespace-uid", "app"); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "Opencost", "pilot", "collector")
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 289 {
		t.Fatalf("got %d WAL files and error %v, want 289 files", len(files), err)
	}
	for _, tc := range []struct {
		index     int
		workload  bool
		testLabel string
	}{{71, false, "before"}, {72, true, "first"}, {216, true, "last"}, {217, false, "after"}} {
		t.Run(tc.testLabel, func(t *testing.T) {
			data, err := os.ReadFile(filepath.Join(dir, files[tc.index].Name()))
			if err != nil {
				t.Fatal(err)
			}
			var update metric.UpdateSet
			if err := update.UnmarshalBinary(data); err != nil {
				t.Fatal(err)
			}
			hasWorkload, hasNode := false, false
			for _, entry := range update.Updates {
				if entry.Name == metric.KubePodContainerStatusRunning {
					hasWorkload = true
				}
				if entry.Name == metric.KubeNodeStatusCapacityCPUCores {
					hasNode = true
				}
			}
			if hasWorkload != tc.workload || !hasNode {
				t.Fatalf("workload=%v node=%v, want workload=%v and node=true", hasWorkload, hasNode, tc.workload)
			}
		})
	}
}
