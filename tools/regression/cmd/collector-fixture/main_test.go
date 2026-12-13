package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

func TestApprovedBaselineWritesCollectorHistory(t *testing.T) {
	root := t.TempDir()
	anchor := time.Now().UTC().Truncate(24 * time.Hour).Format(time.RFC3339)
	if err := run(anchor, root, "../../baseline.json", "node-uid", "pod-uid", "namespace-uid", "app"); err != nil {
		t.Fatal(err)
	}
	files, err := os.ReadDir(filepath.Join(root, "Opencost", "pilot", "collector"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 289 {
		t.Fatalf("expected 289 five-minute updates, got %d", len(files))
	}
	data, err := os.ReadFile(filepath.Join(root, "Opencost", "pilot", "collector", files[len(files)-1].Name()))
	if err != nil {
		t.Fatal(err)
	}
	var update metric.UpdateSet
	if err := update.UnmarshalBinary(data); err != nil {
		t.Fatal(err)
	}
	fixture, err := os.ReadFile("../../baseline.json")
	if err != nil {
		t.Fatal(err)
	}
	var manifest struct {
		Inputs struct {
			PodLabels map[string]string `json:"pod_labels"`
		} `json:"inputs"`
	}
	if err := json.Unmarshal(fixture, &manifest); err != nil {
		t.Fatal(err)
	}
	found := false
	foundLabels := false
	for _, entry := range update.Updates {
		if entry.Name == metric.KubePodLabels {
			foundLabels = true
			for key, want := range manifest.Inputs.PodLabels {
				if got := entry.AdditionalInfo["label_"+key]; got != want {
					t.Fatalf("unexpected label %s: got %q, want %q", key, got, want)
				}
			}
			if entry.Labels["uid"] != "pod-uid" {
				t.Fatalf("unexpected label identity: %+v", entry.Labels)
			}
		}
		if entry.Name == metric.ContainerCPUUsageSecondsTotal {
			found = true
			if entry.Value != 21600 || entry.Labels["uid"] != "pod-uid" || entry.Labels["container"] != "app" {
				t.Fatalf("unexpected final counter: %+v", entry)
			}
		}
	}
	if !found {
		t.Fatal("missing workload CPU counter")
	}
	if !foundLabels {
		t.Fatal("missing pod label history")
	}
}

func TestApprovedBaselineRejectsNonMidnightAnchor(t *testing.T) {
	err := run("2026-12-13T01:00:00Z", t.TempDir(), "../../baseline.json", "node-uid", "pod-uid", "namespace-uid", "app")
	if err == nil || !strings.Contains(err.Error(), "UTC midnight") {
		t.Fatalf("expected a UTC-midnight error, got %v", err)
	}
}

func TestApprovedBaselineRejectsNonemptyStorage(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "existing"), []byte("existing data"), 0600); err != nil {
		t.Fatal(err)
	}
	anchor := time.Now().UTC().Truncate(24 * time.Hour).Format(time.RFC3339)
	err := run(anchor, root, "../../baseline.json", "node-uid", "pod-uid", "namespace-uid", "app")
	if err == nil || !strings.Contains(err.Error(), "must be empty") {
		t.Fatalf("expected a nonempty-storage error, got %v", err)
	}
}
