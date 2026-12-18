package bingen

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func writeScenario(t *testing.T, o outputs, rows string) string {
	t.Helper()
	dir := t.TempDir()
	writeJSON(t, filepath.Join(dir, "bingen-fixture.json"), o.fixture)
	writeJSON(t, filepath.Join(dir, "scenario.json"), o.scenario)
	for name, v := range map[string]Object{"allocation.json": o.api.Allocation, "summary.json": o.api.Summary, "assets.json": o.api.Assets, "allocation-idle-node.json": o.api.Idle} {
		writeJSON(t, filepath.Join(dir, name), v)
	}
	store := writeStore(t, o)
	if err := os.Rename(store, filepath.Join(dir, "bingen-output")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "export.csv"), []byte(rows), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func csvFor(o outputs, dates ...string) string {
	text := "Date,CPUCost,RAMCost,NetworkCost,CPUCoreUsageAverage,RAMBytesUsageAverage\n"
	for _, date := range dates {
		text += date + "," + o.api.CSVRow["CPUCost"] + "," + o.api.CSVRow["RAMCost"] + "," + o.api.CSVRow["NetworkCost"] + "," + o.api.CSVRow["CPUCoreUsageAverage"] + "," + o.api.CSVRow["RAMBytesUsageAverage"] + "\n"
	}
	return text
}

func readResults(t *testing.T, dir string) []Object {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "bingen-results.json"))
	if err != nil {
		t.Fatal(err)
	}
	var parsed struct{ Results []Object }
	if err := json.Unmarshal(data, &parsed); err != nil {
		t.Fatal(err)
	}
	return parsed.Results
}

// Source: verify_bingen.py main.
func TestVerify(t *testing.T) {
	decoder := fakeDecoder(t)
	for _, tc := range []struct {
		fixture string
		kinds   []string
	}{
		{"baseline.json", []string{"allocation", "asset", "kubemodel"}},
		{"network-cost.json", []string{"allocation", "asset", "kubemodel", "network-insight"}},
	} {
		t.Run(tc.fixture+" records a passed control per output", func(t *testing.T) {
			o := newOutputs(t, tc.fixture)
			dir := writeScenario(t, o, csvFor(o, "2026-12-12", "2026-12-11"))
			if err := Verify(dir, decoder); err != nil {
				t.Fatal(err)
			}
			results := readResults(t, dir)
			var got []string
			for _, r := range results {
				if r["status"] != "passed" || r["source"] != "prometheus" {
					t.Errorf("result = %v", r)
				}
				got = append(got, r["output"].(string))
			}
			if !jsonEqual(got, tc.kinds) {
				t.Errorf("outputs = %v, want %v", got, tc.kinds)
			}
		})
	}
	failures := []struct {
		name   string
		build  func(t *testing.T) string
		want   string
		failed bool
	}{
		{"no completed-day CSV row", func(t *testing.T) string {
			o := newOutputs(t, "baseline.json")
			return writeScenario(t, o, csvFor(o, "2026-12-11"))
		}, "completed-day CSV rows: expected 1, got 0", true},
		{"two completed-day CSV rows", func(t *testing.T) string {
			o := newOutputs(t, "baseline.json")
			return writeScenario(t, o, csvFor(o, "2026-12-12", "2026-12-12"))
		}, "completed-day CSV rows: expected 1, got 2", true},
		{"persisted allocation is wrong", func(t *testing.T) string {
			o := newOutputs(t, "baseline.json")
			o.allocation()["cpuCost"] = 7.0
			return writeScenario(t, o, csvFor(o, "2026-12-12"))
		}, "allocation cpuCost", true},
		{"persisted kubemodel is wrong", func(t *testing.T) string {
			o := newOutputs(t, "baseline.json")
			o.decoded["kubemodel"]["cluster"].(Object)["provider"] = "AWS"
			return writeScenario(t, o, csvFor(o, "2026-12-12"))
		}, "KubeModel cluster provider", true},
		{"network output does not match the seeded rates", func(t *testing.T) string {
			o := newOutputs(t, "network-cost.json")
			o.decoded["network-insight"]["networkInsights"].(Object)["pilot/default/pod-000000"].(Object)["networkCost"] = 1.0
			return writeScenario(t, o, csvFor(o, "2026-12-12"))
		}, "network workload networkCost", true},
		{"API disagrees with the persisted output", func(t *testing.T) string {
			o := newOutputs(t, "baseline.json")
			o.apiRow()["cpuCost"] = 0.5
			return writeScenario(t, o, csvFor(o, "2026-12-12"))
		}, "allocation API cpuCost", true},
	}
	for _, tc := range failures {
		t.Run(tc.name, func(t *testing.T) {
			dir := tc.build(t)
			mustFail(t, Verify(dir, decoder), tc.want)
			results := readResults(t, dir)
			if len(results) == 0 || results[len(results)-1]["status"] != "failed" || results[len(results)-1]["output"] != "compute-export" {
				t.Fatalf("results = %v", results)
			}
		})
	}
	t.Run("missing input is a failed record", func(t *testing.T) {
		dir := t.TempDir()
		mustFail(t, Verify(dir, decoder), "bingen-fixture.json")
		if r := readResults(t, dir); len(r) != 1 || r[0]["status"] != "failed" {
			t.Fatalf("results = %v", r)
		}
	})
}
