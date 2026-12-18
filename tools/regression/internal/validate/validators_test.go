package validate

import (
	"encoding/json"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Source: test_validators.py TruncationSignatureTest, using baseline.json expected costs.
func TestTruncatedTo(t *testing.T) {
	expected := loadExpected(t, filepath.Join("..", "..", "baseline.json"))
	share := big.NewRat(1, 24)
	exact := allocation("2026-12-15T01:00:00Z", 0.01581, 0.00424)
	if !TruncatedTo(exact, "2026-12-15T00:00:00Z", 1, share, "allocation", expected) {
		t.Fatal("exact collector truncation was not recognized")
	}
	for _, part := range []map[string]any{
		allocation("2026-12-15T02:00:00Z", 0.01581, 0.00424),
		allocation("2026-12-15T01:00:00Z", 0.0, 0.00424),
	} {
		if TruncatedTo(part, "2026-12-15T00:00:00Z", 1, share, "allocation", expected) {
			t.Fatalf("wrong interval or cost recognized as the known defect: %#v", part["default"])
		}
	}
}

func allocation(end string, cpu, ram float64) map[string]any {
	return map[string]any{"default": map[string]any{
		"start": "2026-12-15T00:00:00Z", "end": end,
		"cpuCost": cpu, "ramCost": ram, "networkCost": 0, "pvCost": 0, "gpuCost": 0,
	}}
}

// Source: test_validators.py TimeWindowsTest.test_short_hourly_response_fails_on_either_source.
func TestTimeWindowsShortHourlyResponse(t *testing.T) {
	root := t.TempDir()
	writeJSON(t, filepath.Join(root, "allocation-hourly.json"), map[string]any{"code": 200, "data": []any{}})
	writeJSON(t, filepath.Join(root, "summary-hourly.json"), map[string]any{"code": 200, "data": map[string]any{"sets": []any{map[string]any{"allocations": map[string]any{}}}}})
	expected := loadExpected(t, filepath.Join("..", "..", "baseline.json"))
	err := CheckTimeWindows(root, time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC), expected)
	if err == nil || !strings.Contains(err.Error(), "expected 24 hourly sets") {
		t.Fatalf("err = %v, want expected 24 hourly sets", err)
	}
}

// Source: test_world.py ValidateWorldTest, using the captured Prometheus lifecycle output.
func TestLifecycleCapture(t *testing.T) {
	anchor := time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC)
	capture := filepath.Join("..", "..", "testdata", "world-lifecycle")
	run := func(t *testing.T, mutate func(name string, doc map[string]any)) error {
		t.Helper()
		target := t.TempDir()
		if err := os.Mkdir(filepath.Join(target, "primary"), 0o755); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"allocation.json", "namespace.json"} {
			raw, err := os.ReadFile(filepath.Join(capture, "primary", name))
			if err != nil {
				t.Fatal(err)
			}
			var doc map[string]any
			if err := json.Unmarshal(raw, &doc); err != nil {
				t.Fatal(err)
			}
			if mutate != nil {
				mutate(name, doc)
			}
			writeJSON(t, filepath.Join(target, "primary", name), doc)
		}
		_, err := ValidateWorld(WorldRequest{
			World: filepath.Join(capture, "world.json"), Fixture: filepath.Join(capture, "fixture.json"),
			ResultDir: target, Anchor: anchor, Source: "prometheus",
		}, func(string, string) error { return nil })
		return err
	}
	if err := run(t, nil); err != nil {
		t.Fatal(err)
	}
	if err := run(t, func(name string, doc map[string]any) {
		if name != "allocation.json" {
			return
		}
		for _, row := range asMap(asList(doc["data"])[0]) {
			item := asMap(row)
			cost, _ := floatOf(item["cpuCost"])
			item["cpuCost"] = cost * 2
			break
		}
	}); err == nil {
		t.Fatal("doubled cpu cost was accepted")
	}
	if err := run(t, func(name string, doc map[string]any) {
		if name != "allocation.json" {
			return
		}
		rows := asMap(asList(doc["data"])[0])
		for key := range rows {
			if strings.Contains(key, "reborn") {
				delete(rows, key)
				break
			}
		}
	}); err == nil {
		t.Fatal("missing incarnation was accepted")
	}
	if err := run(t, func(name string, doc map[string]any) {
		if name != "allocation.json" {
			return
		}
		rows := asMap(asList(doc["data"])[0])
		var row map[string]any
		for _, value := range rows {
			copied := map[string]any{}
			for k, v := range asMap(value) {
				copied[k] = v
			}
			row = copied
			break
		}
		row["name"] = "default/ghost/uid/container-0"
		rows["default/ghost/uid/container-0"] = row
	}); err == nil {
		t.Fatal("unexpected allocation was accepted")
	}
}

// A zero CPU average must be rejected with the text the harness searches for.
func TestBaselineRejectsZeroCPUUsage(t *testing.T) {
	dir := writePassingBaseline(t)
	allocPath := filepath.Join(dir, "allocation.json")
	var doc map[string]any
	raw, err := os.ReadFile(allocPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	item := asMap(asMap(asList(doc["data"])[0])["default/pod-000000 pod-uid/container-0"])
	item["cpuCoreUsageAverage"] = 0
	writeJSON(t, allocPath, doc)
	_, err = ValidateBaseline(baselineRequest(t, dir), nil)
	if err == nil || err.Error() != "expected 0.25000 within 1e-06, got 0.0" {
		t.Fatalf("err = %v", err)
	}
}

func TestBaselineAcceptsIndependentDay(t *testing.T) {
	dir := writePassingBaseline(t)
	message, err := ValidateBaseline(baselineRequest(t, dir), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(message, "native CSV") {
		t.Fatalf("message = %q", message)
	}
}

func TestBaselineRejectsCSVHeader(t *testing.T) {
	dir := writePassingBaseline(t)
	if err := os.WriteFile(filepath.Join(dir, "export.csv"), []byte("Date\n2026-12-15\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := ValidateBaseline(baselineRequest(t, dir), nil)
	if err == nil || !strings.Contains(err.Error(), "CSV header mismatch") {
		t.Fatalf("err = %v", err)
	}
}

func TestNoWorkloadRejectsInventedAllocation(t *testing.T) {
	dir := writeEmptyDay(t)
	writeJSON(t, filepath.Join(dir, "allocation.json"), map[string]any{"code": 200, "data": []any{map[string]any{"default": map[string]any{}}}})
	_, err := ValidateNoWorkload(noWorkloadRequest(t, dir))
	if err == nil || !strings.Contains(err.Error(), "an allocation was reported although nothing ran") {
		t.Fatalf("err = %v", err)
	}
}

func TestNoWorkloadAcceptsEmptyDay(t *testing.T) {
	dir := writeEmptyDay(t)
	message, err := ValidateNoWorkload(noWorkloadRequest(t, dir))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(message, "No allocation") {
		t.Fatalf("message = %q", message)
	}
}

func TestWorldRejectsUnknownScenario(t *testing.T) {
	dir := t.TempDir()
	writeJSON(t, filepath.Join(dir, "world.json"), map[string]any{"pods": []any{}})
	writeJSON(t, filepath.Join(dir, "fixture.json"), map[string]any{"id": "not-a-world"})
	_, err := ValidateWorld(WorldRequest{
		World: filepath.Join(dir, "world.json"), Fixture: filepath.Join(dir, "fixture.json"),
		ResultDir: dir, Anchor: time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC), Source: "prometheus",
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "no validator for not-a-world") {
		t.Fatalf("err = %v", err)
	}
}

func loadExpected(t *testing.T, path string) map[string]any {
	t.Helper()
	expected, err := FixtureExpected(path)
	if err != nil {
		t.Fatal(err)
	}
	return expected
}

func writeJSON(t *testing.T, path string, v any) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
}

func baselineRequest(t *testing.T, dir string) BaselineRequest {
	t.Helper()
	anchor, err := time.Parse(time.RFC3339, "2026-12-16T00:00:00Z")
	if err != nil {
		t.Fatal(err)
	}
	return BaselineRequest{
		Allocation: filepath.Join(dir, "allocation.json"),
		Assets:     filepath.Join(dir, "assets.json"),
		Summary:    filepath.Join(dir, "summary.json"),
		Metrics:    filepath.Join(dir, "metrics.txt"),
		CSV:        filepath.Join(dir, "export.csv"),
		Anchor:     anchor,
		PodUID:     "pod-uid",
		NodeUID:    "node-uid",
		Container:  "app",
		Fixture:    filepath.Join("..", "..", "baseline.json"),
		Source:     "prometheus",
		CSVMode:    "none",
	}
}

func writePassingBaseline(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	item := map[string]any{
		"properties": map[string]any{
			"cluster": "pilot", "namespace": "default", "node": "node-000000",
			"pod": "pod-000000 pod-uid", "container": "app",
		},
		"window":                 map[string]any{"start": "2026-12-15T00:00:00Z", "end": "2026-12-16T00:00:00Z"},
		"start":                  "2026-12-15T00:00:00Z",
		"end":                    "2026-12-16T00:00:00Z",
		"minutes":                1440,
		"cpuCores":               0.5,
		"cpuCoreRequestAverage":  0.5,
		"cpuCoreUsageAverage":    0.25,
		"cpuCoreHours":           12,
		"ramBytes":               1073741824,
		"ramByteUsageAverage":    805306368,
		"ramByteHours":           25769803776,
		"networkReceiveBytes":    0,
		"networkTransferBytes":   0,
		"gpuCount":               0,
		"gpuHours":               0,
		"cpuCost":                0.37933,
		"ramCost":                0.10169,
		"networkCost":            0,
		"networkCrossZoneCost":   0,
		"networkCrossRegionCost": 0,
		"networkInternetCost":    0,
		"pvCost":                 0,
		"gpuCost":                0,
		"totalCost":              0.48102,
	}
	writeJSON(t, filepath.Join(dir, "allocation.json"), map[string]any{
		"code": 200,
		"data": []any{map[string]any{"default/pod-000000 pod-uid/container-0": item}},
	})
	writeJSON(t, filepath.Join(dir, "assets.json"), map[string]any{
		"code": 200,
		"data": map[string]any{"node": map[string]any{
			"properties":   map[string]any{"name": "node-000000", "cluster": "pilot", "providerID": "pilot-provider"},
			"window":       map[string]any{"start": "2026-12-15T00:00:00Z", "end": "2026-12-16T00:00:00Z"},
			"cpuCores":     2,
			"ramBytes":     4294967296,
			"cpuCoreHours": 48,
			"ramByteHours": 103079215104,
			"cpuCost":      1.517328,
			"ramCost":      0.406752,
			"gpuCount":     0,
			"GPUHours":     0,
			"gpuCost":      0,
			"totalCost":    1.92408,
		}},
	})
	summaryItem := map[string]any{
		"start": "2026-12-15T00:00:00Z", "end": "2026-12-16T00:00:00Z",
		"cpuCoreRequestAverage": 0.5, "cpuCoreUsageAverage": 0.25,
		"ramByteRequestAverage": 1073741824, "ramByteUsageAverage": 805306368,
		"cpuCost": 0.379332, "ramCost": 0.101688, "networkCost": 0, "pvCost": 0, "gpuCost": 0,
	}
	writeJSON(t, filepath.Join(dir, "summary.json"), map[string]any{
		"code": 200,
		"data": map[string]any{
			"window": map[string]any{"start": "2026-12-15T00:00:00Z", "end": "2026-12-16T00:00:00Z"},
			"sets": []any{map[string]any{
				"window":      map[string]any{"start": "2026-12-15T00:00:00Z", "end": "2026-12-16T00:00:00Z"},
				"allocations": map[string]any{"default/pod-000000 pod-uid/container-0": summaryItem},
			}},
		},
	})
	metrics := "node_cpu_hourly_cost{node=\"node-000000\",uid=\"node-uid\"} 0.031611\n" +
		"node_ram_hourly_cost{node=\"node-000000\",uid=\"node-uid\"} 0.004237\n"
	if err := os.WriteFile(filepath.Join(dir, "metrics.txt"), []byte(metrics), 0o644); err != nil {
		t.Fatal(err)
	}
	csv := "Date,Namespace,Cluster,ControllerKind,ControllerName,Pod,Container,CPUCoreUsageAverage,CPUCoreRequestAverage,RAMBytesUsageAverage,RAMBytesRequestAverage,NetworkReceiveBytes,NetworkTransferBytes,GPUs,PVBytes,CPUCost,RAMCost,NetworkCost,PVCost,GPUCost,TotalCost\n" +
		"2026-12-15,default,pilot,,,pod-000000 pod-uid,app,0.25,0.5,805306368,1073741824,0,0,0,0,0.379332,0.101688,0,0,0,0.48102\n"
	if err := os.WriteFile(filepath.Join(dir, "export.csv"), []byte(csv), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func noWorkloadRequest(t *testing.T, dir string) NoWorkloadRequest {
	t.Helper()
	anchor, err := time.Parse(time.RFC3339, "2026-12-16T00:00:00Z")
	if err != nil {
		t.Fatal(err)
	}
	return NoWorkloadRequest{
		QueryDir: dir,
		Assets:   filepath.Join(dir, "assets.json"),
		Metrics:  filepath.Join(dir, "metrics.txt"),
		Fixture:  filepath.Join("..", "..", "baseline.json"),
		NodeUID:  "node-uid",
		Anchor:   anchor,
	}
}

func writeEmptyDay(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for _, name := range []string{"allocation.json", "allocation-namespace.json", "allocation-node.json", "allocation-idle-cluster.json"} {
		writeJSON(t, filepath.Join(dir, name), map[string]any{"code": 200, "data": []any{map[string]any{}}})
	}
	writeJSON(t, filepath.Join(dir, "allocation-idle-cluster.json"), map[string]any{"code": 200, "data": []any{nil}})
	for _, name := range []string{"summary.json", "summary-namespace.json"} {
		writeJSON(t, filepath.Join(dir, name), map[string]any{"code": 200, "data": map[string]any{"sets": []any{}}})
	}
	writeJSON(t, filepath.Join(dir, "assets.json"), map[string]any{"code": 200, "data": map[string]any{
		"node": map[string]any{"properties": map[string]any{"name": "node-000000"}, "totalCost": 1.92408},
	}})
	if err := os.WriteFile(filepath.Join(dir, "metrics.txt"), []byte("node_cpu_hourly_cost{uid=\"node-uid\"} 0.031611\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}
