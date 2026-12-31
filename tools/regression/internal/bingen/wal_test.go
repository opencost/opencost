package bingen

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const (
	walEarliest = "2026-12-12T10:00:00Z"
	walLatest   = "2026-12-12T11:00:00Z"
)

func update(name string, labels Object, value float64, info Object) Object {
	var infoValue any
	if info != nil {
		infoValue = info
	}
	return Object{"name": name, "labels": labels, "value": value, "additionalInfo": infoValue}
}

func walRecord(t *testing.T, timestamp string, updates ...Object) Object {
	t.Helper()
	list := make([]any, len(updates))
	for i, u := range updates {
		list[i] = u
	}
	return mustJSON(t, Object{"timestamp": timestamp, "updates": list})
}

func expectedList(t *testing.T, updates ...Object) []Object {
	out := make([]Object, len(updates))
	for i, u := range updates {
		out[i] = mustJSON(t, u)
	}
	return out
}

// Source: bingen_wal.py validate_update_set.
func TestValidateUpdateSet(t *testing.T) {
	cpu := update("node_cpu_seconds_total", Object{"uid": "n1"}, 12.5, nil)
	info := update("node_info", Object{"node": "node-000000"}, 0, Object{"node": "node-000000"})
	expected := expectedList(t, cpu, info)
	good := walRecord(t, "2026-12-12T10:30:00Z", cpu, info)
	found, err := ValidateUpdateSet(good, expected, walEarliest, walLatest, false)
	if err != nil || len(found) != 2 {
		t.Fatalf("found = %v, err = %v", found, err)
	}
	cases := []struct {
		name         string
		record       Object
		expected     []Object
		allowPartial bool
		want         string
	}{
		{"timestamp before the window", walRecord(t, "2026-12-12T09:59:59Z", cpu, info), expected, false, "WAL timestamp: expected"},
		{"timestamp after the window", walRecord(t, "2026-12-12T11:00:01Z", cpu, info), expected, false, "WAL timestamp: expected"},
		{"timestamp not a string", mustJSON(t, Object{"timestamp": 5, "updates": []any{cpu}}), expected, false, "not a string"},
		{"timestamp unparsable", walRecord(t, "yesterday", cpu), expected, false, "invalid WAL timestamp"},
		{"timestamp not UTC", walRecord(t, "2026-12-12T11:30:00+01:00", cpu, info), expected, false, "not UTC"},
		{"no updates", walRecord(t, "2026-12-12T10:30:00Z"), expected, false, "expected a nonempty list"},
		{"updates not a list", mustJSON(t, Object{"timestamp": "2026-12-12T10:30:00Z", "updates": "x"}), expected, false, "expected a nonempty list"},
		{"duplicate actual update", walRecord(t, "2026-12-12T10:30:00Z", cpu, cpu), expected, false, "duplicate actual WAL update"},
		{"duplicate expected update", good, expectedList(t, cpu, cpu), false, "duplicate expected WAL update"},
		{"no expected updates", good, nil, false, "requires independent expected updates"},
		{"update without a name", mustJSON(t, Object{"timestamp": "2026-12-12T10:30:00Z", "updates": []any{Object{"value": 1}}}), expected, false, "invalid WAL update identity"},
		{"labels not strings", walRecord(t, "2026-12-12T10:30:00Z", update("x", Object{"a": "b"}, 1, nil), Object{"name": "y", "labels": Object{"a": 1}, "value": 1}), expected, false, "invalid WAL labels for y"},
		{"labels not an object", mustJSON(t, Object{"timestamp": "2026-12-12T10:30:00Z", "updates": []any{Object{"name": "y", "labels": "z", "value": 1}}}), expected, false, "invalid WAL labels for y"},
		{"value not finite number", mustJSON(t, Object{"timestamp": "2026-12-12T10:30:00Z", "updates": []any{Object{"name": "node_info", "labels": Object{"node": "node-000000"}, "value": "0"}}}), expected, false, "invalid actual WAL value"},
		{"value is a boolean", mustJSON(t, Object{"timestamp": "2026-12-12T10:30:00Z", "updates": []any{Object{"name": "node_info", "labels": Object{"node": "node-000000"}, "value": true}}}), expected, false, "invalid actual WAL value"},
		{"missing update", walRecord(t, "2026-12-12T10:30:00Z", cpu), expected, false, "WAL update identities: missing"},
		{"unexpected update even when partial", walRecord(t, "2026-12-12T10:30:00Z", cpu, update("extra", nil, 1, nil)), expected, true, "unexpected or unvalidated"},
		{"value differs", walRecord(t, "2026-12-12T10:30:00Z", update("node_cpu_seconds_total", Object{"uid": "n1"}, 12.6, nil), info), expected, false, "value: expected 12.5, got 12.6"},
		{"additional info differs", walRecord(t, "2026-12-12T10:30:00Z", cpu, update("node_info", Object{"node": "node-000000"}, 0, Object{"node": "other"})), expected, false, "additionalInfo"},
		{"labels differ under one identity", walRecord(t, "2026-12-12T10:30:00Z", cpu, info), expectedList(t, cpu, update("node_info", Object{"node": "node-000001"}, 0, Object{"node": "node-000000"})), false, "WAL update identities"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ValidateUpdateSet(tc.record, tc.expected, walEarliest, walLatest, tc.allowPartial)
			mustFail(t, err, tc.want)
		})
	}
	t.Run("partial records are allowed when asked", func(t *testing.T) {
		found, err := ValidateUpdateSet(walRecord(t, "2026-12-12T10:30:00Z", cpu), expected, walEarliest, walLatest, true)
		if err != nil || len(found) != 1 {
			t.Fatalf("found = %v, err = %v", found, err)
		}
	})
	t.Run("value tolerance is 1e-12", func(t *testing.T) {
		near := walRecord(t, "2026-12-12T10:30:00Z", update("node_cpu_seconds_total", Object{"uid": "n1"}, 12.5+1e-13, nil), info)
		if _, err := ValidateUpdateSet(near, expected, walEarliest, walLatest, false); err != nil {
			t.Fatal(err)
		}
	})
}

func liveObjects(t *testing.T) (objects, summary, fixture, pricing Object) {
	objects = mustJSON(t, Object{
		"node": Object{"metadata": Object{"name": "node-000000", "uid": "node-uid-1", "labels": Object{"topology.kubernetes.io/region": "test-region", "kubernetes.io/hostname": "node-000000"}},
			"spec":   Object{"providerID": "pilot-provider"},
			"status": Object{"capacity": Object{"cpu": "2", "memory": "4Gi", "pods": "110"}, "allocatable": Object{"cpu": "1500m", "memory": "3Gi", "pods": "110"}}},
		"pod": Object{"metadata": Object{"name": "pod-000000", "uid": "pod-uid-1", "namespace": "default", "labels": Object{"team": "payments.core"}},
			"spec": Object{"containers": []any{Object{"name": "container-0", "resources": Object{"requests": Object{"cpu": "500m", "memory": "1Gi"}}}}}},
		"namespaces": Object{"items": []any{
			Object{"metadata": Object{"name": "default", "uid": "ns-uid-1", "labels": Object{"env": "dev"}}},
			Object{"metadata": Object{"name": "kube-system", "uid": "cluster-uid-1"}}}},
		"services": Object{"items": []any{Object{"metadata": Object{"name": "kubernetes", "uid": "svc-uid-1", "namespace": "default"},
			"spec": Object{"type": "ClusterIP", "selector": Object{"app.kubernetes.io/name": "x"}}}}},
	})
	summary = mustJSON(t, Object{"node": Object{"cpu": Object{"usageCoreNanoSeconds": 3000000000}, "fs": Object{"capacityBytes": 1000}},
		"pods": []any{Object{"network": Object{"interfaces": []any{Object{"name": "eth0", "rxBytes": 500, "txBytes": 1000}, Object{"name": "cni0", "rxBytes": 7, "txBytes": 7}}}}}})
	fixture = loadFixture(t, "baseline.json")
	pricing = mustJSON(t, Object{"CPU": "0.031611", "RAM": "0.004237", "internetNetworkEgress": "0.08", "natGatewayEgress": "0.1", "natGatewayIngress": "0.2", "regionNetworkEgress": "0.02", "zoneNetworkEgress": "0.01"})
	return
}

func updateNamed(updates []Object, name string, labels ...string) Object {
	for _, u := range updates {
		if u["name"] != name {
			continue
		}
		match := true
		for i := 0; i+1 < len(labels); i += 2 {
			l, _ := u["labels"].(Object)
			match = match && l[labels[i]] == labels[i+1]
		}
		if match {
			return u
		}
	}
	return nil
}

// Source: bingen_wal_expected.py expected_live_updates.
func TestExpectedLiveUpdates(t *testing.T) {
	objects, summary, fixture, pricing := liveObjects(t)
	updates, err := ExpectedLiveUpdates(objects, summary, fixture, pricing, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		labels []string
		value  float64
	}{
		{"node_resource_capacities", []string{"resource", "memory"}, 4294967296},
		{"node_resources_allocatable", []string{"resource", "cpu"}, 1.5},
		{"kube_node_status_capacity_cpu_cores", nil, 2},
		{"kube_node_status_allocatable_memory_bytes", nil, 3221225472},
		{"kube_pod_container_resource_requests", []string{"resource", "cpu"}, 0.5},
		{"kube_pod_container_resource_requests", []string{"resource", "memory"}, 1073741824},
		{"node_cpu_seconds_total", nil, 3},
		{"node_fs_capacity_bytes", nil, 1000},
		{"container_network_receive_bytes_total", nil, 500},
		{"container_network_transmit_bytes_total", nil, 1000},
		{"container_memory_allocation_bytes", nil, 1073741824},
		{"container_cpu_allocation", nil, 0.5},
		{"cluster_info", []string{"uid", "pilot"}, 1},
		{"kubecost_cluster_management_cost", nil, 0},
		{"kubecost_network_internet_egress_cost", nil, 0.08},
		{"kubecost_network_zone_egress_cost", nil, 0.01},
	} {
		got := updateNamed(updates, tc.name, tc.labels...)
		if got == nil || got["value"] != tc.value {
			t.Errorf("%s %v = %v, want value %v", tc.name, tc.labels, got, tc.value)
		}
	}
	count := 0
	for _, u := range updates {
		if u["name"] == "container_network_receive_bytes_total" {
			count++
		}
	}
	if count != 1 {
		t.Errorf("cni0 was counted: %d receive counters", count)
	}
	if label := updateNamed(updates, "kube_node_labels")["additionalInfo"].(Object)["label_kubernetes_io_hostname"]; label != "node-000000" {
		t.Errorf("label key sanitising: %v", label)
	}
	if updateNamed(updates, "node_total_hourly_cost") != nil {
		t.Error("price updates present without price metrics")
	}
	prices, err := ExpectedLiveUpdates(objects, summary, fixture, pricing, true)
	if err != nil {
		t.Fatal(err)
	}
	if total := updateNamed(prices, "node_total_hourly_cost"); total == nil || total["value"].(float64)-(0.031611*2+0.004237*4) > 1e-12 {
		t.Errorf("node_total_hourly_cost = %v", total)
	}
	cases := []struct {
		name   string
		change func(o Object)
		want   string
	}{
		{"unsupported quantity", func(o Object) { o["node"].(Object)["status"].(Object)["capacity"].(Object)["cpu"] = "2x" }, "unsupported simulated resource quantity"},
		{"two containers", func(o Object) {
			c := o["pod"].(Object)["spec"].(Object)["containers"].([]any)
			o["pod"].(Object)["spec"].(Object)["containers"] = append(c, c[0])
		}, "exactly one container"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			o := clone(t, objects)
			tc.change(o)
			_, err := ExpectedLiveUpdates(o, summary, fixture, pricing, false)
			mustFail(t, err, tc.want)
		})
	}
}

// Source: bingen_wal_store.py validate_wal_store.
func TestValidateWALStore(t *testing.T) {
	objects, summary, fixture, pricing := liveObjects(t)
	decoder := fakeDecoder(t)
	full, _ := ExpectedLiveUpdates(objects, summary, fixture, pricing, false)
	record := func(timestamp string, updates []Object) Object {
		return walRecord(t, timestamp, updates...)
	}
	write := func(t *testing.T, dir, name string, rec Object) {
		writeJSON(t, filepath.Join(dir, name), rec)
	}
	setup := func(t *testing.T) string { return filepath.Join(t.TempDir(), "collector") }
	validate := func(dir string) ([]WALFile, error) {
		return ValidateWALStore(dir, decoder, objects, summary, fixture, pricing, walEarliest, walLatest)
	}
	t.Run("one complete file", func(t *testing.T) {
		dir := setup(t)
		write(t, dir, "20261212103000.bingen", record("2026-12-12T10:30:00Z", full))
		files, err := validate(dir)
		if err != nil || len(files) != 1 {
			t.Fatalf("files = %d, err = %v", len(files), err)
		}
	})
	t.Run("updates spread across files", func(t *testing.T) {
		dir := setup(t)
		write(t, dir, "20261212103000.bingen", record("2026-12-12T10:30:00Z", full[:5]))
		write(t, dir, "20261212104000.bingen", record("2026-12-12T10:40:00Z", full[5:]))
		if _, err := validate(dir); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("a priced file carries its whole price group", func(t *testing.T) {
		dir := setup(t)
		priced, _ := ExpectedLiveUpdates(objects, summary, fixture, pricing, true)
		write(t, dir, "20261212103000.bingen", record("2026-12-12T10:30:00Z", priced))
		if _, err := validate(dir); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("a partial price group", func(t *testing.T) {
		dir := setup(t)
		priced, _ := ExpectedLiveUpdates(objects, summary, fixture, pricing, true)
		var trimmed []Object
		for _, u := range priced {
			if u["name"] != "node_gpu_count" {
				trimmed = append(trimmed, u)
			}
		}
		write(t, dir, "20261212103000.bingen", record("2026-12-12T10:30:00Z", trimmed))
		_, err := validate(dir)
		mustFail(t, err, "incomplete node-price update group in 20261212103000.bingen")
	})
	t.Run("missing updates are incomplete, not wrong", func(t *testing.T) {
		dir := setup(t)
		write(t, dir, "20261212103000.bingen", record("2026-12-12T10:30:00Z", full[:5]))
		_, err := validate(dir)
		var incomplete *IncompleteWALError
		if !asIncomplete(err, &incomplete) || !strings.Contains(err.Error(), "required live WAL updates missing") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("directory absent", func(t *testing.T) {
		_, err := validate(setup(t))
		var incomplete *IncompleteWALError
		if !asIncomplete(err, &incomplete) {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("directory empty", func(t *testing.T) {
		dir := setup(t)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		_, err := validate(dir)
		var incomplete *IncompleteWALError
		if !asIncomplete(err, &incomplete) || err.Error() != "no live WAL files" {
			t.Fatalf("err = %v", err)
		}
	})
	rejects := []struct {
		name  string
		setup func(t *testing.T, dir string)
		want  string
	}{
		{"foreign file name", func(t *testing.T, dir string) { write(t, dir, "wal.json", record("2026-12-12T10:30:00Z", full)) }, "unexpected live WAL entry: wal.json"},
		{"subdirectory", func(t *testing.T, dir string) {
			if err := os.MkdirAll(filepath.Join(dir, "20261212103000.bingen"), 0o755); err != nil {
				t.Fatal(err)
			}
		}, "unexpected live WAL entry"},
		{"file name differs from its timestamp", func(t *testing.T, dir string) {
			write(t, dir, "20261212103001.bingen", record("2026-12-12T10:30:00Z", full))
		}, "WAL filename/timestamp mismatch"},
		{"undecodable file", func(t *testing.T, dir string) {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "20261212103000.bingen"), []byte("{"), 0o644); err != nil {
				t.Fatal(err)
			}
		}, "WAL decode 20261212103000.bingen"},
		{"wrong value", func(t *testing.T, dir string) {
			wrong := clone(t, record("2026-12-12T10:30:00Z", full))
			wrong["updates"].([]any)[0].(Object)["value"] = 99.0
			write(t, dir, "20261212103000.bingen", wrong)
		}, "value: expected"},
		{"hard-linked duplicate", func(t *testing.T, dir string) {
			write(t, dir, "20261212103000.bingen", record("2026-12-12T10:30:00Z", full))
			if err := os.Link(filepath.Join(dir, "20261212103000.bingen"), filepath.Join(dir, "20261212103001.bingen")); err != nil {
				t.Fatal(err)
			}
		}, "duplicate live WAL inode"},
	}
	for _, tc := range rejects {
		t.Run(tc.name, func(t *testing.T) {
			dir := setup(t)
			tc.setup(t, dir)
			_, err := validate(dir)
			mustFail(t, err, tc.want)
		})
	}
}

func asIncomplete(err error, target **IncompleteWALError) bool { return errors.As(err, target) }
