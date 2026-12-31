package bingen

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestMain lets the test binary stand in for bingen-inspect: the decoder contract is
// "--type K --input F [--mutate-output O]", and the stand-in reads JSON instead of Bingen.
func TestMain(m *testing.M) {
	if os.Getenv("FAKE_BINGEN_INSPECT") == "1" {
		os.Exit(fakeInspect(os.Args[1:]))
	}
	os.Exit(m.Run())
}

func fakeInspect(args []string) int {
	var kind, input, mutate string
	for i := 0; i+1 < len(args); i += 2 {
		switch args[i] {
		case "--type":
			kind = args[i+1]
		case "--input":
			input = args[i+1]
		case "--mutate-output":
			mutate = args[i+1]
		}
	}
	data, err := os.ReadFile(input)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	var value Object
	if err := json.Unmarshal(data, &value); err != nil {
		if os.Getenv("FAKE_LENIENT") == "1" {
			fmt.Print("{}")
			return 0
		}
		fmt.Fprintln(os.Stderr, "decode "+kind+": unexpected end of input")
		return 1
	}
	if mutate == "" {
		os.Stdout.Write(data)
		return 0
	}
	switch kind {
	case "allocation":
		raw := value["raw"].(Object)
		raw[keys(raw)[0]].(Object)["cpuCost"] = raw[keys(raw)[0]].(Object)["cpuCost"].(float64) + 1
	case "asset":
		node := value["raw"].(Object)[keys(value["raw"].(Object))[0]].(Object)
		node["CPUCost"] = node["CPUCost"].(float64) + 1
	case "network-insight":
		for _, insight := range value["networkInsights"].(Object) {
			insight.(Object)["namespace"] = insight.(Object)["namespace"].(string) + "-incorrect"
		}
	case "kubemodel":
		value["cluster"].(Object)["uid"] = value["cluster"].(Object)["uid"].(string) + "-incorrect"
	case "collector-wal":
		first := value["updates"].([]any)[0].(Object)
		first["value"] = first["value"].(float64) + 1
	}
	encoded, _ := json.Marshal(value)
	os.WriteFile(mutate, encoded, 0o600)
	return 0
}

func fakeDecoder(t *testing.T) string {
	t.Helper()
	t.Setenv("FAKE_BINGEN_INSPECT", "1")
	path, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return path
}

func writeJSON(t *testing.T, path string, v any) {
	t.Helper()
	encoded, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, encoded, 0o644); err != nil {
		t.Fatal(err)
	}
}

var computePaths = map[string]string{
	"allocation":      "federated/pilot/etl/bingen/allocations/1d/1797033600-1797120000",
	"asset":           "federated/pilot/etl/bingen/assets/1d/1797033600-1797120000",
	"network-insight": "federated/pilot/etl/bingen/networkinsights/1d/1797033600-1797120000",
	"kubemodel":       "Opencost/cluster-uid-1/kubemodel/1d/2026/12/12/20261212000000",
}

func writeStore(t *testing.T, o outputs) string {
	t.Helper()
	store := filepath.Join(t.TempDir(), "bingen-output")
	for kind, path := range computePaths {
		writeJSON(t, filepath.Join(store, path), o.decoded[kind])
	}
	return store
}

// Source: bingen_readback.py read_compute_store.
func TestReadComputeStore(t *testing.T) {
	o := newOutputs(t, "network-cost.json")
	decoder := fakeDecoder(t)
	read := func(t *testing.T, store, anchor, uid string) (map[string]Object, error) {
		return ReadComputeStore(store, decoder, anchor, uid, filepath.Join(t.TempDir(), "decoded"))
	}
	t.Run("complete store", func(t *testing.T) {
		decoded, err := read(t, writeStore(t, o), "2026-12-13T00:00:00Z", "cluster-uid-1")
		if err != nil {
			t.Fatal(err)
		}
		if len(decoded) != 4 || decoded["kubemodel"]["cluster"] == nil {
			t.Fatalf("decoded kinds = %v", keys(stringsToObject(decoded)))
		}
	})
	t.Run("decoded copies are written", func(t *testing.T) {
		out := filepath.Join(t.TempDir(), "decoded")
		if _, err := ReadComputeStore(writeStore(t, o), decoder, "2026-12-13T00:00:00Z", "cluster-uid-1", out); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(filepath.Join(out, "asset.json")); err != nil {
			t.Fatal(err)
		}
		if _, err := ReadComputeStore(writeStore(t, o), decoder, "2026-12-13T00:00:00Z", "cluster-uid-1", out); err == nil {
			t.Fatal("an existing output directory was reused")
		}
	})
	cases := []struct {
		name   string
		anchor string
		uid    string
		change func(t *testing.T, store string)
		want   string
	}{
		{"anchor not midnight", "2026-12-13T01:00:00Z", "cluster-uid-1", nil, "expected UTC midnight anchor"},
		{"anchor not UTC", "2026-12-13T01:00:00+01:00", "cluster-uid-1", nil, "expected UTC midnight anchor"},
		{"empty cluster uid", "2026-12-13T00:00:00Z", "", nil, "invalid cluster UID"},
		{"slash in cluster uid", "2026-12-13T00:00:00Z", "a/b", nil, "invalid cluster UID"},
		{"dotdot cluster uid", "2026-12-13T00:00:00Z", "..", nil, "invalid cluster UID"},
		{"unexpected file", "", "", func(t *testing.T, s string) { writeJSON(t, filepath.Join(s, "federated/stray"), Object{}) }, "unexpected export file: federated/stray"},
		{"unexpected directory", "", "", func(t *testing.T, s string) {
			if err := os.MkdirAll(filepath.Join(s, "federated/pilot/other"), 0o755); err != nil {
				t.Fatal(err)
			}
		}, "unexpected export directory"},
		{"missing export", "", "", func(t *testing.T, s string) {
			if err := os.Remove(filepath.Join(s, computePaths["asset"])); err != nil {
				t.Fatal(err)
			}
		}, "missing exports: federated/pilot/etl/bingen/assets/1d/1797033600-1797120000"},
		{"symbolic link", "", "", func(t *testing.T, s string) {
			p := filepath.Join(s, computePaths["asset"])
			target := filepath.Join(filepath.Dir(s), "elsewhere")
			if err := os.Rename(p, target); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, p); err != nil {
				t.Fatal(err)
			}
		}, "unexpected export file"},
		{"hard-linked duplicate", "", "", func(t *testing.T, s string) {
			p := filepath.Join(s, computePaths["asset"])
			if err := os.Remove(filepath.Join(s, computePaths["network-insight"])); err != nil {
				t.Fatal(err)
			}
			if err := os.Link(p, filepath.Join(s, computePaths["network-insight"])); err != nil {
				t.Fatal(err)
			}
		}, "duplicate export"},
		{"wrong window", "", "", func(t *testing.T, s string) {
			writeJSON(t, filepath.Join(s, computePaths["asset"]), Object{"window": Object{"start": "2026-12-11T00:00:00Z", "end": "2026-12-12T00:00:00Z"}})
		}, "asset window: expected"},
		{"undecodable", "", "", func(t *testing.T, s string) {
			if err := os.WriteFile(filepath.Join(s, computePaths["asset"]), []byte("{"), 0o644); err != nil {
				t.Fatal(err)
			}
		}, "asset decode failed for"},
		{"decoder message is kept", "", "", func(t *testing.T, s string) {
			if err := os.WriteFile(filepath.Join(s, computePaths["asset"]), []byte("{"), 0o644); err != nil {
				t.Fatal(err)
			}
		}, "decode asset: unexpected end of input"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := writeStore(t, o)
			if tc.change != nil {
				tc.change(t, store)
			}
			anchor, uid := tc.anchor, tc.uid
			if anchor == "" {
				anchor, uid = "2026-12-13T00:00:00Z", "cluster-uid-1"
			}
			_, err := read(t, store, anchor, uid)
			mustFail(t, err, tc.want)
		})
	}
	t.Run("store is not a directory", func(t *testing.T) {
		_, err := read(t, filepath.Join(t.TempDir(), "absent"), "2026-12-13T00:00:00Z", "cluster-uid-1")
		mustFail(t, err, "expected isolated export directory")
	})
}

// Source: bingen_controls.py check_controls.
func TestCheckControls(t *testing.T) {
	o := newOutputs(t, "baseline.json")
	decoder := fakeDecoder(t)
	source := filepath.Join(t.TempDir(), "allocation")
	writeJSON(t, source, o.decoded["allocation"])
	base := func(values map[string]Object) error {
		return ValidateIndependentAllocationAndAsset(values, o.fixture, o.scenario)
	}
	run := func(t *testing.T, validate Validator, rejection string) (string, error) {
		out := filepath.Join(t.TempDir(), "controls", "allocation")
		return out, CheckControls(decoder, "allocation", source, o.decoded, validate, rejection, out)
	}
	t.Run("rejects truncation and the wrong value", func(t *testing.T) {
		out, err := run(t, base, "allocation cpuCost")
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"truncation.txt", "mutated.json", "mutation-rejection.txt"} {
			if _, err := os.Stat(filepath.Join(out, name)); err != nil {
				t.Error(err)
			}
		}
	})
	t.Run("original fails first", func(t *testing.T) {
		_, err := run(t, func(map[string]Object) error { return fmt.Errorf("original is wrong") }, "x")
		mustFail(t, err, "original is wrong")
	})
	t.Run("wrong value passes validation after truncation was rejected", func(t *testing.T) {
		accepting := func(values map[string]Object) error {
			if values["allocation"]["raw"].(Object)[keys(values["allocation"]["raw"].(Object))[0]].(Object)["cpuCost"].(float64) > 1 {
				return nil
			}
			return base(values)
		}
		_, err := run(t, accepting, "allocation cpuCost")
		mustFail(t, err, "validly encoded wrong value passed validation")
	})
	t.Run("rejected for an unrelated reason", func(t *testing.T) {
		_, err := run(t, base, "something else entirely")
		mustFail(t, err, "mutation failed for an unrelated reason")
	})
	t.Run("decoded truncation is judged semantically", func(t *testing.T) {
		t.Setenv("FAKE_LENIENT", "1")
		out, err := run(t, base, "allocation cpuCost")
		if err != nil {
			t.Fatal(err)
		}
		text, _ := os.ReadFile(filepath.Join(out, "truncation.txt"))
		if !strings.Contains(string(text), "decoded truncated data rejected by semantic validation") {
			t.Fatalf("truncation.txt = %q", text)
		}
		_, err = run(t, func(map[string]Object) error { return nil }, "x")
		mustFail(t, err, "truncated export passed semantic validation")
	})
	t.Run("export too short to truncate", func(t *testing.T) {
		short := filepath.Join(t.TempDir(), "short")
		if err := os.WriteFile(short, []byte("{"), 0o644); err != nil {
			t.Fatal(err)
		}
		err := CheckControls(decoder, "allocation", short, o.decoded, func(map[string]Object) error { return nil }, "x", filepath.Join(t.TempDir(), "o"))
		mustFail(t, err, "too short for the truncation control")
	})
	t.Run("output directory must be new", func(t *testing.T) {
		err := CheckControls(decoder, "allocation", source, o.decoded, base, "x", t.TempDir())
		if err == nil {
			t.Fatal("an existing output directory was reused")
		}
	})
	t.Run("mutation cannot be encoded", func(t *testing.T) {
		t.Setenv("FAKE_BINGEN_INSPECT", "")
		err := CheckControls("/nonexistent-decoder", "allocation", source, o.decoded, base, "x", filepath.Join(t.TempDir(), "o"))
		mustFail(t, err, "failed to encode mutation")
	})
}
