package bingen

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Source: test_native_store.py NativeStoreTest, one test per Python test method.
func TestNativeStoreRejectsUnrecognizedContent(t *testing.T) {
	noDecode := func(string) (Object, error) { return nil, errors.New("decoder must not run") }
	cases := []struct {
		name  string
		build func(t *testing.T, root string)
		want  string
	}{
		{"test_unrecognized_native_file_is_rejected", func(t *testing.T, root string) {
			if err := os.WriteFile(filepath.Join(root, "unrecognized.bingen"), []byte("not a known output"), 0o644); err != nil {
				t.Fatal(err)
			}
		}, "unexpected native KubeModel output"},
		{"test_unrecognized_native_directory_is_rejected", func(t *testing.T, root string) {
			if err := os.Mkdir(filepath.Join(root, "unrecognized"), 0o755); err != nil {
				t.Fatal(err)
			}
		}, "unexpected native KubeModel directory"},
		{"test_missing_native_resolutions_are_rejected", func(t *testing.T, root string) {}, "missing a production resolution"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			tc.build(t, root)
			_, err := ValidateNativeStore(time.Now(), root, noDecode, Object{}, Object{})
			mustFail(t, err, tc.want)
		})
	}
}

var (
	completedNow = time.Date(2026, 12, 13, 12, 30, 0, 0, time.UTC)
	hourStart    = time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
)

func kubemodelFor(t *testing.T, o outputs, start, end time.Time) Object {
	model := clone(t, o.decoded["kubemodel"])
	s, e := start.Format(isoSecond), end.Format(isoSecond)
	model["window"] = Object{"start": s, "end": e}
	pin := func(v any) {
		obj := v.(Object)
		obj["start"], obj["end"] = s, e
	}
	pin(model["cluster"])
	for _, kind := range []string{"namespaces", "nodes", "pods", "containers"} {
		for _, obj := range model[kind].(Object) {
			pin(obj)
		}
	}
	return model
}

func nativePath(resolution string, start time.Time) string {
	return resolution + "/" + start.Format("2006/01/02/20060102150405")
}

func nativeStore(t *testing.T, o outputs, models map[string]Object) string {
	root := t.TempDir()
	for path, model := range models {
		writeJSON(t, filepath.Join(root, filepath.FromSlash(path)), model)
	}
	return root
}

func decodeJSON(t *testing.T) func(string) (Object, error) {
	return func(path string) (Object, error) {
		model, _, err := Decode(fakeDecoder(t), "kubemodel", path)
		return model, err
	}
}

// Source: bingen_native.py validate_native_store.
func TestNativeStore(t *testing.T) {
	o := newOutputs(t, "baseline.json")
	day := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	completed := func() map[string]Object {
		return map[string]Object{
			nativePath("1h", hourStart.Add(-time.Hour)): kubemodelFor(t, o, hourStart.Add(-time.Hour), hourStart),
			nativePath("1d", day):                       kubemodelFor(t, o, day, day.Add(24*time.Hour)),
		}
	}
	t.Run("completed windows are manifested with their digest", func(t *testing.T) {
		models := completed()
		store := nativeStore(t, o, models)
		checked, err := ValidateNativeStore(completedNow, store, decodeJSON(t), o.fixture, o.scenario)
		if err != nil || len(checked) != 2 {
			t.Fatalf("checked = %v, err = %v", checked, err)
		}
		content, _ := os.ReadFile(filepath.Join(store, "1h", "2026", "12", "13", "20261213110000"))
		digest := sha256.Sum256(content)
		first := checked[0]
		if first.Path != "1d/2026/12/12/20261212000000" && first.Path != "1h/2026/12/13/20261213110000" {
			t.Fatalf("path = %s", first.Path)
		}
		for _, c := range checked {
			if !c.Completed {
				t.Errorf("%s not completed", c.Path)
			}
			if c.Path == "1h/2026/12/13/20261213110000" && c.SHA256 != hex.EncodeToString(digest[:]) {
				t.Errorf("sha256 = %s", c.SHA256)
			}
		}
	})
	t.Run("an open hour is checked with its end pinned to the refresh time", func(t *testing.T) {
		models := completed()
		open := kubemodelFor(t, o, hourStart, hourStart.Add(time.Hour))
		refreshed := completedNow.Add(-3 * time.Minute).Format(isoSecond)
		pin := func(v any) { v.(Object)["end"] = refreshed }
		pin(open["cluster"])
		for _, kind := range []string{"namespaces", "nodes", "pods", "containers"} {
			for _, obj := range open[kind].(Object) {
				pin(obj)
			}
		}
		models[nativePath("1h", hourStart)] = open
		checked, err := ValidateNativeStore(completedNow, nativeStore(t, o, models), decodeJSON(t), o.fixture, o.scenario)
		if err != nil {
			t.Fatal(err)
		}
		open1h := 0
		for _, c := range checked {
			if !c.Completed {
				open1h++
			}
		}
		if open1h != 1 {
			t.Fatalf("open windows = %d", open1h)
		}
	})
	openCases := []struct {
		name   string
		change func(m Object)
		want   string
	}{
		{"end in the future", func(m Object) { m["cluster"].(Object)["end"] = completedNow.Add(time.Minute).Format(isoSecond) }, "cluster active-window end is stale or in the future"},
		{"end stale", func(m Object) {
			m["pods"].(Object)["pod-uid-1"].(Object)["end"] = completedNow.Add(-11 * time.Minute).Format(isoSecond)
		}, "pods active-window end is stale or in the future"},
		{"end before the window opened", func(m Object) {
			m["nodes"].(Object)["node-uid-1"].(Object)["end"] = hourStart.Add(-time.Second).Format(isoSecond)
		}, "nodes active-window end is stale"},
		{"end absent", func(m Object) { delete(m["containers"].(Object)["pod-uid-1/container-0"].(Object), "end") }, "containers has no valid active-window end"},
		{"end unparsable", func(m Object) { m["namespaces"].(Object)["ns-uid-1"].(Object)["end"] = "later" }, "namespaces has no valid active-window end"},
		{"start wrong", func(m Object) { m["cluster"].(Object)["start"] = "2026-12-13T11:00:00Z" }, "cluster has an invalid active-window start"},
		{"cluster missing", func(m Object) { delete(m, "cluster") }, "cluster has an invalid active-window start"},
	}
	for _, tc := range openCases {
		t.Run("open hour: "+tc.name, func(t *testing.T) {
			open := kubemodelFor(t, o, hourStart, hourStart.Add(time.Hour))
			refreshed := completedNow.Add(-3 * time.Minute).Format(isoSecond)
			open["cluster"].(Object)["end"] = refreshed
			for _, kind := range []string{"namespaces", "nodes", "pods", "containers"} {
				for _, obj := range open[kind].(Object) {
					obj.(Object)["end"] = refreshed
				}
			}
			tc.change(open)
			models := completed()
			models[nativePath("1h", hourStart)] = open
			_, err := ValidateNativeStore(completedNow, nativeStore(t, o, models), decodeJSON(t), o.fixture, o.scenario)
			mustFail(t, err, tc.want)
		})
	}
	cases := []struct {
		name   string
		change func(t *testing.T, root string, models map[string]Object)
		want   string
	}{
		{"model window differs from its path", func(t *testing.T, root string, m map[string]Object) {
			m[nativePath("1h", hourStart.Add(-time.Hour))] = kubemodelFor(t, o, hourStart.Add(-2*time.Hour), hourStart.Add(-time.Hour))
		}, "path/window mismatch"},
		{"resolution does not match the window length", func(t *testing.T, root string, m map[string]Object) {
			m[nativePath("1d", day)] = kubemodelFor(t, o, day, day.Add(time.Hour))
		}, "path/window mismatch"},
		{"directory date differs from the name", func(t *testing.T, root string, m map[string]Object) {
			m["1h/2026/12/14/20261213100000"] = kubemodelFor(t, o, hourStart.Add(-2*time.Hour), hourStart.Add(-time.Hour))
		}, "output date does not match its name"},
		{"name is not a timestamp", func(t *testing.T, root string, m map[string]Object) { m["1h/2026/12/13/abcdefghijklmn"] = Object{} }, "invalid native KubeModel output name"},
		{"unknown resolution", func(t *testing.T, root string, m map[string]Object) { m["5m/2026/12/13/20261213100000"] = Object{} }, "unexpected native KubeModel"},
		{"file above the window level", func(t *testing.T, root string, m map[string]Object) { m["1h/2026/20261213100000"] = Object{} }, "unexpected native KubeModel output"},
		{"too deep", func(t *testing.T, root string, m map[string]Object) {
			m["1h/2026/12/13/20261213100000/extra"] = Object{}
		}, "unexpected native KubeModel"},
		{"non-numeric directory", func(t *testing.T, root string, m map[string]Object) { m["1h/20x6/12/13/20261213100000"] = Object{} }, "unexpected native KubeModel directory"},
		{"wrong fixture value", func(t *testing.T, root string, m map[string]Object) {
			bad := kubemodelFor(t, o, day, day.Add(24*time.Hour))
			bad["cluster"].(Object)["uid"] = "x"
			m[nativePath("1d", day)] = bad
		}, "KubeModel cluster uid"},
		{"only one resolution", func(t *testing.T, root string, m map[string]Object) { delete(m, nativePath("1d", day)) }, "missing a production resolution"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			models := completed()
			root := t.TempDir()
			tc.change(t, root, models)
			for path, model := range models {
				writeJSON(t, filepath.Join(root, filepath.FromSlash(path)), model)
			}
			_, err := ValidateNativeStore(completedNow, root, decodeJSON(t), o.fixture, o.scenario)
			mustFail(t, err, tc.want)
		})
	}
	t.Run("decoder failure is reported", func(t *testing.T) {
		store := nativeStore(t, o, completed())
		_, err := ValidateNativeStore(completedNow, store, func(string) (Object, error) { return nil, errors.New("decode kubemodel: truncated") }, o.fixture, o.scenario)
		mustFail(t, err, "truncated")
	})
	t.Run("symbolic link", func(t *testing.T) {
		root := nativeStore(t, o, completed())
		if err := os.Symlink(root, filepath.Join(root, "1h", "loop")); err != nil {
			t.Fatal(err)
		}
		_, err := ValidateNativeStore(completedNow, root, decodeJSON(t), o.fixture, o.scenario)
		mustFail(t, err, "unexpected symbolic link in native KubeModel store")
	})
}

// Source: bingen_native.py target_hour_start's caller wait_for_target_hour.
func TestWaitForTargetHour(t *testing.T) {
	now := time.Date(2026, 12, 12, 23, 20, 0, 0, time.UTC)
	var slept []time.Duration
	clock := func() time.Time { return now }
	sleep := func(d time.Duration) { slept = append(slept, d); now = now.Add(d) }
	_, start := WaitForTargetHour(clock, sleep)
	if want := time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC); !start.Equal(want) {
		t.Fatalf("start = %v, want %v", start, want)
	}
	if len(slept) != 1 || slept[0] != 40*time.Minute+30*time.Second {
		t.Fatalf("slept = %v, want one sleep to 00:00:30 the next UTC day", slept)
	}
	now = time.Date(2026, 12, 12, 10, 5, 0, 0, time.UTC)
	slept = nil
	if _, start := WaitForTargetHour(clock, sleep); !start.Equal(time.Date(2026, 12, 12, 11, 0, 0, 0, time.UTC)) || len(slept) != 0 {
		t.Fatalf("start = %v, slept = %v", start, slept)
	}
}
