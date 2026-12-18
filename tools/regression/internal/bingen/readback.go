package bingen

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const isoSecond = "2006-01-02T15:04:05Z"

// ReadComputeStore decodes the four completed-day compute exports of one isolated
// store. Decoding alone is not validation, so only the layout and windows are checked.
func ReadComputeStore(store, decoder, anchor, clusterUID, output string) (decoded map[string]Object, err error) {
	defer guard(&err)
	end, perr := time.Parse(time.RFC3339, anchor)
	if perr != nil || !strings.HasSuffix(anchor, "Z") && !strings.HasSuffix(anchor, "+00:00") || !end.Equal(end.Truncate(24*time.Hour)) {
		fail("expected UTC midnight anchor, got %q", anchor)
	}
	end = end.UTC()
	if clusterUID == "" || strings.Contains(clusterUID, "/") || clusterUID == "." || clusterUID == ".." {
		fail("invalid cluster UID %q", clusterUID)
	}
	start := end.Add(-24 * time.Hour)
	epochRange := fmt.Sprintf("%d-%d", start.Unix(), end.Unix())
	expected := map[string]string{
		"federated/pilot/etl/bingen/allocations/1d/" + epochRange:                               "allocation",
		"federated/pilot/etl/bingen/assets/1d/" + epochRange:                                    "asset",
		"federated/pilot/etl/bingen/networkinsights/1d/" + epochRange:                           "network-insight",
		"Opencost/" + clusterUID + "/kubemodel/1d/" + start.Format("2006/01/02/20060102150405"): "kubemodel",
	}
	info, serr := os.Lstat(store)
	if serr != nil || info.Mode()&fs.ModeSymlink != 0 || !info.IsDir() {
		fail("expected isolated export directory, got %s", store)
	}
	expectedDirs := map[string]bool{}
	for path := range expected {
		for parent := filepath.Dir(path); parent != "."; parent = filepath.Dir(parent) {
			expectedDirs[parent] = true
		}
	}
	found := map[string]bool{}
	var seen []os.FileInfo
	walkErr := filepath.WalkDir(store, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path == store {
			return nil
		}
		rel, _ := filepath.Rel(store, path)
		rel = filepath.ToSlash(rel)
		symlink := entry.Type()&fs.ModeSymlink != 0
		if entry.IsDir() {
			if symlink || !expectedDirs[rel] {
				return fmt.Errorf("unexpected export directory: %s", rel)
			}
			return nil
		}
		if symlink || !entry.Type().IsRegular() || expected[rel] == "" {
			return fmt.Errorf("unexpected export file: %s", rel)
		}
		stat, err := entry.Info()
		if err != nil {
			return err
		}
		duplicate := found[rel]
		for _, other := range seen {
			duplicate = duplicate || os.SameFile(stat, other)
		}
		if duplicate {
			return fmt.Errorf("duplicate export: %s", rel)
		}
		found[rel] = true
		seen = append(seen, stat)
		return nil
	})
	if walkErr != nil {
		fail("%v", walkErr)
	}
	var missing []string
	for path := range expected {
		if !found[path] {
			missing = append(missing, path)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		fail("missing exports: %s", strings.Join(missing, ", "))
	}
	if err := os.MkdirAll(filepath.Dir(output), 0o755); err != nil {
		fail("%v", err)
	}
	if err := os.Mkdir(output, 0o755); err != nil {
		fail("%v", err)
	}
	window := Object{"start": start.Format(isoSecond), "end": end.Format(isoSecond)}
	decoded = map[string]Object{}
	paths := keys(stringKeys(expected))
	for _, path := range paths {
		kind := expected[path]
		data, _, derr := Decode(decoder, kind, filepath.Join(store, filepath.FromSlash(path)))
		if derr != nil {
			var invalid invalidJSON
			if errors.As(derr, &invalid) {
				fail("%v", derr)
			}
			fail("%s decode failed for %s: %s", kind, path, strings.TrimSpace(derr.Error()))
		}
		if err := os.WriteFile(filepath.Join(output, kind+".json"), indented(data), 0o644); err != nil {
			fail("%v", err)
		}
		if !jsonEqual(data["window"], window) {
			fail("%s window: expected %s, got %s", kind, show(window), show(data["window"]))
		}
		decoded[kind] = data
	}
	return decoded, nil
}

func stringKeys(m map[string]string) Object {
	out := Object{}
	for k := range m {
		out[k] = nil
	}
	return out
}

func jsonEqual(a, b any) bool {
	return show(normalize(a)) == show(normalize(b))
}
