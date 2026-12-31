package bingen

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// NativeFile is the manifest record of one validated native KubeModel output.
type NativeFile struct {
	Path      string `json:"path"`
	SHA256    string `json:"sha256"`
	Window    Window `json:"window"`
	Completed bool   `json:"completed"`
}

// Window is a UTC half-open interval in the exported timestamp format.
type Window struct {
	Start string `json:"start"`
	End   string `json:"end"`
}

// activeEndSlack is how stale an unfinished window's end may be: the controller
// refreshes it on each revisit of the hour.
const activeEndSlack = 10 * time.Minute

var nativeResolutions = map[string]time.Duration{"1h": time.Hour, "1d": 24 * time.Hour}

func decimal(text string, width int) bool {
	if len(text) != width {
		return false
	}
	for _, r := range text {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// ValidateNativeStore walks the native KubeModel store copied out of the agent. Every
// file must sit at a path naming its own resolution and window, decode to that window,
// and match the simulated cluster; windows still open at now are checked with their
// end pinned to the refresh time the controller wrote.
func ValidateNativeStore(now time.Time, store string, decode func(path string) (Object, error), fixture, scenario Object) (checked []NativeFile, err error) {
	defer guard(&err)
	now = now.UTC()
	resolutions := map[string]bool{}
	walkErr := filepath.WalkDir(store, func(path string, entry fs.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		if path == store {
			return nil
		}
		if entry.Type()&fs.ModeSymlink != 0 {
			return fmt.Errorf("unexpected symbolic link in native KubeModel store: %s", path)
		}
		rel, _ := filepath.Rel(store, path)
		parts := strings.Split(filepath.ToSlash(rel), "/")
		_, known := nativeResolutions[parts[0]]
		if entry.IsDir() {
			valid := len(parts) <= 4 && known
			for i, width := range []int{4, 2, 2} {
				if i+1 < len(parts) && !decimal(parts[i+1], width) {
					valid = false
				}
			}
			if !valid {
				return fmt.Errorf("unexpected native KubeModel directory: %s", path)
			}
			return nil
		}
		if !entry.Type().IsRegular() || len(parts) != 5 || !known {
			return fmt.Errorf("unexpected native KubeModel output: %s", path)
		}
		start, perr := time.Parse("20060102150405", parts[4])
		if perr != nil {
			return fmt.Errorf("invalid native KubeModel output name: %s", path)
		}
		if parts[1] != start.Format("2006") || parts[2] != start.Format("01") || parts[3] != start.Format("02") {
			return fmt.Errorf("native KubeModel output date does not match its name: %s", path)
		}
		end := start.Add(nativeResolutions[parts[0]])
		resolutions[parts[0]] = true
		model, derr := decode(path)
		if derr != nil {
			return derr
		}
		expectedWindow := Window{start.Format(isoSecond), end.Format(isoSecond)}
		if !jsonEqual(model["window"], Object{"start": expectedWindow.Start, "end": expectedWindow.End}) {
			return fmt.Errorf("native KubeModel path/window mismatch: %s", path)
		}
		checkedModel := model
		if end.After(now) {
			checkedModel = deepCopy(model)
			if cerr := pinActiveWindow(checkedModel, expectedWindow, start, now, path); cerr != nil {
				return cerr
			}
		}
		if verr := ValidateKubeModel(checkedModel, fixture, scenario); verr != nil {
			return verr
		}
		content, rerr := os.ReadFile(path)
		if rerr != nil {
			return rerr
		}
		digest := sha256.Sum256(content)
		checked = append(checked, NativeFile{filepath.ToSlash(rel), hex.EncodeToString(digest[:]), expectedWindow, !end.After(now)})
		return nil
	})
	if walkErr != nil {
		return nil, walkErr
	}
	if len(resolutions) != len(nativeResolutions) {
		return nil, fmt.Errorf("native KubeModel store is missing a production resolution: %v", sortedKeys(resolutions))
	}
	return checked, nil
}

func pinActiveWindow(model Object, window Window, start, now time.Time, path string) error {
	objects := []struct {
		kind string
		obj  any
	}{{"cluster", model["cluster"]}}
	for _, kind := range []string{"namespaces", "nodes", "pods", "containers"} {
		for _, obj := range orEmpty(model[kind]) {
			objects = append(objects, struct {
				kind string
				obj  any
			}{kind, obj})
		}
	}
	earliest := now.Add(-activeEndSlack)
	if start.After(earliest) {
		earliest = start
	}
	for _, item := range objects {
		obj, ok := item.obj.(Object)
		if !ok || obj["start"] != window.Start {
			return fmt.Errorf("native KubeModel %s has an invalid active-window start: %s", item.kind, path)
		}
		text, _ := obj["end"].(string)
		actual, perr := time.Parse(time.RFC3339Nano, text)
		if perr != nil {
			return fmt.Errorf("native KubeModel %s has no valid active-window end: %s", item.kind, path)
		}
		if actual.After(now) || actual.Before(earliest) {
			return fmt.Errorf("native KubeModel %s active-window end is stale or in the future: %s", item.kind, path)
		}
		obj["end"] = window.End
	}
	return nil
}
