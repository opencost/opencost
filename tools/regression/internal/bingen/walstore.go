package bingen

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// IncompleteWALError means the live WAL is not yet complete, so the caller may wait and read again.
type IncompleteWALError struct{ Reason string }

func (e *IncompleteWALError) Error() string { return e.Reason }

var walName = regexp.MustCompile(`^[0-9]{14}\.bingen$`)

var priceNames = []string{"kubecost_node_is_spot", "node_cpu_hourly_cost", "node_gpu_count", "node_gpu_hourly_cost", "node_ram_hourly_cost", "node_total_hourly_cost"}

// WALFile is one decoded live WAL file with the updates it was validated against.
type WALFile struct {
	Path     string
	Record   Object
	Expected []Object
}

// ValidateWALStore validates every live Collector WAL file of a directory against
// independent scrape inputs and requires the full update contract across the files.
func ValidateWALStore(directory, decoder string, objects, summary, fixture, pricing Object, earliest, latest string) (decoded []WALFile, err error) {
	defer guard(&err)
	info, serr := os.Lstat(directory)
	if serr != nil || info.Mode()&fs.ModeSymlink != 0 || !info.IsDir() {
		return nil, &IncompleteWALError{"WAL directory missing: " + directory}
	}
	entries, rerr := os.ReadDir(directory)
	if rerr != nil {
		fail("%v", rerr)
	}
	if len(entries) == 0 {
		return nil, &IncompleteWALError{"no live WAL files"}
	}
	base, berr := ExpectedLiveUpdates(objects, summary, fixture, pricing, false)
	if berr != nil {
		return nil, berr
	}
	required := map[string]bool{}
	for _, update := range base {
		required[updateKey(update)] = true
	}
	var seen []os.FileInfo
	found := map[string]bool{}
	for _, entry := range entries {
		path := filepath.Join(directory, entry.Name())
		stat, lerr := os.Lstat(path)
		if lerr != nil || !stat.Mode().IsRegular() || !walName.MatchString(entry.Name()) {
			fail("unexpected live WAL entry: %s", entry.Name())
		}
		for _, other := range seen {
			if os.SameFile(stat, other) {
				fail("duplicate live WAL inode: %s", entry.Name())
			}
		}
		seen = append(seen, stat)
		record, _, derr := Decode(decoder, "collector-wal", path)
		if derr != nil {
			fail("WAL decode %s: %s", entry.Name(), strings.TrimSpace(derr.Error()))
		}
		timestamp := instant(record["timestamp"])
		if timestamp.Format("20060102150405") != strings.TrimSuffix(entry.Name(), ".bingen") {
			fail("WAL filename/timestamp mismatch: %s versus %s", entry.Name(), show(record["timestamp"]))
		}
		present := map[string]bool{}
		updates, _ := record["updates"].([]any)
		for _, update := range updates {
			if o, ok := update.(Object); ok {
				if name, ok := o["name"].(string); ok {
					present[name] = true
				}
			}
		}
		var prices []string
		for _, name := range priceNames {
			if present[name] {
				prices = append(prices, name)
			}
		}
		if len(prices) > 0 && len(prices) != len(priceNames) {
			sort.Strings(prices)
			fail("incomplete node-price update group in %s: %v", entry.Name(), prices)
		}
		expected, eerr := ExpectedLiveUpdates(objects, summary, fixture, pricing, len(prices) > 0)
		if eerr != nil {
			return nil, eerr
		}
		validated, verr := ValidateUpdateSet(record, expected, earliest, latest, true)
		if verr != nil {
			return nil, verr
		}
		for key := range validated {
			found[key] = true
		}
		decoded = append(decoded, WALFile{path, record, expected})
	}
	var missing []string
	for key := range required {
		if !found[key] {
			missing = append(missing, key)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return nil, &IncompleteWALError{fmt.Sprintf("required live WAL updates missing: %v", missing)}
	}
	return decoded, nil
}
