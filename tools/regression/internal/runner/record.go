package runner

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/opencost/opencost/tools/regression/internal/matrix"
)

// The baseline fixture's container requests half a core, and its day of CPU costs 0.37933 in
// the five-place rounded allocation API.
const (
	baselineCPURequest = 0.5
	baselineCPUCost    = 0.37933
)

// controlHeld reports whether a negative control's agent still served the baseline CPU
// request and cost with zero usage, so its expected failure came from the removed usage and
// not from a broken run.
func controlHeld(resultDir string) bool {
	var allocation struct {
		Data []map[string]struct {
			Usage   *float64 `json:"cpuCoreUsageAverage"`
			Request *float64 `json:"cpuCoreRequestAverage"`
			Cost    *float64 `json:"cpuCost"`
		} `json:"data"`
	}
	var scenario struct {
		PodUID *string `json:"podUid"`
	}
	if readJSON(filepath.Join(resultDir, "allocation.json"), &allocation) != nil ||
		readJSON(filepath.Join(resultDir, "scenario.json"), &scenario) != nil ||
		len(allocation.Data) == 0 || scenario.PodUID == nil {
		return false
	}
	w, ok := allocation.Data[0]["default/pod-000000 "+*scenario.PodUID+"/container-0"]
	return ok && w.Usage != nil && w.Request != nil && w.Cost != nil &&
		*w.Usage == 0 && *w.Request == baselineCPURequest && math.Abs(*w.Cost-baselineCPUCost) < 1e-8
}

// readExpectedFailures reads the known defects a check recorded, one JSON object per line
// with exactly an issue and an assertion. A missing file records none.
func readExpectedFailures(path string) ([]matrix.ExpectedFailure, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	text := strings.TrimSuffix(string(data), "\n")
	if text == "" {
		return nil, nil
	}
	var failures []matrix.ExpectedFailure
	for _, line := range strings.Split(text, "\n") {
		var failure matrix.ExpectedFailure
		if err := decodeExact([]byte(strings.TrimSuffix(line, "\r")), &failure, "issue", "assertion"); err != nil {
			return nil, fmt.Errorf("invalid expected-failure record: %w", err)
		}
		failures = append(failures, failure)
	}
	return failures, nil
}

var bingenStatuses = []string{matrix.StatusPassed, matrix.StatusExpectedFailure, matrix.StatusFailed}

// readBingenResults reads the Bingen output verdicts a check recorded. Each has exactly an
// output, source, status and detail, and a status of passed, expected-failure or failed. A
// missing file records none.
func readBingenResults(path string) ([]matrix.BingenResult, error) {
	var file struct {
		Results *[]json.RawMessage `json:"results"`
	}
	if err := readJSON(path, &file); errors.Is(err, os.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	if file.Results == nil {
		return nil, errors.New("invalid Bingen output results: no results list")
	}
	var results []matrix.BingenResult
	for _, raw := range *file.Results {
		var result matrix.BingenResult
		if err := decodeExact(raw, &result, "output", "source", "status", "detail"); err != nil {
			return nil, fmt.Errorf("invalid Bingen output results: %w", err)
		}
		if !slices.Contains(bingenStatuses, result.Status) {
			return nil, fmt.Errorf("invalid Bingen output results: status %q", result.Status)
		}
		results = append(results, result)
	}
	return results, nil
}

// decodeExact decodes a JSON object that has exactly the named keys into value.
func decodeExact(data []byte, value any, keys ...string) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	if fields == nil || len(fields) != len(keys) {
		return fmt.Errorf("want exactly the keys %v", keys)
	}
	for _, key := range keys {
		if _, ok := fields[key]; !ok {
			return fmt.Errorf("want exactly the keys %v", keys)
		}
	}
	return json.Unmarshal(data, value)
}

func readJSON(path string, value any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, value)
}
