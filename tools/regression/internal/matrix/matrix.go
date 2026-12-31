// Package matrix reads the required-scenario inventory, derives per-scenario results from
// cluster check outcomes and gates a run on those results.
package matrix

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

const (
	StatusImplemented     = "implemented"
	StatusPassed          = "passed"
	StatusFailed          = "failed"
	StatusMissing         = "missing"
	StatusUnsupported     = "unsupported"
	StatusExpectedFailure = "expected-failure"

	SourcePrometheus = "prometheus"
	SourceCollector  = "collector"
)

// Matrix is the contents of matrix.json.
type Matrix struct {
	Version     int    `json:"version"`
	Description string `json:"description"`
	Cases       []Case `json:"cases"`
}

// Case is one required scenario. An implemented case lists either Scenarios, whose check
// names derive from the scenario, or Checks, explicit names for checks the scenario naming
// cannot express, such as a negative control and its restored run.
type Case struct {
	ID            string   `json:"id"`
	Group         string   `json:"group"`
	Owners        []string `json:"owners"`
	Status        string   `json:"status"`
	Mandatory     bool     `json:"mandatory,omitempty"`
	Scenarios     []string `json:"scenarios,omitempty"`
	Checks        []string `json:"checks,omitempty"`
	Unsupported   []string `json:"unsupported,omitempty"`
	BingenOutputs []string `json:"bingenOutputs,omitempty"`
	Notes         string   `json:"notes,omitempty"`
}

// Load reads and parses a matrix file.
func Load(path string) (*Matrix, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m Matrix
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	return &m, nil
}

// CheckNames returns the cluster checks that must all succeed for one case and source.
// "{source}" in an explicit check name expands to the data source.
func CheckNames(c Case, source string) []string {
	if len(c.Checks) > 0 {
		names := make([]string, len(c.Checks))
		for i, name := range c.Checks {
			names[i] = strings.ReplaceAll(name, "{source}", source)
		}
		return names
	}
	names := make([]string, len(c.Scenarios))
	for i, scenario := range c.Scenarios {
		names[i] = ScenarioCheckName(source, scenario)
	}
	return names
}

// ScenarioCheckName is the cluster check name for a scenario run against one source.
func ScenarioCheckName(source, scenario string) string {
	if scenario == "baseline" {
		return "cluster-" + source
	}
	return "cluster-" + source + "-" + scenario
}

// Gaps lists "id/source" for each source of an unimplemented case, split by whether the
// case is mandatory, plus each unsupported source and output combination.
func (m *Matrix) Gaps() (uncovered, mandatoryUncovered, unsupported []string) {
	for _, c := range m.Cases {
		if c.Status != StatusImplemented {
			for _, source := range c.Owners {
				if c.Mandatory {
					mandatoryUncovered = append(mandatoryUncovered, c.ID+"/"+source)
				} else {
					uncovered = append(uncovered, c.ID+"/"+source)
				}
			}
		}
		for _, source := range c.Unsupported {
			unsupported = append(unsupported, c.ID+"/"+source)
		}
	}
	return uncovered, mandatoryUncovered, unsupported
}
