package matrix

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
)

// ExpectedFailure is a known defect a check recorded without failing.
type ExpectedFailure struct {
	Issue     string `json:"issue"`
	Assertion string `json:"assertion"`
}

// BingenResult is one Bingen output verdict recorded by a cluster check.
type BingenResult struct {
	Output string `json:"output"`
	Source string `json:"source"`
	Status string `json:"status"`
	Detail string `json:"detail"`
}

// Check is the outcome of one cluster check.
type Check struct {
	Name             string            `json:"name"`
	ExitCode         int               `json:"exitCode"`
	RawExitCode      int               `json:"rawExitCode,omitempty"`
	ExpectedError    *string           `json:"expectedError,omitempty"`
	ExpectedFailures []ExpectedFailure `json:"expectedFailures,omitempty"`
	BingenResults    []BingenResult    `json:"bingenResults,omitempty"`
	Anchor           string            `json:"anchor,omitempty"`
	ElapsedSeconds   float64           `json:"elapsedSeconds"`
	Log              string            `json:"log,omitempty"`
}

// ChecksFile is the checks.json the runner writes.
type ChecksFile struct {
	ElapsedSeconds float64 `json:"elapsedSeconds"`
	Checks         []Check `json:"checks"`
}

// Result is the derived status of one case for one source.
type Result struct {
	ID     string   `json:"id"`
	Source string   `json:"source"`
	Status string   `json:"status"`
	Checks []string `json:"checks"`
}

// BingenOutput is a Bingen result tagged with the check that produced it.
type BingenOutput struct {
	Check  string `json:"check"`
	Output string `json:"output"`
	Source string `json:"source"`
	Status string `json:"status"`
	Detail string `json:"detail"`
}

// Report is the matrix-results.json the gate reads.
type Report struct {
	Results       []Result       `json:"results"`
	BingenOutputs []BingenOutput `json:"bingenOutputs"`
}

// ReadChecks reads a checks.json file.
func ReadChecks(path string) ([]Check, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var f ChecksFile
	if err := json.Unmarshal(data, &f); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	return f.Checks, nil
}

// Derive turns check outcomes into one result per implemented case and source, plus one
// per unsupported combination. A case passes only when every named check succeeded.
func Derive(m *Matrix, checks []Check) (*Report, error) {
	byName := make(map[string]Check, len(checks))
	for _, c := range checks {
		byName[c.Name] = c
	}
	if len(byName) != len(checks) {
		return nil, errors.New("duplicate check names cannot establish matrix coverage")
	}
	report := &Report{Results: []Result{}, BingenOutputs: []BingenOutput{}}
	for _, c := range m.Cases {
		for _, source := range c.Unsupported {
			report.Results = append(report.Results, Result{ID: c.ID, Source: source, Status: StatusUnsupported, Checks: []string{}})
		}
		if c.Status != StatusImplemented {
			continue
		}
		if (len(c.Scenarios) > 0) == (len(c.Checks) > 0) {
			return nil, fmt.Errorf("implemented case %s needs exactly one of scenarios or checks", c.ID)
		}
		for _, source := range c.Owners {
			names := CheckNames(c, source)
			report.Results = append(report.Results, Result{ID: c.ID, Source: source, Status: caseStatus(c, source, names, byName), Checks: names})
		}
	}
	for _, check := range checks {
		for _, r := range check.BingenResults {
			report.BingenOutputs = append(report.BingenOutputs, BingenOutput{Check: check.Name, Output: r.Output, Source: r.Source, Status: r.Status, Detail: r.Detail})
		}
	}
	return report, nil
}

func caseStatus(c Case, source string, names []string, byName map[string]Check) string {
	for _, name := range names {
		if _, ok := byName[name]; !ok {
			return StatusMissing
		}
	}
	for _, name := range names {
		if byName[name].ExitCode != 0 {
			return StatusFailed
		}
	}
	if len(c.BingenOutputs) > 0 {
		return bingenStatus(c, source, names, byName)
	}
	for _, name := range names {
		if len(byName[name].ExpectedFailures) > 0 {
			return StatusExpectedFailure
		}
	}
	return StatusPassed
}

func bingenStatus(c Case, source string, names []string, byName map[string]Check) string {
	var actual []BingenResult
	for _, name := range names {
		for _, r := range byName[name].BingenResults {
			if r.Source == source && slices.Contains(c.BingenOutputs, r.Output) {
				actual = append(actual, r)
			}
		}
	}
	seen := map[string]bool{}
	for _, r := range actual {
		seen[r.Output] = true
	}
	if len(actual) != len(c.BingenOutputs) || len(seen) != len(c.BingenOutputs) {
		return StatusMissing
	}
	statuses := map[string]bool{}
	for _, r := range actual {
		statuses[r.Status] = true
	}
	switch {
	case statuses[StatusFailed]:
		return StatusFailed
	case statuses[StatusExpectedFailure]:
		return StatusExpectedFailure
	case len(statuses) == 1 && statuses[StatusPassed]:
		return StatusPassed
	}
	return StatusFailed
}
