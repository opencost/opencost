package matrix

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
)

var (
	bingenOutputNames = []string{"allocation", "asset", "kubemodel", "native-kubemodel", "network-insight", "compute-export", "collector-wal"}
	bingenSources     = []string{SourcePrometheus, SourceCollector}
	bingenStatuses    = []string{StatusPassed, StatusExpectedFailure, StatusFailed}
	bingenFields      = []string{"check", "output", "source", "status", "detail"}
)

type key struct{ id, source string }

func (k key) String() string { return k.id + "/" + k.source }

func compareKeys(a, b key) int {
	return cmp.Or(cmp.Compare(a.id, b.id), cmp.Compare(a.source, b.source))
}

// ReadReport reads a matrix-results.json file. A Bingen output entry must carry exactly the
// fields check, output, source, status and detail.
func ReadReport(path string) (*Report, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var raw struct {
		Results       []Result          `json:"results"`
		BingenOutputs []json.RawMessage `json:"bingenOutputs"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	report := &Report{Results: raw.Results}
	for _, entry := range raw.BingenOutputs {
		var output BingenOutput
		var fields map[string]json.RawMessage
		dec := json.NewDecoder(strings.NewReader(string(entry)))
		dec.DisallowUnknownFields()
		if json.Unmarshal(entry, &fields) != nil || len(fields) != len(bingenFields) || dec.Decode(&output) != nil {
			return nil, fmt.Errorf("invalid Bingen output result: %s", entry)
		}
		for _, f := range bingenFields {
			if _, ok := fields[f]; !ok {
				return nil, fmt.Errorf("invalid Bingen output result: %s", entry)
			}
		}
		report.BingenOutputs = append(report.BingenOutputs, output)
	}
	return report, nil
}

// Gate rejects missing or unsuccessful required scenario results. It writes a line per
// expected failure, uncovered case and unsupported combination to out, and returns an error
// listing everything that stops the run from being complete. With implementedOnly, cases
// that are not implemented are reported but do not fail the gate unless mandatory.
func Gate(out io.Writer, m *Matrix, report *Report, implementedOnly bool) error {
	if len(m.Cases) == 0 {
		return errors.New("required scenario matrix is empty")
	}
	required := map[key]string{}
	mandatory := map[key]bool{}
	var unsupported []key
	for _, c := range m.Cases {
		if len(c.Owners) == 0 {
			return fmt.Errorf("scenario %s has no source owner", c.ID)
		}
		for _, owner := range c.Owners {
			k := key{c.ID, owner}
			if _, dup := required[k]; dup || slices.Contains(unsupported, k) {
				return fmt.Errorf("duplicate required scenario %s", k)
			}
			required[k] = c.Status
			if c.Mandatory {
				mandatory[k] = true
			}
		}
		for _, owner := range c.Unsupported {
			k := key{c.ID, owner}
			if _, dup := required[k]; dup || slices.Contains(unsupported, k) {
				return fmt.Errorf("duplicate supported or unsupported scenario %s", k)
			}
			unsupported = append(unsupported, k)
		}
	}
	observed := map[key]string{}
	for _, r := range report.Results {
		k := key{r.ID, r.Source}
		if _, dup := observed[k]; dup {
			return fmt.Errorf("duplicate scenario result %s", k)
		}
		if slices.Contains(unsupported, k) {
			if r.Status != StatusUnsupported {
				return fmt.Errorf("unsupported scenario cannot pass %s: %s", k, r.Status)
			}
		} else if _, ok := required[k]; !ok {
			return fmt.Errorf("unknown scenario result %s", k)
		}
		observed[k] = r.Status
	}
	if !slices.Contains(mapValues(required), StatusImplemented) {
		return errors.New("scenario matrix has no implemented source scenarios")
	}

	var errs, uncovered, expected []string
	requiredKeys := mapKeys(required)
	for _, k := range requiredKeys {
		switch {
		case required[k] != StatusImplemented:
			line := k.String() + ": not implemented"
			uncovered = append(uncovered, line)
			if mandatory[k] {
				errs = append(errs, line)
			}
		case observed[k] == StatusExpectedFailure:
			expected = append(expected, k.String()+": expected failure")
		case observed[k] != StatusPassed:
			status := observed[k]
			if status == "" {
				status = StatusMissing
			}
			errs = append(errs, k.String()+": "+status)
		}
	}
	for _, line := range expected {
		fmt.Fprintln(out, line)
	}

	type outputKey struct{ check, output, source string }
	seen := map[outputKey]bool{}
	outputStates := map[outputKey]string{}
	for _, o := range report.BingenOutputs {
		if !slices.Contains(bingenOutputNames, o.Output) || !slices.Contains(bingenSources, o.Source) || !slices.Contains(bingenStatuses, o.Status) {
			return fmt.Errorf("invalid Bingen output result: %+v", o)
		}
		k := outputKey{o.Check, o.Output, o.Source}
		if seen[k] {
			return fmt.Errorf("duplicate Bingen output result: %+v", k)
		}
		seen[k] = true
		outputStates[k] = o.Status
		if o.Status == StatusExpectedFailure {
			return fmt.Errorf("unrecognized Bingen expected failure: %+v", o)
		}
		if o.Status == StatusFailed {
			errs = append(errs, fmt.Sprintf("%s/%s/%s: %s", o.Check, o.Output, o.Source, o.Detail))
		}
	}
	for _, c := range m.Cases {
		if c.Status != StatusImplemented || len(c.BingenOutputs) == 0 {
			continue
		}
		for _, source := range c.Owners {
			for _, scenario := range c.Scenarios {
				check := ScenarioCheckName(source, scenario)
				for _, output := range c.BingenOutputs {
					status := outputStates[outputKey{check, output, source}]
					scenarioStatus := observed[key{c.ID, source}]
					switch {
					case status != StatusPassed && status != StatusExpectedFailure:
						if status == "" {
							status = "missing output"
						}
						errs = append(errs, fmt.Sprintf("%s/%s/%s: %s", check, output, source, status))
					case scenarioStatus != status && !(scenarioStatus == StatusExpectedFailure && status == StatusPassed):
						errs = append(errs, fmt.Sprintf("%s/%s: output status %s disagrees with scenario result", c.ID, source, status))
					}
				}
			}
		}
	}
	for _, line := range uncovered {
		fmt.Fprintln(out, line)
	}
	slices.SortFunc(unsupported, compareKeys)
	for _, k := range unsupported {
		fmt.Fprintf(out, "%s: unsupported\n", k)
	}
	if len(errs) > 0 || (len(uncovered) > 0 && !implementedOnly) {
		lines := errs
		if !implementedOnly {
			lines = append(lines, uncovered...)
		}
		return errors.New("required scenarios incomplete:\n" + strings.Join(lines, "\n"))
	}
	fmt.Fprintf(out, "Checked %d implemented source scenarios; %d expected failures and %d not implemented\n", len(required)-len(uncovered), len(expected), len(uncovered))
	return nil
}

func mapKeys(m map[key]string) []key {
	keys := make([]key, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, compareKeys)
	return keys
}

func mapValues(m map[key]string) []string {
	values := make([]string, 0, len(m))
	for _, v := range m {
		values = append(values, v)
	}
	return values
}
