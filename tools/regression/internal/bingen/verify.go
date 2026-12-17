package bingen

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

type result struct {
	Output string `json:"output"`
	Source string `json:"source"`
	Status string `json:"status"`
	Detail string `json:"detail"`
}

// Verify validates the persisted exports of one scenario result directory and writes
// bingen-results.json, including a failed record when validation stops.
func Verify(output, decoder string) (err error) {
	var results []result
	source := ""
	defer func() {
		if err != nil {
			results = append(results, result{"compute-export", source, "failed", err.Error()})
		}
		out, _ := json.MarshalIndent(map[string]any{"results": append([]result{}, results...)}, "", "  ")
		if werr := os.WriteFile(filepath.Join(output, "bingen-results.json"), append(out, '\n'), 0o644); werr != nil && err == nil {
			err = werr
		}
	}()
	load := func(name string) (Object, error) {
		data, err := os.ReadFile(filepath.Join(output, name))
		if err != nil {
			return nil, err
		}
		var v Object
		if err := json.Unmarshal(data, &v); err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		return v, nil
	}
	fixture, err := load("bingen-fixture.json")
	if err != nil {
		return err
	}
	scenario, err := load("scenario.json")
	if err != nil {
		return err
	}
	source, _ = scenario["source"].(string)
	anchor, _ := scenario["anchor"].(string)
	clusterUID, _ := scenario["clusterUid"].(string)
	store := filepath.Join(output, "bingen-output")
	decoded, err := ReadComputeStore(store, decoder, anchor, clusterUID, filepath.Join(output, "bingen-decoded"))
	if err != nil {
		return err
	}
	if err := ValidateIndependentAllocationAndAsset(decoded, fixture, scenario); err != nil {
		return err
	}
	if err := ValidateKubeModel(decoded["kubemodel"], fixture, scenario); err != nil {
		return err
	}
	if err := ValidateNetwork(decoded, fixture, scenario); err != nil {
		return err
	}
	end, _ := time.Parse(time.RFC3339, anchor)
	day := end.Add(-24 * time.Hour).Format("2006-01-02")
	rows, err := csvRows(filepath.Join(output, "export.csv"), day)
	if err != nil {
		return err
	}
	if len(rows) != 1 {
		return fmt.Errorf("completed-day CSV rows: expected 1, got %d", len(rows))
	}
	api := APIResponses{CSVRow: rows[0]}
	for name, target := range map[string]*Object{"allocation.json": &api.Allocation, "summary.json": &api.Summary, "assets.json": &api.Assets, "allocation-idle-node.json": &api.Idle} {
		if *target, err = load(name); err != nil {
			return err
		}
	}
	if err := ValidateAllocationAndAsset(decoded, fixture, scenario, api); err != nil {
		return err
	}
	paths := map[string]string{}
	for kind, pattern := range map[string]string{
		"allocation":      "federated/pilot/etl/bingen/allocations/1d/*",
		"asset":           "federated/pilot/etl/bingen/assets/1d/*",
		"network-insight": "federated/pilot/etl/bingen/networkinsights/1d/*",
		"kubemodel":       "Opencost/*/kubemodel/1d/*/*/*/*",
	} {
		matches, _ := filepath.Glob(filepath.Join(store, pattern))
		if len(matches) == 0 {
			return fmt.Errorf("no %s export under %s", kind, store)
		}
		paths[kind] = matches[0]
	}
	base := func(values map[string]Object) error {
		return ValidateIndependentAllocationAndAsset(values, fixture, scenario)
	}
	type control struct {
		kind      string
		validate  Validator
		rejection string
	}
	controls := []control{
		{"allocation", base, "allocation cpuCost"},
		{"asset", base, "node CPUCost"},
		{"kubemodel", func(values map[string]Object) error {
			return ValidateKubeModel(values["kubemodel"], fixture, scenario)
		}, "KubeModel cluster uid"},
	}
	if scenario["scenario"] == "network-cost" {
		controls = append(controls, control{"network-insight", func(values map[string]Object) error {
			return ValidateNetwork(values, fixture, scenario)
		}, "network workload namespace"})
	}
	for _, c := range controls {
		if err := CheckControls(decoder, c.kind, paths[c.kind], decoded, c.validate, c.rejection, filepath.Join(output, "bingen-controls", c.kind)); err != nil {
			return err
		}
		results = append(results, result{c.kind, source, "passed", "independent values, corruption and wrong-value controls checked"})
	}
	return nil
}

func csvRows(path, date string) ([]map[string]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	reader := csv.NewReader(file)
	header, err := reader.Read()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	var rows []map[string]string
	for {
		record, err := reader.Read()
		if err == io.EOF {
			return rows, nil
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		row := make(map[string]string, len(header))
		for i, name := range header {
			if i < len(record) {
				row[name] = record[i]
			}
		}
		if row["Date"] == date {
			rows = append(rows, row)
		}
	}
}
