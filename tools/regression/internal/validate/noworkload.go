package validate

import (
	"encoding/csv"
	"fmt"
	"os"
	"strings"
	"time"
)

type NoWorkloadRequest struct {
	QueryDir string
	Assets   string
	Metrics  string
	Fixture  string
	NodeUID  string
	Anchor   time.Time
	CSV      string
	HasCSV   bool
}

// ValidateNoWorkload rejects an invented workload row and checks the node asset
// against the fixture. An idle response of [null] is the observed no-data result;
// a response that reports the whole node as idle is also accepted.
func ValidateNoWorkload(req NoWorkloadRequest) (string, error) {
	start := req.Anchor.Add(-24 * time.Hour).UTC().Format("2006-01-02T15:04:05Z")
	end := req.Anchor.UTC().Format("2006-01-02T15:04:05Z")
	manifest, err := ReadJSON(req.Fixture)
	if err != nil {
		return "", err
	}
	expected := asMap(asMap(manifest)["expected"])
	for _, name := range []string{"allocation.json", "allocation-namespace.json", "allocation-node.json"} {
		data, err := readData(req.QueryDir, name)
		if err != nil {
			return "", err
		}
		if reportsAllocation(data) {
			return "", fmt.Errorf("%s: an allocation was reported although nothing ran", name)
		}
	}
	for _, name := range []string{"summary.json", "summary-namespace.json"} {
		data, err := readData(req.QueryDir, name)
		if err != nil {
			return "", err
		}
		for _, item := range asList(asMap(data)["sets"]) {
			if len(asMap(asMap(item)["allocations"])) != 0 {
				return "", fmt.Errorf("%s: a summary allocation was reported although nothing ran", name)
			}
		}
	}
	idleData, err := readData(req.QueryDir, "allocation-idle-cluster.json")
	if err != nil {
		return "", err
	}
	idle := asList(idleData)
	if !(len(idle) == 1 && idle[0] == nil) {
		if len(idle) != 1 || !setEqual(keysOf(asMap(idle[0])), "__idle__") {
			return "", fmt.Errorf("idle response must hold only __idle__, got %v", idle)
		}
		row := asMap(asMap(idle[0])["__idle__"])
		if !windowEqual(row["window"], start, end) {
			return "", fmt.Errorf("idle window mismatch")
		}
		for _, field := range []struct {
			key, expectedKey string
		}{{"totalCost", "idle_total"}, {"cpuCost", "idle_cpu_cost"}, {"ramCost", "idle_memory_cost"}} {
			if err := closeRounded(row[field.key], expected[field.expectedKey], 1e-9, "idle "+field.key); err != nil {
				return "", err
			}
		}
	}
	assets, err := ReadJSON(req.Assets)
	if err != nil {
		return "", err
	}
	nodes := filterAssets(asMap(asMap(assets)["data"]), "node-000000")
	if len(nodes) != 1 {
		return "", fmt.Errorf("expected exactly one node asset")
	}
	if err := closeRaw(nodes[0]["totalCost"], expected["node_total"], 1e-6, "node asset total"); err != nil {
		return "", err
	}
	lines, err := readLines(req.Metrics)
	if err != nil {
		return "", err
	}
	var prices []string
	for _, line := range lines {
		if strings.HasPrefix(line, "node_cpu_hourly_cost{") {
			prices = append(prices, line)
		}
	}
	if len(prices) != 1 || !strings.Contains(prices[0], fmt.Sprintf(`uid="%s"`, req.NodeUID)) {
		return "", fmt.Errorf("node price metric identity mismatch")
	}
	if req.HasCSV {
		f, err := os.Open(req.CSV)
		if err != nil {
			return "", err
		}
		defer f.Close()
		reader := csv.NewReader(f)
		reader.FieldsPerRecord = -1
		rows, err := reader.ReadAll()
		if err != nil {
			return "", err
		}
		if len(rows) > 1 {
			return "", fmt.Errorf("native CSV holds %d workload rows although nothing ran", len(rows)-1)
		}
	}
	return "No allocation, summary or CSV row was reported; the node asset carries the independent cost", nil
}

func readData(dir, name string) (any, error) {
	document, err := ReadJSON(dir + "/" + name)
	if err != nil {
		return nil, err
	}
	if !codeOK(document) {
		return nil, fmt.Errorf("%s: query did not succeed", name)
	}
	return asMap(document)["data"], nil
}

// reportsAllocation is true when any allocation set holds a row. The API answers an
// empty day with one empty set ([{}]), not with an empty list.
func reportsAllocation(data any) bool {
	for _, set := range asList(data) {
		if len(asMap(set)) != 0 {
			return true
		}
	}
	return false
}
