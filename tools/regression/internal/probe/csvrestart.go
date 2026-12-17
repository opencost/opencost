package probe

import (
	"encoding/csv"
	"encoding/json"
	"errors"
	"os"
	"sort"
)

// Restart outcomes of the native CSV export.
const (
	CSVUnchanged            = "unchanged"
	CSVIncompleteCurrentDay = "incomplete-current-day"
)

type csvTable struct {
	header []string
	rows   []string
}

func readCSVTable(path string) (csvTable, error) {
	header, records, err := readCSV(path)
	if err != nil {
		return csvTable{}, err
	}
	table := csvTable{header: header}
	for _, record := range records {
		encoded, err := json.Marshal(record)
		if err != nil {
			return csvTable{}, err
		}
		table.rows = append(table.rows, string(encoded))
	}
	sort.Strings(table.rows)
	return table, nil
}

func (t csvTable) equal(o csvTable) bool {
	if len(t.header) != len(o.header) || len(t.rows) != len(o.rows) {
		return false
	}
	for i := range t.header {
		if t.header[i] != o.header[i] {
			return false
		}
	}
	for i := range t.rows {
		if t.rows[i] != o.rows[i] {
			return false
		}
	}
	return true
}

// ClassifyCSVRestart compares the native CSV before and after an agent restart. Identical
// content is "unchanged". The Collector may append the still-incomplete current UTC day as a
// second row for a container already exported, which is a known defect; any other change is
// an error.
func ClassifyCSVRestart(beforePath, afterPath, source, currentDay string) (string, error) {
	before, err := readCSVTable(beforePath)
	if err != nil {
		return "", err
	}
	after, err := readCSVTable(afterPath)
	if err != nil {
		return "", err
	}
	if before.equal(after) {
		return CSVUnchanged, nil
	}
	remaining := append([]string(nil), after.rows...)
	for _, row := range before.rows {
		for i, candidate := range remaining {
			if candidate == row {
				remaining = append(remaining[:i], remaining[i+1:]...)
				break
			}
		}
	}
	sameHeader := len(before.header) == len(after.header)
	for i := 0; sameHeader && i < len(before.header); i++ {
		sameHeader = before.header[i] == after.header[i]
	}
	if source == "collector" && sameHeader && len(before.rows) == 1 && len(after.rows) == 2 && len(remaining) == 1 {
		var complete, added map[string]string
		if json.Unmarshal([]byte(before.rows[0]), &complete) == nil && json.Unmarshal([]byte(remaining[0]), &added) == nil && added["Date"] == currentDay {
			same := true
			for _, key := range []string{"Namespace", "Cluster", "Pod", "Container"} {
				same = same && added[key] == complete[key]
			}
			if same {
				return CSVIncompleteCurrentDay, nil
			}
		}
	}
	return "", errors.New("native CSV changed after restart without a new completed day")
}

// readCSV returns the header and one map per row.
func readCSV(path string) ([]string, []map[string]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer file.Close()
	reader := csv.NewReader(file)
	reader.FieldsPerRecord = -1
	records, err := reader.ReadAll()
	if err != nil {
		return nil, nil, err
	}
	if len(records) == 0 {
		return nil, nil, nil
	}
	header := records[0]
	rows := make([]map[string]string, 0, len(records)-1)
	for _, record := range records[1:] {
		row := map[string]string{}
		for i, name := range header {
			if i < len(record) {
				row[name] = record[i]
			}
		}
		rows = append(rows, row)
	}
	return header, rows, nil
}

// writeCSV writes header and rows, leaving out columns not in header.
func writeCSV(path string, header []string, rows []map[string]string) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	writer := csv.NewWriter(file)
	if err := writer.Write(header); err != nil {
		file.Close()
		return err
	}
	for _, row := range rows {
		record := make([]string, len(header))
		for i, name := range header {
			record[i] = row[name]
		}
		if err := writer.Write(record); err != nil {
			file.Close()
			return err
		}
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}
