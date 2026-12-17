package validate

import (
	"fmt"
	"math/big"
	"path/filepath"
	"time"
)

// CheckTimeWindows checks that each hour of a constant workload is 1/24 of the
// fixture's daily cost, that those hours sum to the day, and that a one-hour
// window and a day step match the same independent values.
func CheckTimeWindows(dir string, anchor time.Time, expected map[string]any) error {
	hours := make([]time.Time, 25)
	for hour := 0; hour < 25; hour++ {
		hours[hour] = anchor.Add(-time.Duration(24-hour) * time.Hour)
	}
	const rounded = 0.000006
	allocationSets, err := readData(dir, "allocation-hourly.json")
	if err != nil {
		return err
	}
	summaryDoc, err := readData(dir, "summary-hourly.json")
	if err != nil {
		return err
	}
	allocations := asList(allocationSets)
	var summarySets []any
	for _, item := range asList(asMap(summaryDoc)["sets"]) {
		summarySets = append(summarySets, asMap(item)["allocations"])
	}
	if len(allocations) != 24 || len(summarySets) != 24 {
		return fmt.Errorf("expected 24 hourly sets, got %d allocation and %d summary", len(allocations), len(summarySets))
	}
	totals := map[string]*big.Rat{"cpu_cost": big.NewRat(0, 1), "memory_cost": big.NewRat(0, 1)}
	keys := map[string]string{"cpu_cost": "cpuCost", "memory_cost": "ramCost"}
	for index := 0; index < 24; index++ {
		start := hours[index].UTC().Format("2006-01-02T15:04:05Z")
		end := hours[index+1].UTC().Format("2006-01-02T15:04:05Z")
		alloc := asMap(allocations[index])
		summary := asMap(summarySets[index])
		if !setEqual(keysOf(alloc), "default") || !setEqual(keysOf(summary), "default") {
			return fmt.Errorf("hour %d: expected only the default namespace, got %v and %v", index, sortedCopy(keysOf(alloc)), sortedCopy(keysOf(summary)))
		}
		row := asMap(alloc["default"])
		if asString(row["start"]) != start || asString(row["end"]) != end {
			return fmt.Errorf("hour %d: interval %s..%s is not %s..%s", index, asString(row["start"]), asString(row["end"]), start, end)
		}
		dayTotal, _ := floatOf(expected["workload_total"])
		if err := closeRaw(row["totalCost"], dayTotal/24, rounded, fmt.Sprintf("hour %d total", index)); err != nil {
			return err
		}
		for _, resource := range []string{"cpu_cost", "memory_cost"} {
			value, _ := floatOf(expected[resource])
			if err := closeRaw(row[keys[resource]], value/24, rounded, fmt.Sprintf("hour %d %s", index, resource)); err != nil {
				return err
			}
			if err := closeRaw(asMap(summary["default"])[keys[resource]], value/24, 1e-9, fmt.Sprintf("hour %d summary %s", index, resource)); err != nil {
				return err
			}
			totals[resource].Add(totals[resource], mustRat(asMap(summary["default"])[keys[resource]]))
		}
	}
	for _, resource := range []string{"cpu_cost", "memory_cost"} {
		got, _ := totals[resource].Float64()
		if err := closeRaw(got, expected[resource], 1e-9, "hours sum "+resource); err != nil {
			return err
		}
	}
	window, err := readData(dir, "allocation-one-hour.json")
	if err != nil {
		return err
	}
	sets := asList(window)
	if len(sets) != 1 || !setEqual(keysOf(asMap(sets[0])), "default") {
		return fmt.Errorf("one-hour window did not return exactly the default namespace")
	}
	item := asMap(asMap(sets[0])["default"])
	wantStart := hours[11].UTC().Format("2006-01-02T15:04:05Z")
	wantEnd := hours[12].UTC().Format("2006-01-02T15:04:05Z")
	if asString(item["start"]) != wantStart || asString(item["end"]) != wantEnd {
		return fmt.Errorf("one-hour window interval mismatch: %s..%s", asString(item["start"]), asString(item["end"]))
	}
	dayTotal, _ := floatOf(expected["workload_total"])
	if err := closeRaw(item["totalCost"], dayTotal/24, rounded, "one-hour total"); err != nil {
		return err
	}
	dailyDoc, err := readData(dir, "summary-daily.json")
	if err != nil {
		return err
	}
	daily := asList(asMap(dailyDoc)["sets"])
	if len(daily) != 1 || !setEqual(keysOf(asMap(asMap(daily[0])["allocations"])), "default") {
		return fmt.Errorf("day step did not return one default-namespace set")
	}
	for _, resource := range []string{"cpu_cost", "memory_cost"} {
		if err := closeRaw(asMap(asMap(asMap(daily[0])["allocations"])["default"])[keys[resource]], expected[resource], 1e-9, "day "+resource); err != nil {
			return err
		}
	}
	return nil
}

func FixtureExpected(path string) (map[string]any, error) {
	manifest, err := ReadJSON(path)
	if err != nil {
		return nil, err
	}
	expected := asMap(asMap(manifest)["expected"])
	if expected == nil {
		return nil, fmt.Errorf("%s: missing expected", filepath.Base(path))
	}
	return expected, nil
}
