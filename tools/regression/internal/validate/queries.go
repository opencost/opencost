package validate

import (
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
)

func checkQueries(req BaselineRequest, expected, inputs map[string]any, labels map[string]string, start, end, activeStart, activeEnd string, active map[string]any, record Defect) error {
	read := func(name string) (map[string]any, error) {
		v, err := ReadJSON(filepath.Join(req.QueryDir, name))
		if err != nil {
			return nil, err
		}
		m := asMap(v)
		if m == nil {
			return nil, fmt.Errorf("%s: query did not succeed", name)
		}
		return m, nil
	}
	namespace, err := read("allocation-namespace.json")
	if err != nil {
		return err
	}
	matched, err := read("allocation-filter-match.json")
	if err != nil {
		return err
	}
	excluded, err := read("allocation-filter-empty.json")
	if err != nil {
		return err
	}
	work, _ := expectRounded(expected["workload_total"])
	for _, response := range []map[string]any{namespace, matched} {
		data := asList(response["data"])
		if !codeOK(response) || len(data) != 1 || !setEqual(keysOf(asMap(data[0])), "default") {
			return fmt.Errorf("namespace aggregation or matching filter identity mismatch")
		}
		if err := closeTo(asMap(asMap(data[0])["default"])["totalCost"], work, 1e-6, ""); err != nil {
			return err
		}
	}
	if !codeOK(excluded) || len(asList(excluded["data"])) != 0 {
		return fmt.Errorf("nonmatching namespace filter did not produce an empty allocation set")
	}
	summaryNamespace, err := read("summary-namespace.json")
	if err != nil {
		return err
	}
	sets := asList(asMap(summaryNamespace["data"])["sets"])
	if !codeOK(summaryNamespace) || len(sets) != 1 {
		return fmt.Errorf("expected one namespace summary set")
	}
	allocations := asMap(asMap(sets[0])["allocations"])
	if !setEqual(keysOf(allocations), "default") {
		return fmt.Errorf("namespace summary identity mismatch")
	}
	if err := closeRaw(asMap(allocations["default"])["cpuCost"], expected["cpu_cost"], 1e-6, ""); err != nil {
		return err
	}
	if err := closeRaw(asMap(allocations["default"])["ramCost"], expected["memory_cost"], 1e-6, ""); err != nil {
		return err
	}
	invalid, err := os.ReadFile(filepath.Join(req.QueryDir, "invalid-filter.txt"))
	if err != nil {
		return err
	}
	if !strings.Contains(string(invalid), "HTTP/1.1 400") {
		return fmt.Errorf("invalid allocation filter did not return HTTP 400")
	}
	team := "__unallocated__"
	if labels != nil {
		if v, ok := labels["team"]; ok {
			team = v
		}
	}
	for _, group := range []struct{ suffix, identity string }{{"node", "node-000000"}, {"label-team", team}} {
		grouped, err := read("allocation-" + group.suffix + ".json")
		if err != nil {
			return err
		}
		groupedSummary, err := read("summary-" + group.suffix + ".json")
		if err != nil {
			return err
		}
		data := asList(grouped["data"])
		if !codeOK(grouped) || len(data) != 1 || !setEqual(keysOf(asMap(data[0])), group.identity) {
			return fmt.Errorf("%s allocation aggregation mismatch", group.suffix)
		}
		if err := closeTo(asMap(asMap(data[0])[group.identity])["totalCost"], work, 1e-6, ""); err != nil {
			return err
		}
		gsets := asList(asMap(groupedSummary["data"])["sets"])
		if !codeOK(groupedSummary) || len(gsets) != 1 {
			return fmt.Errorf("%s summary aggregation mismatch", group.suffix)
		}
		groupSummary := asMap(asMap(gsets[0])["allocations"])
		if !setEqual(keysOf(groupSummary), group.identity) {
			return fmt.Errorf("%s summary identity mismatch", group.suffix)
		}
		if err := closeRaw(asMap(groupSummary[group.identity])["cpuCost"], expected["cpu_cost"], 1e-6, ""); err != nil {
			return err
		}
		if err := closeRaw(asMap(groupSummary[group.identity])["ramCost"], expected["memory_cost"], 1e-6, ""); err != nil {
			return err
		}
	}
	teamAllocation, err := read("allocation-filter-team.json")
	if err != nil {
		return err
	}
	teamSummary, err := read("summary-filter-team.json")
	if err != nil {
		return err
	}
	if !codeOK(teamAllocation) || !codeOK(teamSummary) {
		return fmt.Errorf("team label filter failed")
	}
	if team == "payments.core" {
		data := asList(teamAllocation["data"])
		tsets := asList(asMap(teamSummary["data"])["sets"])
		if len(data) != 1 || !setEqual(keysOf(asMap(data[0])), "default") || len(tsets) != 1 || !setEqual(keysOf(asMap(asMap(tsets[0])["allocations"])), "default") {
			return fmt.Errorf("matching team filter identity mismatch")
		}
		if err := closeTo(asMap(asMap(data[0])["default"])["totalCost"], work, 1e-6, ""); err != nil {
			return err
		}
		if err := closeRaw(asMap(asMap(asMap(tsets[0])["allocations"])["default"])["cpuCost"], expected["cpu_cost"], 1e-6, ""); err != nil {
			return err
		}
	} else if len(asList(teamAllocation["data"])) != 0 || len(asList(asMap(teamSummary["data"])["sets"])) != 0 {
		return fmt.Errorf("nonmatching team filter did not produce empty results")
	}
	midpoint := hoursBefore(req.Anchor, 12)
	intervals := [][2]string{{later(start, activeStart), earlier(midpoint, activeEnd)}, {later(midpoint, activeStart), earlier(end, activeEnd)}}
	for _, kind := range []string{"allocation", "summary"} {
		partitionResponse, err := read(kind + "-partitions.json")
		if err != nil {
			return err
		}
		accumulatedResponse, err := read(kind + "-accumulated.json")
		if err != nil {
			return err
		}
		if !codeOK(partitionResponse) || !codeOK(accumulatedResponse) {
			return fmt.Errorf("%s partition or accumulation failed", kind)
		}
		var partitions, accumulated []map[string]any
		if kind == "allocation" {
			for _, part := range asList(partitionResponse["data"]) {
				partitions = append(partitions, asMap(part))
			}
			for _, part := range asList(accumulatedResponse["data"]) {
				accumulated = append(accumulated, asMap(part))
			}
		} else {
			for _, part := range asList(asMap(partitionResponse["data"])["sets"]) {
				partitions = append(partitions, asMap(asMap(part)["allocations"]))
			}
			for _, part := range asList(asMap(accumulatedResponse["data"])["sets"]) {
				accumulated = append(accumulated, asMap(asMap(part)["allocations"]))
			}
		}
		if len(partitions) != 2 || len(accumulated) != 1 {
			return fmt.Errorf("%s partition count mismatch", kind)
		}
		eleven := hoursBefore(req.Anchor, 11)
		partial := req.Source == "collector" && activeHours(active, 18, 6) && len(partitions[0]) == 0 && setEqual(keysOf(partitions[1]), "default") && setEqual(keysOf(accumulated[0]), "default") &&
			asString(asMap(partitions[1]["default"])["start"]) == midpoint && asString(asMap(partitions[1]["default"])["end"]) == eleven &&
			asString(asMap(accumulated[0]["default"])["start"]) == midpoint && asString(asMap(accumulated[0]["default"])["end"]) == eleven
		if partial {
			share := big.NewRat(1, 12)
			for _, part := range []map[string]any{partitions[1], accumulated[0]} {
				for _, field := range costFields(expected) {
					one := new(big.Rat).Mul(mustRat(field.value), share)
					var want expect
					if kind == "allocation" {
						q := quantize(one, 5)
						f, _ := q.Float64()
						want = expect{text: formatPlaces(q, 5), f: f}
					} else {
						f, _ := one.Float64()
						want = expect{text: decimalText(one), f: f}
					}
					if err := closeTo(asMap(part["default"])[field.key], want, 1e-6, ""); err != nil {
						return err
					}
				}
			}
			if err := record("issue #3630", kind+" partial-lifetime partitions select only the first hour of each window"); err != nil {
				return err
			}
			continue
		}
		for i, part := range partitions {
			partStart, partEnd := intervals[i][0], intervals[i][1]
			item := asMap(part["default"])
			if !setEqual(keysOf(part), "default") || asString(item["start"]) != partStart || asString(item["end"]) != partEnd {
				if req.Source == "collector" && active == nil && TruncatedTo(part, partStart, 1, big.NewRat(1, 24), kind, expected) {
					if err := record("issue #3630", kind+" partition truncated before its requested end"); err != nil {
						return err
					}
					continue
				}
				return fmt.Errorf("%s partition identity or interval mismatch", kind)
			}
			if err := closeHalf(item, expected, kind); err != nil {
				return err
			}
		}
		acc := asMap(accumulated[0]["default"])
		if !setEqual(keysOf(accumulated[0]), "default") || asString(acc["start"]) != activeStart || asString(acc["end"]) != activeEnd {
			if req.Source == "collector" && active == nil && TruncatedTo(accumulated[0], activeStart, 13, big.NewRat(1, 12), kind, expected) {
				if err := record("issue #3630", kind+" accumulation truncated before its requested end"); err != nil {
					return err
				}
				continue
			}
			return fmt.Errorf("%s accumulated identity or interval mismatch", kind)
		}
		for _, field := range costFields(expected) {
			if kind == "allocation" {
				if err := closeRounded(asMap(accumulated[0]["default"])[field.key], field.value, 1e-6, ""); err != nil {
					return err
				}
			} else if err := closeRaw(asMap(accumulated[0]["default"])[field.key], field.value, 1e-6, ""); err != nil {
				return err
			}
		}
	}
	for _, mode := range []string{"cluster", "node", "shared"} {
		idleResponse, err := read("allocation-idle-" + mode + ".json")
		if err != nil {
			return err
		}
		data := asList(idleResponse["data"])
		if !codeOK(idleResponse) || len(data) != 1 {
			return fmt.Errorf("%s idle response mismatch", mode)
		}
		allocations := asMap(data[0])
		wantKeys := []string{"default", "__idle__"}
		if mode == "shared" {
			wantKeys = []string{"default"}
		}
		if !setEqual(keysOf(allocations), wantKeys...) {
			return fmt.Errorf("%s idle identities mismatch", mode)
		}
		for _, allocation := range allocations {
			if !windowEqual(asMap(allocation)["window"], start, end) {
				return fmt.Errorf("%s idle interval mismatch", mode)
			}
		}
		if asString(asMap(asMap(allocations["default"])["properties"])["providerID"]) != "pilot-provider" {
			return fmt.Errorf("%s workload provider identity mismatch", mode)
		}
		if mode == "shared" {
			sum := new(big.Rat).Add(mustRat(expected["node_total"]), mustRat(orZero(expected["network_cost"])))
			sum.Add(sum, mustRat(orZero(expected["pv_cost"])))
			f, _ := sum.Float64()
			if err := closeTo(asMap(allocations["default"])["totalCost"], expect{text: decimalText(sum), f: f}, 1e-6, ""); err != nil {
				return err
			}
		} else {
			if err := closeRounded(asMap(allocations["default"])["totalCost"], expected["workload_total"], 1e-6, ""); err != nil {
				return err
			}
			if err := closeRounded(asMap(allocations["__idle__"])["totalCost"], expected["idle_total"], 1e-6, ""); err != nil {
				return err
			}
			if err := closeRounded(asMap(allocations["__idle__"])["cpuCost"], expected["idle_cpu_cost"], 1e-6, ""); err != nil {
				return err
			}
			if err := closeRounded(asMap(allocations["__idle__"])["ramCost"], expected["idle_memory_cost"], 1e-6, ""); err != nil {
				return err
			}
			if err := closeRounded(asMap(allocations["__idle__"])["gpuCost"], orZero(expected["gpu_idle_cost"]), 1e-6, ""); err != nil {
				return err
			}
			if mode == "node" {
				idleProperties := asMap(asMap(allocations["__idle__"])["properties"])
				if asString(idleProperties["providerID"]) != "pilot-provider" || asString(idleProperties["node"]) != "node-000000" {
					if hasKey(inputs, "volume") && len(idleProperties) == 1 && asString(idleProperties["cluster"]) == "pilot" {
						if err := record("issue #3211", "node idle identity is missing when a volume asset is present"); err != nil {
							return err
						}
					} else {
						return fmt.Errorf("node idle provider identity mismatch")
					}
				}
			}
		}
	}
	return nil
}

func later(a, b string) string {
	if a > b {
		return a
	}
	return b
}

func earlier(a, b string) string {
	if a < b {
		return a
	}
	return b
}

func activeHours(active map[string]any, start, end float64) bool {
	if active == nil || len(active) != 2 {
		return false
	}
	sh, ok1 := floatOf(active["start_hours_before_T"])
	eh, ok2 := floatOf(active["end_hours_before_T"])
	return ok1 && ok2 && sh == start && eh == end
}

type costField struct {
	key   string
	value any
}

func costFields(expected map[string]any) []costField {
	return []costField{
		{"cpuCost", expected["cpu_cost"]},
		{"ramCost", expected["memory_cost"]},
		{"networkCost", orZero(expected["network_cost"])},
		{"pvCost", orZero(expected["pv_cost"])},
		{"gpuCost", orZero(expected["gpu_cost"])},
	}
}

func closeHalf(item map[string]any, expected map[string]any, kind string) error {
	for _, field := range costFields(expected) {
		half := new(big.Rat).Quo(mustRat(field.value), big.NewRat(2, 1))
		if kind == "allocation" {
			q := quantize(half, 5)
			f, _ := q.Float64()
			if err := closeTo(item[field.key], expect{text: formatPlaces(q, 5), f: f}, 1e-6, ""); err != nil {
				return err
			}
		} else {
			f, _ := half.Float64()
			if err := closeTo(item[field.key], expect{text: decimalText(half), f: f}, 1e-6, ""); err != nil {
				return err
			}
		}
	}
	return nil
}
