package validate

import (
	"encoding/csv"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/opencost/opencost/tools/regression/internal/replay"
)

const worldTolerance = 1.5e-5

var allowedExtra = []string{"__idle__", "__unmounted__"}

type WorldRequest struct {
	World        string
	Fixture      string
	ResultDir    string
	Anchor       time.Time
	Source       string
	KnownDefects string
}

func ValidateWorld(req WorldRequest, record Defect) (string, error) {
	if record == nil {
		record = func(_, description string) error { return fmt.Errorf("%s", description) }
	}
	worldDoc, err := ReadJSON(req.World)
	if err != nil {
		return "", err
	}
	fixtureDoc, err := ReadJSON(req.Fixture)
	if err != nil {
		return "", err
	}
	world := asMap(worldDoc)
	fixture := asMap(fixtureDoc)
	scenario := asString(fixture["id"])
	switch scenario {
	case "world-lifecycle":
		err = checkLifecycle(world, req.ResultDir, req.Anchor)
	case "world-metadata":
		err = checkMetadata(world, req.ResultDir, req.Anchor)
	case "world-storage":
		err = checkStorage(world, req.ResultDir, req.Anchor)
	case "world-gpu-labels":
		err = checkGPU(world, req.ResultDir, req.Anchor)
	case "world-tenancy-colliding", "world-tenancy-custom-label":
		err = checkTenancy(world, fixture, req.ResultDir, req.Anchor)
	case "world-csv-new-day":
		if err = checkPodCosts(world, aggregate(req.ResultDir, "primary", "allocation"), req.Anchor, []string{"pilot"}, nil, nil); err != nil {
			return "", err
		}
		err = checkCSVNewDay(world, req.ResultDir, req.Anchor, req.Source, record)
	default:
		err = fmt.Errorf("no validator for %s", scenario)
	}
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s validated for %s", scenario, req.Source), nil
}

func aggregate(dir, variant, name string) map[string]any {
	doc, err := ReadJSON(dir + "/" + variant + "/" + name + ".json")
	if err != nil {
		return nil
	}
	return allocationRows(asMap(doc))
}

func allocationRows(response map[string]any) map[string]any {
	data := asList(response["data"])
	if !codeOK(response) || len(data) != 1 {
		return nil
	}
	return asMap(data[0])
}

func podList(world map[string]any) []map[string]any {
	var out []map[string]any
	for _, v := range asList(world["pods"]) {
		if m := asMap(v); m != nil {
			out = append(out, m)
		}
	}
	return out
}

func windowHours(pod map[string]any, window int64) (int64, int64) {
	active := asList(pod["active"])
	begin, _ := intOf(active[0])
	finish, _ := intOf(active[1])
	if begin > window {
		begin = window
	}
	return begin, finish
}

func pricesOf(node map[string]any) replay.Prices {
	cpu, _ := floatOf(node["cpu_price"])
	mem, _ := floatOf(node["memory_price"])
	gpu, _ := floatOf(node["gpu_price"])
	return replay.Prices{CPU: cpu, Memory: mem, GPU: gpu}
}

func costOf(pod map[string]any, begin, finish int64, prices replay.Prices) replay.Cost {
	rp := replay.Pod{
		CPURequest:    replay.Float(floatOr(pod["cpu_request"])),
		CPUUsage:      replay.Float(floatOr(pod["cpu_usage"])),
		MemoryRequest: replay.Float(floatOr(pod["memory_request"])),
		MemoryUsage:   replay.Float(floatOr(pod["memory_usage"])),
		Active:        [2]int64{begin, finish},
	}
	if gpu := asMap(pod["gpu"]); gpu != nil {
		rp.GPU = &replay.PodGPU{Count: replay.Float(floatOr(gpu["count"])), Usage: replay.Float(floatOr(gpu["usage"]))}
	}
	return replay.PodCostOver(rp, prices, float64(begin-finish))
}

func floatOr(v any) float64 {
	f, _ := floatOf(v)
	return f
}

func podRow(rows map[string]any, pod map[string]any) (string, map[string]any, error) {
	var keys []string
	var found map[string]any
	wantPod := asString(pod["name"]) + " " + asString(pod["uid"])
	for key, value := range rows {
		row := asMap(value)
		props := asMap(row["properties"])
		if asString(props["pod"]) == wantPod && asString(props["namespace"]) == asString(pod["namespace"]) && asString(props["container"]) == asString(pod["container"]) && asString(props["cluster"]) == asString(pod["cluster"]) {
			keys = append(keys, key)
			found = row
		}
	}
	if len(keys) != 1 {
		return "", nil, fmt.Errorf("expected exactly one allocation for %s/%s/%s %s, found %d", asString(pod["cluster"]), asString(pod["namespace"]), asString(pod["name"]), asString(pod["uid"]), len(keys))
	}
	return keys[0], found, nil
}

func checkPodCosts(world map[string]any, rows map[string]any, anchor time.Time, clusters []string, pvCosts map[string]float64, extraAllowed []string) error {
	if rows == nil {
		return fmt.Errorf("expected one successful allocation set")
	}
	node := asMap(world["node"])
	prices := pricesOf(node)
	matched := map[string]bool{}
	for _, pod := range podList(world) {
		if !containsString(clusters, asString(pod["cluster"])) {
			continue
		}
		key, row, err := podRow(rows, pod)
		if err != nil {
			return err
		}
		matched[key] = true
		begin, finish := windowHours(pod, 24)
		costs := costOf(pod, begin, finish, prices)
		what := asString(pod["cluster"]) + "/" + asString(pod["namespace"]) + "/" + asString(pod["name"])
		if err := closeRounded(row["cpuCost"], costs.CPU, worldTolerance, what+" cpuCost"); err != nil {
			return err
		}
		if err := closeRounded(row["ramCost"], costs.RAM, worldTolerance, what+" ramCost"); err != nil {
			return err
		}
		if err := closeRounded(row["gpuCost"], costs.GPU, worldTolerance, what+" gpuCost"); err != nil {
			return err
		}
		pv := pvCosts[asString(pod["name"])]
		if err := closeRaw(row["pvCost"], pv, worldTolerance, what+" pvCost"); err != nil {
			return err
		}
		wantStart := hoursBefore(anchor, float64(begin))
		wantEnd := hoursBefore(anchor, float64(finish))
		if asString(row["start"]) != wantStart || asString(row["end"]) != wantEnd {
			return fmt.Errorf("%s interval: expected %s..%s, got %s..%s", what, wantStart, wantEnd, asString(row["start"]), asString(row["end"]))
		}
		if err := closeRaw(row["minutes"], float64(begin-finish)*60, 1e-6, what+" minutes"); err != nil {
			return err
		}
		if err := closeRaw(row["cpuCoreRequestAverage"], pod["cpu_request"], worldTolerance, what+" cpuCoreRequestAverage"); err != nil {
			return err
		}
		if err := closeRaw(row["ramByteRequestAverage"], pod["memory_request"], 0, what+" ramByteRequestAverage"); err != nil {
			return err
		}
	}
	allowed := append(append([]string{}, allowedExtra...), extraAllowed...)
	var extra []string
	for key := range rows {
		if matched[key] {
			continue
		}
		skip := false
		for _, part := range allowed {
			if strings.Contains(key, part) {
				skip = true
			}
		}
		if !skip {
			extra = append(extra, key)
		}
	}
	if len(extra) > 0 {
		sort.Strings(extra)
		return fmt.Errorf("unexpected allocations: %v", extra)
	}
	return nil
}

func containsString(list []string, want string) bool {
	for _, item := range list {
		if item == want {
			return true
		}
	}
	return false
}

func podsNamed(world map[string]any, cluster string, names ...string) []map[string]any {
	var out []map[string]any
	for _, pod := range podList(world) {
		if asString(pod["cluster"]) == cluster && containsString(names, asString(pod["name"])) {
			out = append(out, pod)
		}
	}
	return out
}

func expectedCostSum(world map[string]any, pods []map[string]any, key string) float64 {
	prices := pricesOf(asMap(world["node"]))
	var sum float64
	for _, pod := range pods {
		begin, finish := windowHours(pod, 24)
		costs := costOf(pod, begin, finish, prices)
		switch key {
		case "cpu":
			sum += costs.CPU
		case "ram":
			sum += costs.RAM
		case "gpu":
			sum += costs.GPU
		}
	}
	return sum
}

func checkLifecycle(world map[string]any, dir string, anchor time.Time) error {
	rows := aggregate(dir, "primary", "allocation")
	if err := checkPodCosts(world, rows, anchor, []string{"pilot"}, nil, nil); err != nil {
		return err
	}
	var reborn []map[string]any
	for _, pod := range podList(world) {
		if asString(pod["name"]) == "reborn" {
			reborn = append(reborn, pod)
		}
	}
	sort.Slice(reborn, func(i, j int) bool {
		ai, _ := intOf(asList(reborn[i]["active"])[0])
		aj, _ := intOf(asList(reborn[j]["active"])[0])
		return ai > aj
	})
	if len(reborn) != 2 || asString(reborn[0]["uid"]) == asString(reborn[1]["uid"]) {
		return fmt.Errorf("the recreated pod must have two distinct identities")
	}
	_, first, err := podRow(rows, reborn[0])
	if err != nil {
		return err
	}
	_, second, err := podRow(rows, reborn[1])
	if err != nil {
		return err
	}
	if asString(first["end"]) != asString(second["start"]) {
		return fmt.Errorf("recreated pod incarnations must meet without overlap or gap: %s vs %s", asString(first["end"]), asString(second["start"]))
	}
	if len(rows) != 5 {
		return fmt.Errorf("expected five allocations (steady, finished, removed, two incarnations), got %v", sortedCopy(keysOf(rows)))
	}
	namespace := aggregate(dir, "primary", "namespace")
	if err := closeRounded(asMap(namespace["default"])["cpuCost"], expectedCostSum(world, podList(world), "cpu"), 5e-5, "namespace cpuCost"); err != nil {
		return err
	}
	return closeRounded(asMap(namespace["default"])["ramCost"], expectedCostSum(world, podList(world), "ram"), 5e-5, "namespace ramCost")
}

func checkMetadata(world map[string]any, dir string, anchor time.Time) error {
	rows := aggregate(dir, "primary", "allocation")
	if err := checkPodCosts(world, rows, anchor, []string{"pilot"}, nil, nil); err != nil {
		return err
	}
	collide := podsNamed(world, "pilot", "collide")
	if len(collide) != 1 {
		return fmt.Errorf("expected the colliding-label pod")
	}
	_, row, err := podRow(rows, collide[0])
	if err != nil {
		return err
	}
	want := map[string]string{"team": "meta", "app_kubernetes_io_name": "alpha", "app_kubernetes_io_name_conflict1": "beta"}
	if !sameStringMap(asMap(row["properties"])["labels"], want) {
		return fmt.Errorf("sanitized label collision lost a value: %v", asMap(row["properties"])["labels"])
	}
	var web, nightly []map[string]any
	for _, pod := range podList(world) {
		name := asString(pod["name"])
		if strings.HasPrefix(name, "web-") {
			web = append(web, pod)
		}
		if strings.HasPrefix(name, "nightly-") {
			nightly = append(nightly, pod)
		}
	}
	if len(web) != 2 || len(nightly) != 1 {
		return fmt.Errorf("expected two Deployment pods and one CronJob pod")
	}
	for _, pod := range web {
		_, row, err := podRow(rows, pod)
		if err != nil {
			return err
		}
		props := asMap(row["properties"])
		if asString(props["controller"]) != "web" || asString(props["controllerKind"]) != "deployment" {
			return fmt.Errorf("Deployment pod not attributed through its ReplicaSet to the Deployment: %v", props)
		}
	}
	_, nightlyRow, err := podRow(rows, nightly[0])
	if err != nil {
		return err
	}
	if asString(asMap(nightlyRow["properties"])["controller"]) != "nightly" || asString(asMap(nightlyRow["properties"])["controllerKind"]) != "job" {
		return fmt.Errorf("Job pod not attributed to its CronJob by name: %v", asMap(nightlyRow["properties"]))
	}
	deployments := aggregate(dir, "primary", "deployment")
	if err := closeRounded(asMap(deployments["web"])["cpuCost"], expectedCostSum(world, web, "cpu"), 5e-5, "deployment web cpuCost"); err != nil {
		return err
	}
	jobs := aggregate(dir, "primary", "job")
	if err := closeRounded(asMap(jobs["nightly"])["cpuCost"], expectedCostSum(world, nightly, "cpu"), 5e-5, "job nightly cpuCost"); err != nil {
		return err
	}
	controllers := aggregate(dir, "primary", "controller")
	wantControllers := []string{"meta/__unallocated__/__unallocated__", "meta/deployment/deployment:web", "meta/job/job:nightly"}
	if !setEqual(keysOf(controllers), wantControllers...) {
		return fmt.Errorf("unexpected controller aggregation: %v", sortedCopy(keysOf(controllers)))
	}
	return closeRounded(asMap(controllers["meta/__unallocated__/__unallocated__"])["cpuCost"], expectedCostSum(world, podsNamed(world, "pilot", "collide"), "cpu"), worldTolerance, "unowned pod cpuCost")
}

func volumePricePerHour(volume map[string]any, gib float64) float64 {
	price, _ := floatOf(volume["price_per_gib_hour"])
	return price * gib
}

func checkStorage(world map[string]any, dir string, anchor time.Time) error {
	byPV := map[string]map[string]any{}
	for _, v := range asList(world["volumes"]) {
		volume := asMap(v)
		byPV[asString(volume["pv"])] = volume
	}
	gib := float64(replay.GiB)
	shared := byPV["pv-shared"]
	sharedEach := volumePricePerHour(shared, floatOr(shared["requested_bytes"])/gib) * 24 / 2
	dup := byPV["pv-dup"]
	dupCost := volumePricePerHour(dup, floatOr(dup["requested_bytes"])/gib) * 24
	rows := aggregate(dir, "primary", "allocation")
	pvCosts := map[string]float64{"shared-a": sharedEach, "shared-b": sharedEach, "dup-user": dupCost}
	if err := checkPodCosts(world, rows, anchor, []string{"pilot"}, pvCosts, []string{"store-unmounted-pvcs"}); err != nil {
		return err
	}
	for _, name := range []string{"shared-a", "shared-b"} {
		_, row, err := podRow(rows, podsNamed(world, "pilot", name)[0])
		if err != nil {
			return err
		}
		if !setEqual(keysOf(asMap(row["pvs"])), "cluster=pilot:name=pv-shared") {
			return fmt.Errorf("%s volume identities: %v", name, sortedCopy(keysOf(asMap(row["pvs"]))))
		}
	}
	var sharedTotal float64
	for _, name := range []string{"shared-a", "shared-b"} {
		_, row, _ := podRow(rows, podsNamed(world, "pilot", name)[0])
		sharedTotal += floatOr(asMap(asMap(row["pvs"])["cluster=pilot:name=pv-shared"])["cost"])
	}
	if err := closeRounded(sharedTotal, volumePricePerHour(shared, floatOr(shared["requested_bytes"])/gib)*24, worldTolerance, "shared volume total across pods"); err != nil {
		return err
	}
	_, dupRow, err := podRow(rows, podsNamed(world, "pilot", "dup-user")[0])
	if err != nil {
		return err
	}
	if err := closeRaw(asMap(asMap(dupRow["pvs"])["cluster=pilot:name=pv-dup"])["byteHours"], floatOr(dup["requested_bytes"])*24, 0, "duplicate-reported volume byteHours"); err != nil {
		return err
	}
	idle := byPV["pv-idle"]
	orphan := byPV["pv-orphan"]
	unmountedClaim := asMap(rows["store/store-unmounted-pvcs/__unmounted__"])
	if err := closeRounded(unmountedClaim["pvCost"], volumePricePerHour(idle, floatOr(idle["bytes"])/gib)*24, worldTolerance, "unmounted claim pvCost"); err != nil {
		return err
	}
	if !setEqual(keysOf(asMap(unmountedClaim["pvs"])), "cluster=pilot:name=pv-idle") {
		return fmt.Errorf("unmounted claim volume identity mismatch")
	}
	unmountedVolume := asMap(rows["__unmounted__/__unmounted__/__unmounted__"])
	if err := closeRounded(unmountedVolume["pvCost"], volumePricePerHour(orphan, floatOr(orphan["bytes"])/gib)*24, worldTolerance, "claimless volume pvCost"); err != nil {
		return err
	}
	if !setEqual(keysOf(asMap(unmountedVolume["pvs"])), "cluster=pilot:name=pv-orphan") {
		return fmt.Errorf("claimless volume identity mismatch")
	}
	for _, key := range []string{"cpuCost", "ramCost"} {
		if err := closeRaw(unmountedClaim[key], 0, worldTolerance, "unmounted claim "+key); err != nil {
			return err
		}
		if err := closeRaw(unmountedVolume[key], 0, worldTolerance, "claimless volume "+key); err != nil {
			return err
		}
	}
	assetsDoc, err := ReadJSON(dir + "/primary/assets.json")
	if err != nil {
		return err
	}
	disks := map[string]map[string]any{}
	for _, asset := range asMap(asMap(assetsDoc)["data"]) {
		row := asMap(asset)
		if asString(row["type"]) == "Disk" {
			disks[asString(asMap(row["properties"])["name"])] = row
		}
	}
	if !setEqual(keysOf(stringMapAny(disks)), keysOf(stringMapAny(byPV))...) {
		return fmt.Errorf("expected one disk asset per volume, got %v", sortedCopy(keysOf(stringMapAny(disks))))
	}
	if err := closeRaw(disks["pv-dup"]["totalCost"], volumePricePerHour(dup, floatOr(dup["bytes"])/gib)*24, worldTolerance, "duplicate-reported disk asset cost"); err != nil {
		return err
	}
	namespace := aggregate(dir, "primary", "namespace")
	want := round5Float(2*sharedEach+dupCost) + round5Float(volumePricePerHour(idle, floatOr(idle["bytes"])/gib)*24)
	return closeRaw(asMap(namespace["store"])["pvCost"], want, 5e-5, "store namespace pvCost")
}

func stringMapAny(m map[string]map[string]any) map[string]any {
	out := map[string]any{}
	for k := range m {
		out[k] = true
	}
	return out
}

func checkGPU(world map[string]any, dir string, anchor time.Time) error {
	rows := aggregate(dir, "primary", "allocation")
	if err := checkPodCosts(world, rows, anchor, []string{"pilot"}, nil, nil); err != nil {
		return err
	}
	for _, pod := range podList(world) {
		_, row, err := podRow(rows, pod)
		if err != nil {
			return err
		}
		gpu := asMap(row["gpuAllocation"])
		shared, ok := gpu["isGPUShared"].(bool)
		if gpu == nil || !ok || shared {
			return fmt.Errorf("%s GPU identity mismatch", asString(pod["name"]))
		}
		podGPU := asMap(pod["gpu"])
		if err := closeRaw(gpu["gpuUsageAverage"], podGPU["usage"], worldTolerance, asString(pod["name"])+" gpuUsageAverage"); err != nil {
			return err
		}
		if err := closeRaw(gpu["gpuRequestAverage"], podGPU["count"], 0, asString(pod["name"])+" gpuRequestAverage"); err != nil {
			return err
		}
		count, _ := floatOf(podGPU["count"])
		if err := closeRaw(row["gpuHours"], 24*count, worldTolerance, asString(pod["name"])+" gpuHours"); err != nil {
			return err
		}
	}
	return nil
}

func checkClusterAggregate(world map[string]any, dir, variant string, clusters []string) error {
	result := aggregate(dir, variant, "cluster")
	if !setEqual(keysOf(result), clusters...) {
		return fmt.Errorf("expected clusters %v, got %v", sortedCopy(clusters), sortedCopy(keysOf(result)))
	}
	for _, cluster := range clusters {
		var pods []map[string]any
		for _, pod := range podList(world) {
			if asString(pod["cluster"]) == cluster {
				pods = append(pods, pod)
			}
		}
		if err := closeRounded(asMap(result[cluster])["cpuCost"], expectedCostSum(world, pods, "cpu"), 5e-5, "cluster "+cluster+" cpuCost"); err != nil {
			return err
		}
		if err := closeRounded(asMap(result[cluster])["ramCost"], expectedCostSum(world, pods, "ram"), 5e-5, "cluster "+cluster+" ramCost"); err != nil {
			return err
		}
	}
	return nil
}

func checkTenancy(world, fixture map[string]any, dir string, anchor time.Time) error {
	clusters := []string{"pilot", "other"}
	if err := checkPodCosts(world, aggregate(dir, "primary", "allocation"), anchor, clusters, nil, nil); err != nil {
		return err
	}
	if err := checkClusterAggregate(world, dir, "primary", clusters); err != nil {
		return err
	}
	if err := checkPodCosts(world, aggregate(dir, "filtered", "allocation"), anchor, []string{"pilot"}, nil, nil); err != nil {
		return err
	}
	if err := checkClusterAggregate(world, dir, "filtered", []string{"pilot"}); err != nil {
		return err
	}
	if asString(fixture["id"]) == "world-tenancy-custom-label" {
		control := aggregate(dir, "default-label", "cluster")
		if setEqual(keysOf(control), clusters...) {
			return fmt.Errorf("the default cluster label separated clusters labelled only by the custom label")
		}
	}
	return nil
}

func checkCSVNewDay(world map[string]any, dir string, anchor time.Time, source string, record Defect) error {
	rows, header, err := readCSV(dir + "/primary/export.csv")
	if err != nil {
		return err
	}
	if !stringsEqual(header, CSVHeader) {
		return fmt.Errorf("CSV header mismatch")
	}
	seedRows, _, err := readCSV(dir + "/seed.csv")
	if err != nil {
		return err
	}
	if len(seedRows) == 0 {
		return fmt.Errorf("the previously exported day changed")
	}
	seedDate := seedRows[0]["Date"]
	var kept []map[string]string
	for _, row := range rows {
		if row["Date"] == seedDate {
			kept = append(kept, row)
		}
	}
	if !csvRowsEqual(kept, seedRows) {
		return fmt.Errorf("the previously exported day %s changed", seedDate)
	}
	newDay := anchor.Add(-24 * time.Hour).UTC().Format("2006-01-02")
	var added []map[string]string
	for _, row := range rows {
		if row["Date"] == newDay {
			added = append(added, row)
		}
	}
	pod := podList(world)[0]
	if len(added) != 1 || added[0]["Pod"] != asString(pod["name"])+" "+asString(pod["uid"]) {
		return fmt.Errorf("expected exactly one %s row for the replayed pod, got %v", newDay, added)
	}
	prices := pricesOf(asMap(world["node"]))
	prices.GPU = 0
	costs := costOf(pod, 24, 0, prices)
	if err := closeRaw(added[0]["CPUCost"], costs.CPU, 1e-6, "new day CPUCost"); err != nil {
		return err
	}
	if err := closeRaw(added[0]["RAMCost"], costs.RAM, 1e-6, "new day RAMCost"); err != nil {
		return err
	}
	if err := closeRaw(added[0]["TotalCost"], costs.CPU+costs.RAM, 1e-6, "new day TotalCost"); err != nil {
		return err
	}
	currentDay := anchor.UTC().Format("2006-01-02")
	var others []map[string]string
	for _, row := range rows {
		if row["Date"] != seedDate && row["Date"] != newDay {
			others = append(others, row)
		}
	}
	if len(others) > 0 {
		allCurrent := true
		for _, row := range others {
			if row["Date"] != currentDay {
				allCurrent = false
			}
		}
		if source == "collector" && allCurrent {
			if err := record("#4374", "Collector exports an incomplete current day"); err != nil {
				return err
			}
		} else {
			seen := map[string]bool{}
			var days []string
			for _, row := range others {
				if !seen[row["Date"]] {
					seen[row["Date"]] = true
					days = append(days, row["Date"])
				}
			}
			sort.Strings(days)
			return fmt.Errorf("unexpected exported days: %v", days)
		}
	}
	seen := map[string]bool{}
	for _, row := range rows {
		key := row["Date"] + "\x00" + row["Pod"]
		if seen[key] {
			return fmt.Errorf("an exported day was written twice")
		}
		seen[key] = true
	}
	return nil
}

func readCSV(path string) ([]map[string]string, []string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	reader := csv.NewReader(f)
	reader.FieldsPerRecord = -1
	header, err := reader.Read()
	if err != nil {
		return nil, nil, fmt.Errorf("CSV header mismatch")
	}
	records, err := reader.ReadAll()
	if err != nil {
		return nil, nil, err
	}
	rows := make([]map[string]string, len(records))
	for i, rec := range records {
		row := map[string]string{}
		for c, name := range header {
			if c < len(rec) {
				row[name] = rec[c]
			}
		}
		rows[i] = row
	}
	return rows, header, nil
}

func csvRowsEqual(a, b []map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if len(a[i]) != len(b[i]) {
			return false
		}
		for k, v := range a[i] {
			if b[i][k] != v {
				return false
			}
		}
	}
	return true
}
