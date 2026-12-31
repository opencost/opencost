package probe

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/opencost/opencost/tools/regression/internal/bingen"
	"github.com/opencost/opencost/tools/regression/internal/validate"
)

const missingFile = "Could not find the file"

// noWorkload handles a scenario whose day holds no workload. The exporter reports "no data"
// or writes a file; waiting for either keeps a slow exporter from passing as an absent CSV.
func (r *baselineRun) noWorkload() error {
	var copied Result
	ok, err := r.poll(120*time.Second, 2*time.Second, func() (bool, error) {
		logs := r.logs(r.agent)
		copied = r.Sh.Try("docker", "cp", r.agent+":/models/export.csv", r.outPath("export.csv"))
		if err := os.WriteFile(r.outPath("csv-copy.txt"), []byte(copied.Output()), 0o644); err != nil {
			return false, err
		}
		return copied.Code == 0 || strings.Contains(logs.Output(), "no allocation data was found"), nil
	})
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("CSV exporter produced neither a file nor a no-data outcome")
	}
	if copied.Code != 0 && !strings.Contains(string(copied.Stderr), missingFile) {
		return errors.New("CSV copy failed for a reason other than a missing file: " + strings.TrimSpace(string(copied.Stderr)))
	}
	message, err := validate.ValidateNoWorkload(validate.NoWorkloadRequest{
		QueryDir: r.Output, Assets: r.outPath("assets.json"), Metrics: r.outPath("metrics.txt"), Fixture: r.fixture,
		NodeUID: r.nodeUID, Anchor: r.anchor, CSV: r.outPath("export.csv"), HasCSV: copied.Code == 0,
	})
	if err == nil {
		fmt.Println(message)
	}
	return err
}

// nativeCSV waits for the native export, or checks that a disabled export left no file.
func (r *baselineRun) nativeCSV() error {
	destination := r.outPath("export.csv")
	if r.csvOff {
		if !strings.Contains(r.logs(r.agent).Output(), "CSV export is disabled") {
			return errors.New("agent did not confirm CSV export is disabled")
		}
		missing := r.Sh.Try("docker", "cp", r.agent+":/models/export.csv", destination)
		if err := os.WriteFile(r.outPath("csv-absence.txt"), []byte(missing.Output()), 0o644); err != nil {
			return err
		}
		if missing.Code == 0 || !strings.Contains(string(missing.Stderr), missingFile) {
			return errors.New("disabled CSV file absence could not be verified")
		}
		return nil
	}
	ok, err := r.poll(60*time.Second, time.Second, func() (bool, error) {
		return r.Sh.Try("docker", "cp", r.agent+":/models/export.csv", destination).Code == 0, nil
	})
	if err == nil && !ok {
		err = errors.New("native CSV did not appear")
	}
	return err
}

func (r *baselineRun) baselineRequest() validate.BaselineRequest {
	return validate.BaselineRequest{
		Allocation: r.outPath("allocation.json"), Summary: r.outPath("summary.json"), Metrics: r.outPath("metrics.txt"),
		Assets: r.outPath("assets.json"), CSV: r.outPath("export.csv"), Anchor: r.anchor, PodUID: r.podUID, NodeUID: r.nodeUID,
		Container: r.container, Fixture: r.fixture, Source: r.o.Source, QueryDir: r.Output, CSVMode: r.csvMode,
		CSVDisabled: r.csvOff, KnownDefects: r.outPath("expected-failures.jsonl"),
	}
}

func (r *baselineRun) validate(req validate.BaselineRequest) error {
	message, err := validate.ValidateBaseline(req, validate.RecordDefect(req.KnownDefects))
	if err == nil {
		fmt.Println(message)
	}
	return err
}

func (r *baselineRun) validateBaseline() error {
	req := r.baselineRequest()
	if r.scenario == "csv-label-negative" {
		if err := r.csvLabelControl(req); err != nil {
			return err
		}
	}
	return r.validate(req)
}

// csvLabelControl requires the header check to reject a CSV missing the team label column.
func (r *baselineRun) csvLabelControl(req validate.BaselineRequest) error {
	if r.csvMode != "both" {
		return errors.New("CSV label control requires both label modes")
	}
	fields, rows, err := readCSV(req.CSV)
	if err != nil {
		return err
	}
	var kept []string
	for _, field := range fields {
		if field != "Label_team" {
			kept = append(kept, field)
		}
	}
	if len(kept) == len(fields) {
		return errors.New("CSV label control did not find the required team column")
	}
	changed := r.outPath("export-missing-team.csv")
	if err := writeCSV(changed, kept, rows); err != nil {
		return err
	}
	control := req
	control.CSV, control.QueryDir = changed, ""
	_, err = validate.ValidateBaseline(control, validate.RecordDefect(req.KnownDefects))
	text := ""
	if err != nil {
		text = err.Error() + "\n"
	}
	if werr := os.WriteFile(r.outPath("csv-label-rejection.txt"), []byte(text), 0o644); werr != nil {
		return werr
	}
	if err == nil || !strings.Contains(err.Error(), "CSV header mismatch") {
		return errors.New("missing CSV team column did not fail the header assertion")
	}
	control.CSV = req.CSV
	return r.validate(control)
}

const (
	issueRestart     = "issue #4374"
	assertionRestart = "native CSV restart appended the incomplete current UTC day"
)

// restartCheck restarts the agent and requires the native CSV to stay as it was.
func (r *baselineRun) restartCheck() error {
	before := r.logs(r.agent)
	if _, err := r.docker("restart", r.agent); err != nil {
		return err
	}
	var restartLogs string
	ok, err := r.poll(120*time.Second, time.Second, func() (bool, error) {
		logs := r.logs(r.agent)
		if !strings.HasPrefix(string(logs.Stdout), string(before.Stdout)) || !strings.HasPrefix(string(logs.Stderr), string(before.Stderr)) {
			return false, errors.New("agent logs changed unexpectedly across restart")
		}
		restartLogs = string(logs.Stdout[len(before.Stdout):]) + string(logs.Stderr[len(before.Stderr):])
		if strings.Contains(restartLogs, "already contain data for all dates, skipping update") || strings.Contains(restartLogs, "CSV export updated") {
			return true, nil
		}
		running, err := r.isRunning(r.agent)
		if err == nil && !running {
			err = errors.New("agent stopped")
		}
		return false, err
	})
	if err != nil || !ok {
		os.WriteFile(r.outPath("restart-agent.log"), []byte(restartLogs), 0o644)
		return errors.New("CSV exporter did not finish its restart check")
	}
	restarted := r.outPath("export-after-restart.csv")
	if _, err := r.docker("cp", r.agent+":/models/export.csv", restarted); err != nil {
		return err
	}
	outcome, err := ClassifyCSVRestart(r.outPath("export.csv"), restarted, r.o.Source, r.anchor.Format("2006-01-02"))
	if err != nil {
		return err
	}
	if outcome == CSVIncompleteCurrentDay {
		return r.record(issueRestart, assertionRestart)
	}
	fmt.Println("Native CSV remained unchanged after restart")
	return nil
}

// bingenExport runs the production exporter in the agent image and verifies what it persisted.
func (r *baselineRun) bingenExport() error {
	exporter := r.Name + "-bingen-export"
	args := append([]string{"--tmpfs", "/tmp"}, r.ingestEnv()...)
	args = append(args, "--entrypoint", "/bingen-export", r.imageTag, "--anchor", isoSecond(r.anchor), "--cluster-name", "pilot", "--output", "/bingen-output")
	if err := r.create(exporter, args...); err != nil {
		return err
	}
	if err := r.copyTo(r.tempPath("helper-config"), exporter, "/kubeconfig"); err != nil {
		return err
	}
	if err := copyFile(r.o.BingenExport, r.tempPath("bingen-export"), 0o755); err != nil {
		return err
	}
	if err := os.Chmod(r.tempPath("bingen-export"), 0o755); err != nil {
		return err
	}
	if err := r.copyTo(r.tempPath("bingen-export"), exporter, "/bingen-export"); err != nil {
		return err
	}
	if r.o.Source == "collector" {
		if err := r.copyTo(r.wal+"/Opencost", exporter, "/models/Opencost"); err != nil {
			return err
		}
	}
	_, startErr := r.docker("start", "-a", exporter)
	r.Sh.Try("docker", "cp", exporter+":/bingen-output", r.outPath("bingen-output"))
	if startErr != nil {
		return startErr
	}
	if err := bingen.Verify(r.Output, r.o.BingenInspect); err != nil {
		return err
	}
	if r.scenario != "baseline" {
		return nil
	}
	return r.nativeKubeModel()
}

// nativeKubeModel records the outcome of the native controller check beside the export results.
func (r *baselineRun) nativeKubeModel() (err error) {
	if midnight := r.Now().UTC().Truncate(24 * time.Hour); !midnight.Equal(r.anchor) {
		return errors.New("anchor-bound checks crossed UTC midnight")
	}
	resultPath := r.outPath("bingen-results.json")
	results, err := readObject(resultPath)
	if err != nil {
		return err
	}
	list, _ := results["results"].([]any)
	record := func(status, detail string) {
		results["results"] = append(list, Object{"output": "native-kubemodel", "source": r.o.Source, "status": status, "detail": detail})
	}
	defer func() {
		if werr := writeJSON(resultPath, results); werr != nil && err == nil {
			err = werr
		}
	}()
	if err := r.runNativeCheck(); err != nil {
		record("failed", fmt.Sprintf("%T: %v", err, err))
		return err
	}
	record("passed", "native agent export passed the independent full-model validator for a completed UTC hour")
	return nil
}

func (r *baselineRun) runNativeCheck() error {
	if r.o.NativeReplayAgent == "" {
		return errors.New("native KubeModel check requires the dedicated replay agent")
	}
	image := r.Name + "-native-agent:local"
	if err := copyFile(r.o.NativeReplayAgent, r.contextDir+"/opencost", 0o755); err != nil {
		return err
	}
	if err := os.Chmod(r.contextDir+"/opencost", 0o755); err != nil {
		return err
	}
	if _, err := r.docker("build", "--network", "none", "--tag", image, r.contextDir); err != nil {
		return err
	}
	r.ImageTags = append(r.ImageTags, image)
	scenario, err := readObject(r.outPath("scenario.json"))
	if err != nil {
		return err
	}
	check := bingen.NativeCheck{
		Run:    r.Sh.Run,
		Create: func(name string, args ...string) error { return r.create(name, args...) },
		Track:  r.track,
		Try: func(args ...string) error {
			if result := r.Sh.Try(args...); result.Code != 0 {
				return errors.New(strings.TrimSpace(string(result.Stderr)))
			}
			return nil
		},
		Logs:        func(container string) ([]byte, error) { return []byte(r.logs(container).Output()), nil },
		ClusterName: r.Name, Temporary: r.Temp, Output: r.Output, Images: r.Images, ImageTag: image, Source: r.o.Source,
		StatsHost: r.stats, FixturePath: r.fixture, Decoder: r.o.BingenInspect, Objects: scenario,
		Now: r.Now, Sleep: r.Sleep,
	}
	return check.Exec()
}

const (
	backendWindowGap = 23*time.Hour + 55*time.Minute
	backendCost      = 0.47935
)

// backendError stops Prometheus, requires allocation to answer HTTP 500, then requires the
// same window to recover with the same identity and cost after Prometheus returns.
func (r *baselineRun) backendError() error {
	if err := r.stop(r.prometheus); err != nil {
		return err
	}
	window := quote(isoSecond(r.anchor.Add(-backendWindowGap))+","+isoSecond(r.anchor), ":,-")
	path := "/allocation?window=" + window + "&aggregate=namespace,pod,container"
	failed := r.wgetTry("-T", "90", "-S", "-O", "-", "http://"+r.agent+":9003"+path)
	if err := os.WriteFile(r.outPath("prometheus-backend-error.txt"), []byte(failed.Output()), 0o644); err != nil {
		return err
	}
	if failed.Code == 0 || !strings.Contains(string(failed.Stderr), "HTTP/1.1 500") {
		return errors.New("unavailable Prometheus did not produce an allocation HTTP 500")
	}
	if _, err := r.docker("start", r.prometheus); err != nil {
		return err
	}
	ok, err := r.poll(60*time.Second, time.Second, func() (bool, error) {
		ready := r.wgetTry("-q", "-O", "-", "http://"+r.prometheus+":9090/api/v1/query?query=up")
		var body struct{ Status string }
		return ready.Code == 0 && json.Unmarshal(ready.Stdout, &body) == nil && body.Status == "success", nil
	})
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("Prometheus did not recover after restart")
	}
	if err := r.fetch(path, "prometheus-backend-restored-window.json"); err != nil {
		return err
	}
	if err := checkRecoveredAllocation(r.outPath("prometheus-backend-restored-window.json"), r.podUID, r.container); err != nil {
		return err
	}
	if err := r.fetch("/allocation?window="+r.window()+"&aggregate=namespace,pod,container", "prometheus-backend-restored-allocation.json"); err != nil {
		return err
	}
	req := r.baselineRequest()
	req.Allocation = r.outPath("prometheus-backend-restored-allocation.json")
	if err := r.validate(req); err != nil {
		return err
	}
	fmt.Println("Allocation rejected an unavailable Prometheus and recovered after restart")
	return nil
}

// checkRecoveredAllocation requires exactly the simulated container, at the expected cost.
func checkRecoveredAllocation(path, podUID, container string) error {
	recovered, err := readObject(path)
	if err != nil {
		return err
	}
	key := fmt.Sprintf("default/pod-000000 %s/%s", podUID, container)
	data, _ := recovered["data"].([]any)
	code, _ := recovered["code"].(json.Number)
	if code.String() != "200" || len(data) != 1 {
		return errors.New("allocation did not recover the same window and identity after Prometheus restart")
	}
	set, _ := data[0].(Object)
	if len(set) != 1 || set[key] == nil {
		return errors.New("allocation did not recover the same window and identity after Prometheus restart")
	}
	cost, _ := digAny(set[key], "totalCost").(json.Number)
	value, err := cost.Float64()
	if err != nil || value-backendCost > 1e-6 || backendCost-value > 1e-6 {
		return errors.New("recovered 23-hour-55-minute allocation cost mismatch")
	}
	return nil
}
