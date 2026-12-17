package probe

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/opencost/opencost/tools/regression/internal/bingen"
)

const (
	statsRequest = "url:/api/v1/nodes/node-000000/proxy/stats/summary"
	liveStamp    = "2006-01-02T15:04:05.000000Z"
)

// liveMode is one input the kubelet summary is changed to while a live Collector runs.
type liveMode struct {
	name    string
	seconds int
	extra   string
}

func liveSummary(m liveMode, podUID string) Object {
	return Object{
		"node": Object{"nodeName": NodeName, "cpu": Object{"time": "2026-01-01T00:00:00Z", "usageCoreNanoSeconds": m.seconds * 1000000000},
			"fs": Object{"time": "2026-01-01T00:00:00Z", "capacityBytes": 2000000000}},
		"pods": []any{Object{
			"podRef": Object{"name": "pod-000000", "namespace": "default", "uid": podUID},
			"network": Object{"time": "2026-01-01T00:00:00Z", "interfaces": []any{
				Object{"name": "eth0", "rxBytes": m.seconds * 500, "txBytes": m.seconds * 1000},
				Object{"name": m.extra, "rxBytes": 99999, "txBytes": 99999},
			}},
		}},
	}
}

func (r *baselineRun) observer(name string, args ...string) error {
	r.track(name)
	_, err := r.docker(append([]string{"create", "--name", name, "--network", "none", "-v", r.Temp + ":/fixture",
		"--entrypoint", "/fixture/collector-fixture", r.Images["busybox"]}, args...)...)
	return err
}

// collectorLive sends node CPU and pod network counters through the local kubelet-summary
// path, and requires the production-written WAL to record each input as it changes.
func (r *baselineRun) collectorLive() error {
	for _, m := range []liveMode{{"original", 2, "cni0"}, {"changed", 4, "cni0"}, {"restored", 2, "cni0"}, {"extra-interface", 2, "eth1"}} {
		if err := r.liveRound(m); err != nil {
			return err
		}
	}
	logs := r.logs(r.stats)
	if err := os.WriteFile(r.outPath("collector-live-requests.txt"), []byte(logs.Output()), 0o644); err != nil {
		return err
	}
	if !strings.Contains(logs.Output(), statsRequest) {
		return errors.New("Collector did not request the kubelet summary path")
	}
	return writeJSON(r.outPath("bingen-results.json"), Object{"results": []any{Object{
		"output": "collector-wal", "source": "collector", "status": "failed",
		"detail": "live update checks ran; restore and downstream validation did not complete"}}})
}

func (r *baselineRun) liveRound(m liveMode) error {
	summary := liveSummary(m, r.podUID)
	if err := writeCompact(r.statsFile, summary); err != nil {
		return err
	}
	if err := writeJSON(r.outPath("collector-live-"+m.name+"-summary.json"), summary); err != nil {
		return err
	}
	if err := r.copyTo(r.statsFile, r.stats, "/www/api/v1/nodes/"+NodeName+"/proxy/stats/summary"); err != nil {
		return err
	}
	live := r.Name + "-live-" + m.name
	env := append([]string{"KUBECONFIG=/kubeconfig", "KUBERNETES_PORT=1", "CLUSTER_ID=pilot", "USE_CUSTOM_PROVIDER=true", "CONFIG_PATH=/models",
		"COLLECTOR_DATA_SOURCE_ENABLED=true", "COLLECTOR_SCRAPE_INTERVAL=5s"}, r.nodeStatsEnvList()...)
	env = append(env, "PROMETHEUS_SERVER_ENDPOINT=http://"+r.prometheus+":9090")
	if err := r.create(live, append(append([]string{"--tmpfs", "/tmp"}, envFlags(env)...), r.imageTag)...); err != nil {
		return err
	}
	if err := r.copyTo(r.tempPath("helper-config"), live, "/kubeconfig"); err != nil {
		return err
	}
	started := r.Now().UTC().Format(liveStamp)
	if _, err := r.docker("start", live); err != nil {
		return err
	}
	seconds := fmt.Sprint(m.seconds)
	observer := r.Name + "-observer-" + m.name
	if err := r.observer(observer, "--observe-node-cpu", "/fixture/live-"+m.name+"/Opencost/pilot/collector", "--node-uid", r.nodeUID, "--expected-node-cpu", seconds); err != nil {
		return err
	}
	if err := r.captureLive(m, live, observer, started); err != nil {
		return err
	}
	if m.name == "changed" {
		rejection := r.Name + "-observer-rejection"
		if err := r.observer(rejection, "--observe-node-cpu", "/fixture/live-changed/Opencost/pilot/collector", "--node-uid", r.nodeUID, "--expected-node-cpu", "2"); err != nil {
			return err
		}
		rejected := r.Sh.Try("docker", "start", "-a", rejection)
		if rejected.Code == 0 || !strings.Contains(string(rejected.Stderr), "node CPU counter 2 seconds not found") {
			return errors.New("original Collector counter assertion did not reject changed input")
		}
		if err := os.WriteFile(r.outPath("collector-live-rejection.txt"), []byte(rejected.Output()), 0o644); err != nil {
			return err
		}
	}
	return r.stop(live)
}

// captureLive copies the live agent's WAL until the observer finds the expected counters and,
// outside the extra-interface round, every required update validates.
func (r *baselineRun) captureLive(m liveMode, live, observer, started string) error {
	capture := r.tempPath("live-" + m.name)
	deadline := r.Now().Add(90 * time.Second)
	for {
		if err := os.RemoveAll(capture); err != nil {
			return err
		}
		if err := os.Mkdir(capture, 0o755); err != nil {
			return err
		}
		copied := r.Sh.Try("docker", "cp", live+":/models/Opencost", filepath.Join(capture, "Opencost"))
		if copied.Code == 0 {
			if observed := r.Sh.Try("docker", "start", "-a", observer); observed.Code == 0 {
				done, err := r.checkLive(m, observed, capture, started)
				if err != nil {
					return err
				}
				if done {
					return os.CopyFS(r.outPath("collector-live-"+m.name+"-wal"), os.DirFS(filepath.Join(capture, "Opencost")))
				}
				if !r.Now().Before(deadline) {
					return fmt.Errorf("Collector %s did not persist every required live update", m.name)
				}
				r.Sleep(time.Second)
				continue
			}
		}
		running, err := r.isRunning(live)
		if err != nil {
			return err
		}
		if !running || !r.Now().Before(deadline) {
			return fmt.Errorf("Collector %s agent did not persist the expected live CPU counter", m.name)
		}
		r.Sleep(time.Second)
	}
}

// checkLive validates one captured WAL. It reports false when the WAL is not complete yet.
func (r *baselineRun) checkLive(m liveMode, cpu Result, capture, started string) (bool, error) {
	if err := os.WriteFile(r.outPath("collector-live-"+m.name+".txt"), []byte(cpu.Output()), 0o644); err != nil {
		return false, err
	}
	network := r.Sh.Try("docker", "run", "--rm", "--network", "none", "-v", r.Temp+":/fixture", "--entrypoint", "/fixture/collector-fixture", r.Images["busybox"],
		"--observe-pod-network", "/fixture/live-"+m.name+"/Opencost/pilot/collector", "--pod-uid", r.podUID,
		"--expected-network-receive", fmt.Sprint(m.seconds*500), "--expected-network-transmit", fmt.Sprint(m.seconds*1000))
	if m.name == "extra-interface" {
		if network.Code == 0 || !strings.Contains(string(network.Stderr), "counter 99999") {
			return false, errors.New("additional network interface was not detected by the Collector WAL observer")
		}
	} else if network.Code != 0 {
		return false, fmt.Errorf("Collector %s pod network observation failed: %s", m.name, network.Stderr)
	}
	if err := os.WriteFile(r.outPath("collector-live-"+m.name+"-network.txt"), []byte(network.Output()), 0o644); err != nil {
		return false, err
	}
	if m.name == "extra-interface" {
		return true, nil
	}
	pricing, err := readPlain(filepath.Join(r.contextDir, "default.json"))
	if err != nil {
		return false, err
	}
	fixture, err := readPlain(r.fixture)
	if err != nil {
		return false, err
	}
	summary, err := normalized(liveSummary(m, r.podUID))
	if err != nil {
		return false, err
	}
	now := r.Now().UTC().Format(liveStamp)
	records, err := bingen.ValidateWALStore(filepath.Join(capture, "Opencost/pilot/collector"), r.o.BingenInspect, r.liveObjects, summary, fixture, pricing, started, now)
	var incomplete *bingen.IncompleteWALError
	if errors.As(err, &incomplete) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	decoded := r.outPath("collector-live-" + m.name + "-decoded")
	if err := os.Mkdir(decoded, 0o755); err != nil {
		return false, err
	}
	for _, file := range records {
		stem := strings.TrimSuffix(filepath.Base(file.Path), filepath.Ext(file.Path))
		if err := writeJSON(filepath.Join(decoded, stem+".json"), file.Record); err != nil {
			return false, err
		}
	}
	if m.name == "original" {
		first := records[0]
		validator := func(values map[string]bingen.Object) error {
			_, err := bingen.ValidateUpdateSet(values["collector-wal"], first.Expected, started, now, true)
			return err
		}
		if err := bingen.CheckControls(r.o.BingenInspect, "collector-wal", first.Path, map[string]bingen.Object{"collector-wal": first.Record}, validator, " value:", r.outPath("bingen-controls", "collector-wal")); err != nil {
			return false, err
		}
	}
	return true, nil
}

func readPlain(path string) (Object, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var value Object
	return value, json.Unmarshal(data, &value)
}

// restoreLiveWAL starts agents that have no Kubernetes pod, one with an empty WAL and one
// with the captured WAL, and requires only the captured one to return the pod's allocation.
func (r *baselineRun) restoreLiveWAL() error {
	original := r.outPath("collector-live-original-wal")
	walFiles, err := filepath.Glob(filepath.Join(original, "pilot/collector/*.bingen"))
	if err != nil {
		return err
	}
	if len(walFiles) == 0 {
		return errors.New("live WAL restoration requires captured records")
	}
	sort.Strings(walFiles)
	stamp := func(path string) (time.Time, error) {
		return time.ParseInLocation("20060102150405", strings.TrimSuffix(filepath.Base(path), ".bingen"), time.UTC)
	}
	first, err := stamp(walFiles[0])
	if err != nil {
		return err
	}
	last, err := stamp(walFiles[len(walFiles)-1])
	if err != nil {
		return err
	}
	start := first.Truncate(10 * time.Minute)
	window := quote(isoSecond(start)+","+isoSecond(last.Add(time.Second)), ":,-")
	if _, err := r.Sh.Run("docker", "exec", r.Client, "/kubectl", "--kubeconfig", "/kubeconfig", "--request-timeout=3s", "delete", "pod", "pod-000000", "--wait=true", "--timeout=60s"); err != nil {
		return err
	}
	key := fmt.Sprintf("default/pod-000000 %s/%s", r.podUID, r.container)
	for _, mode := range []string{"empty", "restored"} {
		count := 0
		if mode == "restored" {
			count = len(walFiles)
		}
		if err := r.restoredAgent(mode, original, window, key, count); err != nil {
			return err
		}
	}
	return writeJSON(r.outPath("bingen-results.json"), Object{"results": []any{Object{
		"output": "collector-wal", "source": "collector", "status": "passed",
		"detail": "live updates, corruption controls and restored agent allocation checked"}}})
}

func (r *baselineRun) restoredAgent(mode, original, window, key string, count int) error {
	name := r.Name + "-wal-" + mode
	env := append([]string{"KUBECONFIG=/kubeconfig", "KUBERNETES_PORT=1", "INGEST_POD_UID=true", "CLUSTER_ID=pilot", "USE_CUSTOM_PROVIDER=true", "CONFIG_PATH=/models",
		"COLLECTOR_DATA_SOURCE_ENABLED=true", "COLLECTOR_SCRAPE_INTERVAL=24h"}, r.nodeStatsEnvList()...)
	env = append(env, "PROMETHEUS_SERVER_ENDPOINT=http://"+r.prometheus+":9090")
	if err := r.create(name, append(append([]string{"--tmpfs", "/tmp"}, envFlags(env)...), r.imageTag)...); err != nil {
		return err
	}
	if err := r.copyTo(r.tempPath("helper-config"), name, "/kubeconfig"); err != nil {
		return err
	}
	if mode == "restored" {
		if err := r.copyTo(original, name, "/models/Opencost"); err != nil {
			return err
		}
	}
	if _, err := r.docker("start", name); err != nil {
		return err
	}
	ok, err := r.poll(120*time.Second, time.Second, func() (bool, error) {
		if r.wgetTry("-q", "-O", "/dev/null", "http://"+name+":9003/metrics").Code == 0 {
			return true, nil
		}
		running, err := r.isRunning(name)
		if err == nil && !running {
			err = errAgentDown
		}
		return false, err
	})
	if err != nil && !errors.Is(err, errAgentDown) {
		return err
	}
	if !ok {
		return fmt.Errorf("%s live-WAL agent did not become ready", mode)
	}
	logs := r.logs(name).Output()
	if err := os.WriteFile(r.outPath("collector-live-agent-"+mode+".log"), []byte(logs), 0o644); err != nil {
		return err
	}
	if !strings.Contains(logs, fmt.Sprintf("restoring %d wal files", count)) {
		return fmt.Errorf("%s agent did not report restoring %d live WAL files", mode, count)
	}
	response, err := r.wget("-q", "-O", "-", "http://"+name+":9003/allocation?window="+window+"&aggregate=namespace,pod,container")
	if err != nil {
		return err
	}
	if err := os.WriteFile(r.outPath("collector-live-agent-"+mode+"-allocation.json"), response, 0o644); err != nil {
		return err
	}
	if err := CheckRestoredAllocation(mode, response, key, r.inputs.ContainerCPURequestCores.Float()); err != nil {
		return err
	}
	return r.stop(name)
}

// CheckRestoredAllocation requires an agent restored from an empty WAL to lack the captured
// container, and one restored from the captured WAL to hold exactly it with its CPU request.
func CheckRestoredAllocation(mode string, response []byte, key string, cpuRequest float64) error {
	var data struct {
		Code int
		Data []map[string]struct {
			CPURequest *float64 `json:"cpuCoreRequestAverage"`
		}
	}
	if err := json.Unmarshal(response, &data); err != nil || data.Code != 200 || len(data.Data) != 1 {
		return fmt.Errorf("%s agent returned an invalid restored allocation response", mode)
	}
	allocations := data.Data[0]
	if mode == "empty" {
		if _, found := allocations[key]; found {
			return errors.New("empty-WAL agent unexpectedly returned the captured pod")
		}
		return nil
	}
	if _, found := allocations[key]; !found || len(allocations) != 1 {
		keys := make([]string, 0, len(allocations))
		for name := range allocations {
			keys = append(keys, name)
		}
		sort.Strings(keys)
		return fmt.Errorf("restored live allocation identities: expected %q, got %q", key, keys)
	}
	value := allocations[key].CPURequest
	if value == nil {
		return fmt.Errorf("restored live CPU request: expected %v, got <nil>", cpuRequest)
	}
	if math.Abs(*value-cpuRequest) > 1e-6 {
		return fmt.Errorf("restored live CPU request: expected %v, got %v", cpuRequest, *value)
	}
	return nil
}
