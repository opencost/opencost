package probe

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/opencost/opencost/tools/regression/internal/replay"
	"github.com/opencost/opencost/tools/regression/internal/validate"
)

// csvHeader is the native export's columns before the optional label columns, so that a seeded
// export parses the way the agent's own does.
var csvHeader = []string{
	"Date", "Namespace", "Cluster", "ControllerKind", "ControllerName", "Pod", "Container",
	"CPUCoreUsageAverage", "CPUCoreRequestAverage", "RAMBytesUsageAverage", "RAMBytesRequestAverage",
	"NetworkReceiveBytes", "NetworkTransferBytes", "GPUs", "PVBytes", "CPUCost", "RAMCost",
	"NetworkCost", "PVCost", "GPUCost", "TotalCost",
}

// worldExtras are the fixture keys only the probe reads.
type worldExtras struct {
	SeededCSV *struct {
		DateHoursBeforeT float64     `json:"date_hours_before_T"`
		TotalCost        json.Number `json:"total_cost"`
		Pod              string      `json:"pod"`
	} `json:"seeded_csv"`
	Agents  []agentVariant    `json:"agents"`
	Queries map[string]string `json:"queries"`
}

type agentVariant struct {
	Label string            `json:"label"`
	Env   map[string]string `json:"env"`
}

// SeedRow is the one-row export a seeded-CSV world starts from: a completed day of a pod that
// no longer exists, so a correct exporter keeps it untouched.
func SeedRow(day, pod, totalCost string) map[string]string {
	row := map[string]string{}
	for _, name := range csvHeader {
		row[name] = "0"
	}
	row["Date"], row["Namespace"], row["Cluster"], row["Pod"], row["Container"], row["TotalCost"] = day, "default", "pilot", pod, "container-0", totalCost
	return row
}

type worldRun struct {
	*Session
	o        Options
	anchor   time.Time
	scenario string
	fixture  string
	world    *replay.World
	extras   worldExtras
	resolved *replay.Resolved
	observed replay.Observed
	phases   map[string]string
}

func (s *Session) exerciseWorld(o Options, anchor time.Time) error {
	w := &worldRun{Session: s, o: o, anchor: anchor, scenario: o.Scenario, fixture: filepath.Join(s.Root, o.Scenario+".json"), phases: map[string]string{}}
	var err error
	if w.world, err = replay.LoadWorld(w.fixture); err != nil {
		return err
	}
	data, err := os.ReadFile(w.fixture)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, &w.extras); err != nil {
		return err
	}
	if len(w.world.Clusters) > 0 && o.Source != "prometheus" {
		return errors.New("a multi-cluster world needs the Prometheus source; the Collector stores one cluster")
	}
	for _, step := range []func() error{w.createObjects, w.resolve, w.startPrometheus} {
		if err := step(); err != nil {
			return err
		}
	}
	prometheus := w.Name + "-prometheus"
	if _, err := w.buildAgentImage(o.AgentBinary, w.Name+"-agent:local"); err != nil {
		return err
	}
	agents, err := w.startAgents(prometheus)
	if err != nil {
		return err
	}
	if err := w.collect(agents); err != nil {
		return err
	}
	message, err := validate.ValidateWorld(validate.WorldRequest{
		World: w.outPath("world.json"), Fixture: w.fixture, ResultDir: w.Output, Anchor: anchor, Source: o.Source,
		KnownDefects: w.outPath("expected-failures.jsonl"),
	}, validate.RecordDefect(w.outPath("expected-failures.jsonl")))
	if err == nil {
		fmt.Println(message)
	}
	return err
}

// createObjects applies the world's namespaces, storage, pods and workloads and records the
// identities the cluster gave them.
func (w *worldRun) createObjects() error {
	world := w.world
	if gpu := world.Inputs.GPUCount; gpu != nil && gpu.Int64() != 0 {
		if err := w.patchNodeStatus(map[string]string{"nvidia.com/gpu": gpu.String()}); err != nil {
			return err
		}
	}
	manifests := replay.KubernetesManifests(world)
	if len(manifests.Namespaces) > 0 {
		if err := w.applyList("namespaces", manifests.Namespaces); err != nil {
			return err
		}
	}
	if len(manifests.Volumes) > 0 {
		if err := w.applyList("storage", append(append([]Object{}, asObjects(manifests.Volumes)...), asObjects(manifests.Claims)...)); err != nil {
			return err
		}
	}
	// The service-account controller may not have created `default` yet; pods are refused without it.
	used := map[string]bool{"default": true}
	for _, namespace := range manifests.Namespaces {
		used[dig(namespace, "metadata", "name")] = true
	}
	var accounts []Object
	for _, name := range sortedKeys(used) {
		accounts = append(accounts, Object{"apiVersion": "v1", "kind": "ServiceAccount", "metadata": Object{"name": "default", "namespace": name}})
	}
	if err := w.applyListToleratingRace("service-accounts", accounts); err != nil {
		return err
	}
	for _, pod := range world.Objects.Pods {
		if err := w.createPod(pod); err != nil {
			return err
		}
	}
	for _, workload := range world.Objects.Workloads {
		if err := w.createWorkload(workload); err != nil {
			return err
		}
	}
	return w.readIdentities()
}

func asObjects(items []map[string]any) []Object {
	out := make([]Object, len(items))
	for i, item := range items {
		out[i] = item
	}
	return out
}

func sortedKeys(set map[string]bool) []string {
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func (w *worldRun) waitReady(namespace, name string) error {
	_, err := w.kubectl("wait", "--for=condition=Ready", "pod/"+name, "-n", namespace, "--timeout=60s")
	return err
}

func (w *worldRun) waitFor(description string, check func() (bool, error)) error {
	ok, err := w.poll(90*time.Second, time.Second, check)
	if err == nil && !ok {
		err = fmt.Errorf("timed out waiting for %s", description)
	}
	return err
}

func (w *worldRun) createPod(spec replay.Pod) error {
	incarnations := spec.Incarnations
	if len(incarnations) == 0 {
		incarnations = []replay.Incarnation{{ID: "only", Active: spec.Active}}
	}
	for position, incarnation := range incarnations {
		if err := w.applyList("pod-"+spec.Name+"-"+incarnation.ID, []Object{replay.PodManifest(spec, spec.Name, nil)}); err != nil {
			return err
		}
		if err := w.waitReady(spec.Namespace, spec.Name); err != nil {
			return err
		}
		pod, err := w.readResource("pod", spec.Name, "-n", spec.Namespace)
		if err != nil {
			return err
		}
		endState := "replaced"
		if position == len(incarnations)-1 {
			if endState = spec.EndState; endState == "" {
				endState = "running"
			}
		}
		if endState == "succeeded" {
			if _, err := w.kubectl("patch", "pod", spec.Name, "-n", spec.Namespace, "--subresource=status", "--type=merge", "-p", `{"status":{"phase":"Succeeded"}}`); err != nil {
				return err
			}
		}
		if endState == "deleted" || endState == "replaced" {
			if _, err := w.kubectl("delete", "pod", spec.Name, "-n", spec.Namespace, "--grace-period=0", "--force", "--wait=true"); err != nil {
				return err
			}
		}
		phase := dig(pod, "status", "phase")
		if endState == "succeeded" {
			err := w.waitFor("the pod to report Succeeded", func() (bool, error) {
				current, err := w.readResource("pod", spec.Name, "-n", spec.Namespace)
				return err == nil && dig(current, "status", "phase") == "Succeeded", err
			})
			if err != nil {
				return err
			}
			phase = "Succeeded"
		}
		uid := dig(pod, "metadata", "uid")
		w.observed.Pods = append(w.observed.Pods, replay.ObservedPod{
			Spec: spec.Name, Namespace: spec.Namespace, Name: spec.Name, UID: uid,
			Active: []int64{incarnation.Active[0], incarnation.Active[1]}, KubeState: endState,
		})
		w.phases[uid] = phase
	}
	return nil
}

func (w *worldRun) workloadPods(namespace, selector string, enough func(count int) bool) ([]any, error) {
	var items []any
	err := w.waitFor("workload pods", func() (bool, error) {
		list, err := w.readResource("pods", "-n", namespace, "-l", selector)
		if err != nil {
			return false, err
		}
		items, _ = list["items"].([]any)
		return enough(len(items)), nil
	})
	return items, err
}

func (w *worldRun) createWorkload(workload replay.Workload) error {
	namespace := workload.Namespace
	selector := "regression/workload=" + workload.Name
	var owner replay.Owner
	var pods []any
	if workload.Kind == "Deployment" {
		manifests, err := replay.WorkloadManifests(workload, nil)
		if err != nil {
			return err
		}
		if err := w.applyList("workload-"+workload.Name, manifests); err != nil {
			return err
		}
		if _, err := w.workloadPods(namespace, selector, func(n int) bool { return n == workload.Replicas }); err != nil {
			return err
		}
		list, err := w.readResource("pods", "-n", namespace, "-l", selector)
		if err != nil {
			return err
		}
		pods, _ = list["items"].([]any)
		for _, pod := range pods {
			if err := w.waitReady(namespace, dig(pod, "metadata", "name")); err != nil {
				return err
			}
		}
		if list, err = w.readResource("pods", "-n", namespace, "-l", selector); err != nil {
			return err
		}
		pods, _ = list["items"].([]any)
		replicaSets := map[string]bool{}
		for _, pod := range pods {
			references, _ := digAny(pod, "metadata", "ownerReferences").([]any)
			for _, reference := range references {
				replicaSets[dig(reference, "name")] = true
			}
		}
		if len(replicaSets) != 1 {
			return fmt.Errorf("expected one ReplicaSet, saw %v", sortedKeys(replicaSets))
		}
		replicaSet, err := w.readResource("replicaset", sortedKeys(replicaSets)[0], "-n", namespace)
		if err != nil {
			return err
		}
		references, _ := digAny(replicaSet, "metadata", "ownerReferences").([]any)
		if len(references) == 0 {
			return errors.New("ReplicaSet has no owner")
		}
		deployment, err := w.readResource("deployment", workload.Name, "-n", namespace)
		if err != nil {
			return err
		}
		matchLabels := map[string]string{}
		if labels, ok := digAny(deployment, "spec", "selector", "matchLabels").(Object); ok {
			for key, value := range labels {
				matchLabels[key], _ = value.(string)
			}
		}
		w.observed.Deployments = append(w.observed.Deployments, replay.Deployment{Name: workload.Name, Namespace: namespace, UID: dig(deployment, "metadata", "uid"), MatchLabels: matchLabels})
		w.observed.ReplicaSets = append(w.observed.ReplicaSets, replay.ReplicaSet{
			Name: dig(replicaSet, "metadata", "name"), Namespace: namespace, UID: dig(replicaSet, "metadata", "uid"),
			Owner: &replay.Owner{Kind: dig(references[0], "kind"), Name: dig(references[0], "name"), UID: dig(references[0], "uid")},
		})
		owner = replay.Owner{Kind: "ReplicaSet", Name: dig(replicaSet, "metadata", "name"), UID: dig(replicaSet, "metadata", "uid")}
	} else {
		cron, err := replay.WorkloadManifests(workload, nil)
		if err != nil {
			return err
		}
		if err := w.applyList("workload-"+workload.Name+"-cronjob", cron[:1]); err != nil {
			return err
		}
		cronjob, err := w.readResource("cronjob", workload.Name, "-n", namespace)
		if err != nil {
			return err
		}
		withOwner, err := replay.WorkloadManifests(workload, map[string]string{"cronjob": dig(cronjob, "metadata", "uid")})
		if err != nil {
			return err
		}
		if err := w.applyList("workload-"+workload.Name+"-job", withOwner[1:]); err != nil {
			return err
		}
		if pods, err = w.workloadPods(namespace, selector, func(n int) bool { return n > 0 }); err != nil {
			return err
		}
		job, err := w.readResource("job", workload.Job, "-n", namespace)
		if err != nil {
			return err
		}
		owner = replay.Owner{Kind: "Job", Name: workload.Job, UID: dig(job, "metadata", "uid")}
	}
	for _, pod := range pods {
		o := owner
		w.observed.Pods = append(w.observed.Pods, replay.ObservedPod{
			Workload: workload.Name, Namespace: namespace, Name: dig(pod, "metadata", "name"), UID: dig(pod, "metadata", "uid"),
			Active: []int64{workload.Template.Active[0], workload.Template.Active[1]}, Owner: &o, KubeState: "running",
			Labels: map[string]string{"regression/workload": workload.Name},
		})
	}
	return nil
}

func (w *worldRun) readIdentities() error {
	node, err := w.readResource("node", NodeName)
	if err != nil {
		return err
	}
	w.observed.NodeUID = dig(node, "metadata", "uid")
	names := map[string]bool{"default": true}
	for _, pod := range w.observed.Pods {
		names[pod.Namespace] = true
	}
	for _, volume := range w.world.Objects.Volumes {
		names[volume.Namespace] = true
	}
	w.observed.Namespaces = map[string]string{}
	for name := range names {
		namespace, err := w.readResource("namespace", name)
		if err != nil {
			return err
		}
		w.observed.Namespaces[name] = dig(namespace, "metadata", "uid")
	}
	w.observed.Volumes = map[string]replay.ObservedVolume{}
	for _, volume := range w.world.Objects.Volumes {
		pv, err := w.readResource("pv", volume.PV)
		if err != nil {
			return err
		}
		observed := replay.ObservedVolume{UID: dig(pv, "metadata", "uid")}
		if volume.PVC != "" {
			pvc, err := w.readResource("pvc", volume.PVC, "-n", volume.Namespace)
			if err != nil {
				return err
			}
			observed.PVCUID = dig(pvc, "metadata", "uid")
		}
		w.observed.Volumes[volume.PV] = observed
	}
	return nil
}

// resolve combines the fixture with the observed identities and records the world, the
// cluster state it came from, and the scenario manifest.
func (w *worldRun) resolve() error {
	var err error
	if w.resolved, err = replay.Resolve(w.world, w.observed); err != nil {
		return err
	}
	if err := writeJSON(w.outPath("world.json"), w.resolved); err != nil {
		return err
	}
	type recordedPod struct {
		replay.ObservedPod
		PhaseAtEnd string `json:"phase_at_end,omitempty"`
	}
	state := struct {
		replay.Observed
		Pods []recordedPod `json:"pods"`
	}{Observed: w.observed}
	for _, pod := range w.observed.Pods {
		state.Pods = append(state.Pods, recordedPod{pod, w.phases[pod.UID]})
	}
	if err := writeJSON(w.outPath("world-kubernetes-state.json"), Object{"observed": state}); err != nil {
		return err
	}
	if err := copyFile(w.fixture, w.outPath("fixture.json"), 0o644); err != nil {
		return err
	}
	agentSHA, err := fileSHA256(w.o.AgentBinary)
	if err != nil {
		return err
	}
	fixtureSHA, err := fileSHA256(w.fixture)
	if err != nil {
		return err
	}
	if err := writeJSON(w.outPath("scenario.json"), Object{"anchor": isoSecond(w.anchor), "source": w.o.Source, "scenario": w.scenario,
		"agentSha256": agentSHA, "fixtureSha256": fixtureSHA, "telemetry": "simulated historical raw and derived series"}); err != nil {
		return err
	}
	return copyFile(filepath.Join(w.Root, "versions.json"), w.outPath("versions.json"), 0o644)
}

func (w *worldRun) startPrometheus() error {
	replayPath := w.tempPath("replay.om")
	file, err := os.Create(replayPath)
	if err != nil {
		return err
	}
	if err := replay.EmitOpenMetrics(file, w.resolved, w.anchor.Unix()); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := copyFile(replayPath, w.outPath("replay.om"), 0o644); err != nil {
		return err
	}
	if err := w.importTSDB(replayPath, w.Name+"-promtool"); err != nil {
		return err
	}
	prometheus := w.Name + "-prometheus"
	if err := w.launchPrometheus(prometheus, "96h"); err != nil {
		return err
	}
	readiness := isoSecond(w.anchor.Add(-5 * time.Minute))
	ok, err := w.poll(60*time.Second, time.Second, func() (bool, error) {
		result := w.wgetTry("-q", "-O", "-", "http://"+prometheus+":9090/api/v1/query?query=kube_node_status_capacity_cpu_cores&time="+readiness)
		var body struct {
			Data struct{ Result []json.RawMessage }
		}
		return result.Code == 0 && json.Unmarshal(result.Stdout, &body) == nil && len(body.Data.Result) == len(w.resolved.Clusters), nil
	})
	if err == nil && !ok {
		err = errors.New("Prometheus did not serve the replayed node series")
	}
	return err
}

type runningAgent struct {
	variant agentVariant
	name    string
}

func (w *worldRun) startAgents(prometheus string) ([]runningAgent, error) {
	image := w.Name + "-agent:local"
	collector := w.o.Source == "collector"
	var collectorEnv []string
	var wal string
	if collector {
		wal = w.tempPath("wal")
		if err := os.Mkdir(wal, 0o755); err != nil {
			return nil, err
		}
		if err := copyFile(w.o.CollectorFixture, w.tempPath("collector-fixture"), 0o755); err != nil {
			return nil, err
		}
		if err := os.Chmod(w.tempPath("collector-fixture"), 0o755); err != nil {
			return nil, err
		}
		if err := copyFile(w.outPath("world.json"), w.tempPath("collector-world.json"), 0o644); err != nil {
			return nil, err
		}
		generator := w.Name + "-collector-fixture"
		w.track(generator)
		if _, err := w.docker("create", "--name", generator, "--network", "none", "-v", w.Temp+":/fixture", "--entrypoint", "/fixture/collector-fixture", w.Images["busybox"],
			"--anchor", isoSecond(w.anchor), "--output", "/fixture/wal", "--world", "/fixture/collector-world.json"); err != nil {
			return nil, err
		}
		if _, err := w.docker("start", "-a", generator); err != nil {
			return nil, err
		}
		stats, _, err := w.startStatsServer(idleSummary(2))
		if err != nil {
			return nil, err
		}
		collectorEnv = []string{"-e", "NODESTATS_INSECURE=true", "-e", "NODESTATS_FORCE_KUBE_PROXY=true", "-e", "NODESTATS_LOCAL_PROXY=http://" + stats + ":" + statsPort}
	}
	seedFile, err := w.seedCSV()
	if err != nil {
		return nil, err
	}
	resolution := "300"
	if r := w.world.Inputs.ResolutionSeconds; r != nil {
		resolution = r.String()
	}
	base := append(envFlags([]string{"KUBECONFIG=/kubeconfig", "KUBERNETES_PORT=1", "INGEST_POD_UID=true", "PROMETHEUS_QUERY_RESOLUTION_SECONDS=" + resolution,
		"CLUSTER_ID=pilot", "USE_CUSTOM_PROVIDER=true", "CONFIG_PATH=/models", fmt.Sprintf("COLLECTOR_DATA_SOURCE_ENABLED=%t", collector),
		"PROMETHEUS_SERVER_ENDPOINT=http://" + prometheus + ":9090"}), collectorEnv...)
	variants := w.extras.Agents
	if len(variants) == 0 {
		variants = []agentVariant{{Label: "primary"}}
	}
	var agents []runningAgent
	for _, variant := range variants {
		name := w.Name + "-agent-" + variant.Label
		var extra []string
		keys := make([]string, 0, len(variant.Env))
		for key := range variant.Env {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			extra = append(extra, "-e", key+"="+variant.Env[key])
		}
		seeded := seedFile != "" && variant.Label == "primary"
		if seeded {
			extra = append(extra, "-e", "EXPORT_CSV_FILE=/models/export.csv")
		}
		if err := w.create(name, append(append(append([]string{"--tmpfs", "/tmp"}, base...), extra...), image)...); err != nil {
			return nil, err
		}
		if err := w.copyTo(w.tempPath("helper-config"), name, "/kubeconfig"); err != nil {
			return nil, err
		}
		if collector {
			if err := w.copyTo(filepath.Join(wal, "Opencost"), name, "/models/Opencost"); err != nil {
				return nil, err
			}
		}
		if seeded {
			if err := w.copyTo(seedFile, name, "/models/export.csv"); err != nil {
				return nil, err
			}
		}
		if _, err := w.docker("start", name); err != nil {
			return nil, err
		}
		agents = append(agents, runningAgent{variant, name})
	}
	return agents, nil
}

// seedCSV writes the export a world with seeded_csv starts from, or returns "".
func (w *worldRun) seedCSV() (string, error) {
	seeded := w.extras.SeededCSV
	if seeded == nil {
		return "", nil
	}
	hours := time.Duration(seeded.DateHoursBeforeT * float64(time.Hour))
	row := SeedRow(w.anchor.Add(-hours).Format("2006-01-02"), seeded.Pod, seeded.TotalCost.String())
	path := w.tempPath("seed.csv")
	if err := writeCSV(path, csvHeader, []map[string]string{row}); err != nil {
		return "", err
	}
	return path, copyFile(path, w.outPath("seed.csv"), 0o644)
}

// collect saves each agent's allocation, asset and metric responses, and its exported CSV
// when the world seeded one.
func (w *worldRun) collect(agents []runningAgent) error {
	window := quote(isoSecond(w.anchor.Add(-24*time.Hour))+","+isoSecond(w.anchor), ":,-")
	queries := map[string]string{"allocation": "aggregate=namespace,pod,container"}
	for label, query := range w.extras.Queries {
		queries[label] = query
	}
	for _, agent := range agents {
		if err := w.collectAgent(agent, window, queries); err != nil {
			return err
		}
	}
	return nil
}

func (w *worldRun) collectAgent(agent runningAgent, window string, queries map[string]string) error {
	label, name := agent.variant.Label, agent.name
	ok, err := w.poll(120*time.Second, time.Second, func() (bool, error) {
		if w.wgetTry("-q", "-O", "/dev/null", "http://"+name+":9003/metrics").Code == 0 {
			return true, nil
		}
		running, err := w.isRunning(name)
		if err == nil && !running {
			err = errAgentDown
		}
		return false, err
	})
	if err != nil && !errors.Is(err, errAgentDown) {
		return err
	}
	if !ok {
		os.WriteFile(w.outPath(label+"-agent.log"), w.logs(name).Stderr, 0o644)
		return fmt.Errorf("agent %s did not become ready", label)
	}
	directory := w.outPath(label)
	if err := os.Mkdir(directory, 0o755); err != nil {
		return err
	}
	fetch := func(path, destination string) error {
		data, err := w.wget("-q", "-O", "-", "http://"+name+":9003"+path)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(directory, destination), data, 0o644)
	}
	for query, extra := range queries {
		if err := fetch("/allocation?window="+window+"&"+extra, query+".json"); err != nil {
			return err
		}
	}
	if err := fetch("/assets?window="+window, "assets.json"); err != nil {
		return err
	}
	if err := fetch("/metrics", "metrics.json"); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(directory, "agent.log"), w.logs(name).Stderr, 0o644); err != nil {
		return err
	}
	if w.extras.SeededCSV == nil || label != "primary" {
		return nil
	}
	ok, err = w.poll(90*time.Second, 2*time.Second, func() (bool, error) {
		copied := w.Sh.Try("docker", "cp", name+":/models/export.csv", filepath.Join(directory, "export.csv"))
		return copied.Code == 0 && containsText(w.logs(name).Output(), "CSV export updated"), nil
	})
	if err == nil && !ok {
		err = errors.New("the CSV exporter did not report an update")
	}
	return err
}
