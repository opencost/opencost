package probe

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/opencost/opencost/tools/regression/internal/matrix"
	"github.com/opencost/opencost/tools/regression/internal/replay"
	"github.com/opencost/opencost/tools/regression/internal/validate"
)

const podTemplate = `apiVersion: v1
kind: ServiceAccount
metadata:
  name: default
  namespace: default
---
apiVersion: v1
kind: Pod
metadata:
  name: pod-000000
  namespace: default
  labels: %s
spec:
  nodeName: node-000000
  containers:
  - name: container-0
    image: registry.k8s.io/pause:3.10
    resources:
      requests:
        cpu: "%s"
        memory: "%s"
`

const unusedPodUID = "00000000-0000-0000-0000-000000000001"

// agentDockerfile wraps the checked-out Linux agent with the default custom pricing.
const agentDockerfile = "FROM scratch\nCOPY opencost /opencost\nCOPY default.json /models/default.json\nENTRYPOINT [\"/opencost\"]\n"

var labelUnsafe = regexp.MustCompile(`[^a-zA-Z0-9_]`)

// baselineRun is the state of one baseline-style scenario in a cluster.
type baselineRun struct {
	*Session
	o        Options
	anchor   time.Time
	scenario string

	fixture     string
	inputs      replay.Inputs
	csvMode     string
	csvOff      bool
	podPhase    string
	node, pod   Object
	liveObjects Object
	namespace   Object
	nodeUID     string
	podUID      string
	nsUID       string
	clusterUID  string
	pvUID       string
	pvcUID      string
	container   string

	prometheus string
	agent      string
	imageTag   string
	contextDir string
	extraEnv   []string
	wal        string
	stats      string
	statsFile  string
	validator  validate.BaselineRequest
	record     validate.Defect
}

func (s *Session) runScenario(o Options) error {
	anchor, err := replay.ParseAnchor(o.Anchor)
	if err != nil {
		return err
	}
	if contains(matrix.WorldScenarios, o.Scenario) {
		return s.exerciseWorld(o, anchor)
	}
	r := &baselineRun{Session: s, o: o, anchor: anchor, scenario: o.Scenario}
	return r.exercise()
}

func (r *baselineRun) exercise() error {
	o := r.o
	r.csvOff = r.scenario == "csv-disabled"
	r.csvMode = "none"
	switch r.scenario {
	case "csv-none":
		r.csvMode = "none"
	case "csv-all":
		r.csvMode = "all"
	case "csv-list":
		r.csvMode = "list"
	default:
		if o.CSVLabels {
			r.csvMode = "both"
		}
	}
	if r.scenario == "collector-acquisition" && o.Source != "collector" {
		return errors.New("Collector acquisition requires the Collector source")
	}
	if r.scenario == "prometheus-backend-error" && o.Source != "prometheus" {
		return errors.New("Prometheus backend error requires the Prometheus source")
	}
	r.fixture = filepath.Join(r.Root, r.scenario+".json")
	if r.scenario == "baseline" || contains(matrix.BaselineFixtureScenarios, r.scenario) || contains(matrix.SingleSourceScenarios, r.scenario) {
		r.fixture = filepath.Join(r.Root, "baseline.json")
	}
	fixture, err := replay.LoadFixture(r.fixture)
	if err != nil {
		return err
	}
	r.inputs = fixture.Inputs
	if r.inputs.ContainerCPURequestCores == nil || r.inputs.ContainerMemoryRequestBytes == nil || r.inputs.NodeCPUCores == nil {
		return fmt.Errorf("%s lacks the node or container request inputs", filepath.Base(r.fixture))
	}
	r.record = validate.RecordDefect(r.outPath("expected-failures.jsonl"))
	steps := []func() error{
		r.prepareCluster, r.readObjects, r.writeBingenFixture, r.writeReplay, r.startPrometheus, r.buildAgentImage,
		r.startAgent, r.fetchQueries,
	}
	for _, step := range steps {
		if err := step(); err != nil {
			return err
		}
	}
	for _, scenario := range []struct {
		name string
		run  func() error
	}{
		{"time-windows", r.checkTimeWindows}, {"collector-acquisition", r.collectorLive}, {"spot-price", r.spotPrice},
		{"csv-gpu", r.csvGPU}, {"csv-provider", r.csvProvider}, {"price-double", r.priceDouble},
		{"pricing-fallback", r.pricingFallback}, {"pricing-reload", r.pricingReload},
	} {
		if r.scenario == scenario.name {
			if err := scenario.run(); err != nil {
				return err
			}
		}
	}
	if r.podPhase != "" {
		return r.noWorkload()
	}
	if err := r.nativeCSV(); err != nil {
		return err
	}
	if err := r.validateBaseline(); err != nil {
		return err
	}
	if o.RestartCheck && !r.csvOff {
		if err := r.restartCheck(); err != nil {
			return err
		}
	}
	if o.BingenExport != "" {
		if err := r.bingenExport(); err != nil {
			return err
		}
	}
	if r.scenario == "prometheus-backend-error" {
		if err := r.backendError(); err != nil {
			return err
		}
	}
	if r.scenario == "collector-acquisition" {
		return r.restoreLiveWAL()
	}
	return nil
}

func sortedPairs(labels map[string]string) []string {
	pairs := make([]string, 0, len(labels))
	for key, value := range labels {
		pairs = append(pairs, key+"="+value)
	}
	sort.Strings(pairs)
	return pairs
}

// prepareCluster labels the node and namespace, adds GPU capacity and storage, and creates the pod.
func (r *baselineRun) prepareCluster() error {
	for _, target := range []struct {
		kind, name string
		labels     map[string]string
	}{{"namespace", "default", r.inputs.NamespaceLabels}, {"node", NodeName, r.inputs.NodeLabels}} {
		if len(target.labels) > 0 {
			args := append([]string{"label", target.kind, target.name}, sortedPairs(target.labels)...)
			if _, err := r.kubectl(append(args, "--overwrite")...); err != nil {
				return err
			}
		}
	}
	gpu, volume := r.inputs.GPU, r.inputs.Volume
	if gpu != nil {
		resources := map[string]string{"nvidia.com/gpu": gpu.Count.String()}
		if gpu.Shared {
			resources["nvidia.com/gpu.shared"] = "2"
		}
		if err := r.patchNodeStatus(resources); err != nil {
			return err
		}
	}
	if volume != nil {
		pv := Object{"apiVersion": "v1", "kind": "PersistentVolume", "metadata": Object{"name": volume.PVName},
			"spec": Object{"capacity": Object{"storage": volume.Bytes.String()}, "accessModes": []string{"ReadWriteOnce"}, "persistentVolumeReclaimPolicy": "Retain",
				"storageClassName": volume.StorageClass, "hostPath": Object{"path": "/simulated-volume"}, "claimRef": Object{"namespace": "default", "name": volume.PVCName}}}
		pvc := Object{"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": Object{"name": volume.PVCName, "namespace": "default"},
			"spec": Object{"accessModes": []string{"ReadWriteOnce"}, "resources": Object{"requests": Object{"storage": volume.RequestedBytes.String()}},
				"storageClassName": volume.StorageClass, "volumeName": volume.PVName}}
		if err := r.applyList("storage", []Object{pv, pvc}); err != nil {
			return err
		}
	}
	if r.inputs.PodPhase != nil {
		r.podPhase = *r.inputs.PodPhase
	}
	manifest := r.podManifest()
	if r.podPhase != "absent" {
		if err := r.write(r.tempPath("pod.yaml"), manifest); err != nil {
			return err
		}
		if err := r.copyTo(r.tempPath("pod.yaml"), r.Client, "/pod.yaml"); err != nil {
			return err
		}
		if _, err := r.kubectl("apply", "-f", "/pod.yaml"); err != nil {
			return err
		}
	}
	switch r.podPhase {
	case "absent":
	case "pending":
		return r.waitUnschedulable()
	default:
		_, err := r.kubectl("wait", "--for=condition=Ready", "pod/pod-000000", "--timeout=60s")
		return err
	}
	return nil
}

func (r *baselineRun) podManifest() string {
	labels, _ := json.Marshal(r.inputs.PodLabels)
	manifest := fmt.Sprintf(podTemplate, labels, r.inputs.ContainerCPURequestCores, r.inputs.ContainerMemoryRequestBytes)
	if gpu := r.inputs.GPU; gpu != nil {
		resource := "nvidia.com/gpu"
		if gpu.Shared {
			resource = "nvidia.com/gpu.shared"
		}
		manifest += fmt.Sprintf("        %s: \"%s\"\n      limits:\n        %s: \"%s\"\n", resource, gpu.Count, resource, gpu.Count)
	}
	if volume := r.inputs.Volume; volume != nil {
		manifest += fmt.Sprintf("    volumeMounts:\n    - name: data\n      mountPath: /data\n  volumes:\n  - name: data\n    persistentVolumeClaim:\n      claimName: %s\n", volume.PVCName)
	}
	if r.inputs.OmitRequests {
		manifest, _, _ = strings.Cut(manifest, "    resources:\n")
	}
	if r.podPhase == "pending" {
		// No node can satisfy this selector, so the scheduler leaves the pod Pending.
		manifest = strings.Replace(manifest, "  nodeName: node-000000\n", "  nodeSelector:\n    regression.example.com/unschedulable: \"true\"\n", 1)
	}
	return manifest
}

func (r *baselineRun) waitUnschedulable() error {
	ok, err := r.poll(60*time.Second, time.Second, func() (bool, error) {
		pod, err := r.readResource("pod", "pod-000000")
		if err != nil {
			return false, err
		}
		status, _ := pod["status"].(Object)
		if status["phase"] != "Pending" {
			return false, nil
		}
		conditions, _ := status["conditions"].([]any)
		for _, c := range conditions {
			if dig(c, "type") == "PodScheduled" && dig(c, "status") == "False" {
				return true, nil
			}
		}
		return false, nil
	})
	if err == nil && !ok {
		err = errors.New("pod did not become unschedulable Pending")
	}
	return err
}

// readObjects records the identities the cluster assigned to the simulated objects.
func (r *baselineRun) readObjects() error {
	var err error
	if r.node, err = r.readResource("node", NodeName); err != nil {
		return err
	}
	if r.podPhase != "absent" {
		if r.pod, err = r.readResource("pod", "pod-000000"); err != nil {
			return err
		}
	} else {
		r.pod = Object{"metadata": Object{"uid": unusedPodUID}, "spec": Object{"containers": []any{Object{"name": "container-0"}}}}
	}
	if r.namespace, err = r.readResource("namespace", "default"); err != nil {
		return err
	}
	r.nodeUID, r.podUID, r.nsUID = dig(r.node, "metadata", "uid"), dig(r.pod, "metadata", "uid"), dig(r.namespace, "metadata", "uid")
	if r.scenario == "collector-acquisition" {
		if err := r.captureLiveObjects(); err != nil {
			return err
		}
	}
	if r.o.BingenExport != "" {
		system, err := r.readResource("namespace", "kube-system")
		if err != nil {
			return err
		}
		r.clusterUID = dig(system, "metadata", "uid")
	}
	if volume := r.inputs.Volume; volume != nil {
		pv, err := r.readResource("pv", volume.PVName)
		if err != nil {
			return err
		}
		pvc, err := r.readResource("pvc", volume.PVCName)
		if err != nil {
			return err
		}
		r.pvUID, r.pvcUID = dig(pv, "metadata", "uid"), dig(pvc, "metadata", "uid")
	}
	containers, _ := digAny(r.pod, "spec", "containers").([]any)
	if len(containers) == 0 {
		return errors.New("pod has no containers")
	}
	r.container = dig(containers[0], "name")
	return nil
}

func (r *baselineRun) captureLiveObjects() error {
	var services Object
	ok, err := r.poll(60*time.Second, time.Second, func() (bool, error) {
		var err error
		if services, err = r.readResource("services", "--all-namespaces"); err != nil {
			return false, err
		}
		items, _ := services["items"].([]any)
		for _, item := range items {
			if dig(item, "metadata", "namespace") == "default" && dig(item, "metadata", "name") == "kubernetes" {
				return true, nil
			}
		}
		return false, nil
	})
	if err == nil && !ok {
		err = errors.New("default Kubernetes service did not appear")
	}
	if err != nil {
		return err
	}
	namespaces, err := r.readResource("namespaces")
	if err != nil {
		return err
	}
	objects := Object{"node": r.node, "pod": r.pod, "namespaces": namespaces, "services": services}
	if r.liveObjects, err = normalized(objects); err != nil {
		return err
	}
	return writeJSON(r.outPath("collector-live-objects.json"), objects)
}

// writeBingenFixture rewrites the fixture's label expectations to the labels the cluster
// really holds, because the production export is compared with them.
func (r *baselineRun) writeBingenFixture() error {
	if r.o.BingenExport == "" {
		return nil
	}
	manifest, err := readObject(r.fixture)
	if err != nil {
		return err
	}
	labelsOf := func(object Object) Object {
		out := Object{}
		labels, _ := digAny(object, "metadata", "labels").(Object)
		for key, value := range labels {
			out[labelUnsafe.ReplaceAllString(key, "_")] = value
		}
		return out
	}
	inputs, _ := manifest["inputs"].(Object)
	expected, _ := manifest["expected"].(Object)
	if inputs == nil || expected == nil {
		return errors.New("fixture has no inputs or expected values")
	}
	inputs["pod_labels"], inputs["node_labels"], inputs["namespace_labels"] = labelsOf(r.pod), labelsOf(r.node), labelsOf(r.namespace)
	merged := Object{}
	for _, key := range []string{"namespace_labels", "node_labels", "pod_labels"} {
		for name, value := range inputs[key].(Object) {
			merged[name] = value
		}
	}
	expected["allocation_labels"] = merged
	r.fixture = r.tempPath("bingen-fixture.json")
	if err := writeJSON(r.fixture, manifest); err != nil {
		return err
	}
	if err := writeJSON(r.outPath("bingen-fixture.json"), manifest); err != nil {
		return err
	}
	if err := writeJSON(r.outPath("bingen-kubernetes-objects.json"), Object{"node": r.node, "pod": r.pod, "namespace": r.namespace}); err != nil {
		return err
	}
	fixture, err := replay.LoadFixture(r.fixture)
	if err != nil {
		return err
	}
	r.inputs = fixture.Inputs
	return nil
}

func fileSHA256(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

// writeReplay generates the Prometheus replay and records the scenario manifest the validators read.
func (r *baselineRun) writeReplay() error {
	fixture, err := replay.LoadFixture(r.fixture)
	if err != nil {
		return err
	}
	var generated bytes.Buffer
	err = replay.GenerateBaseline(&generated, fixture, replay.BaselineParams{
		Anchor: r.anchor, NodeUID: r.nodeUID, PodUID: r.podUID, NamespaceUID: r.nsUID, ClusterUID: r.clusterUID,
		PVUID: r.pvUID, PVCUID: r.pvcUID, Container: r.container,
	})
	if err != nil {
		return err
	}
	replayData := generated.Bytes()
	if r.o.OmitCPUUsage {
		var kept [][]byte
		lines := bytes.SplitAfter(replayData, []byte("\n"))
		for _, line := range lines {
			if !bytes.HasPrefix(line, []byte("# TYPE container_cpu_usage_seconds ")) && !bytes.HasPrefix(line, []byte("container_cpu_usage_seconds_total{")) {
				kept = append(kept, line)
			}
		}
		if len(kept) == len(lines) {
			return errors.New("negative control found no raw CPU usage series")
		}
		replayData = bytes.Join(kept, nil)
	}
	if err := os.WriteFile(r.tempPath("replay.om"), replayData, 0o644); err != nil {
		return err
	}
	if err := os.WriteFile(r.outPath("replay.om"), replayData, 0o644); err != nil {
		return err
	}
	agentSHA, err := fileSHA256(r.o.AgentBinary)
	if err != nil {
		return err
	}
	fixtureSHA, err := fileSHA256(r.fixture)
	if err != nil {
		return err
	}
	mode := r.csvMode
	if r.csvOff {
		mode = "disabled"
	}
	if err := writeJSON(r.outPath("scenario.json"), Object{
		"anchor": isoSecond(r.anchor), "clusterUid": r.clusterUID, "nodeUid": r.nodeUID, "podUid": r.podUID, "namespaceUid": r.nsUID,
		"container": r.container, "agentSha256": agentSHA, "source": r.o.Source, "scenario": r.scenario, "fixtureSha256": fixtureSHA,
		"telemetry": "simulated historical raw and derived series", "omitCpuUsage": r.o.OmitCPUUsage, "zeroCollectorCpu": r.o.ZeroCollectorCPU,
		"csvLabels": !r.csvOff && r.csvMode != "none", "csvMode": mode, "restartCheck": r.o.RestartCheck && !r.csvOff,
	}); err != nil {
		return err
	}
	return copyFile(filepath.Join(r.Root, "versions.json"), r.outPath("versions.json"), 0o644)
}

func copyFile(source, destination string, mode os.FileMode) error {
	data, err := os.ReadFile(source)
	if err != nil {
		return err
	}
	return os.WriteFile(destination, data, mode)
}

const prometheusConfig = "global:\n  scrape_interval: 5s\n  query_log_file: /tmp/prometheus-query.log\nscrape_configs: []\n"

// importTSDB turns an OpenMetrics replay into a Prometheus block directory in temp/tsdb.
func (s *Session) importTSDB(replayPath, importer string) error {
	if err := s.create(importer, "--user", "0", "--entrypoint", "/bin/promtool", s.Images["prometheus"],
		"tsdb", "create-blocks-from", "openmetrics", "/tmp/replay.om", "/tmp/tsdb"); err != nil {
		return err
	}
	if err := s.copyTo(replayPath, importer, "/tmp/replay.om"); err != nil {
		return err
	}
	if _, err := s.docker("start", "-a", importer); err != nil {
		return err
	}
	_, err := s.docker("cp", importer+":/tmp/tsdb", s.tempPath("tsdb"))
	return err
}

func (s *Session) launchPrometheus(name, retention string) error {
	if err := s.create(name, "--user", "0", s.Images["prometheus"], "--config.file=/etc/prometheus/prometheus.yml",
		"--storage.tsdb.path=/prometheus/tsdb", "--storage.tsdb.retention.time="+retention); err != nil {
		return err
	}
	if err := s.copyTo(s.tempPath("tsdb"), name, "/prometheus/tsdb"); err != nil {
		return err
	}
	if err := s.write(s.tempPath("prometheus.yml"), prometheusConfig); err != nil {
		return err
	}
	if err := s.copyTo(s.tempPath("prometheus.yml"), name, "/etc/prometheus/prometheus.yml"); err != nil {
		return err
	}
	_, err := s.docker("start", name)
	return err
}

func (r *baselineRun) startPrometheus() error {
	r.prometheus = r.Name + "-prometheus"
	if err := r.importTSDB(r.tempPath("replay.om"), r.Name+"-promtool"); err != nil {
		return err
	}
	if err := r.launchPrometheus(r.prometheus, "72h"); err != nil {
		return err
	}
	readiness := isoSecond(r.anchor.Add(-5 * time.Minute))
	var last Result
	ok, err := r.poll(60*time.Second, time.Second, func() (bool, error) {
		last = r.wgetTry("-q", "-O", "-", "http://"+r.prometheus+":9090/api/v1/query?query=kube_node_status_capacity_cpu_cores&time="+readiness)
		if last.Code == 0 && r.nodeCapacityServed(last.Stdout) {
			return true, nil
		}
		running, err := r.isRunning(r.prometheus)
		if err != nil {
			return false, err
		}
		if !running {
			return false, errPrometheusDown
		}
		return false, nil
	})
	if err != nil && !errors.Is(err, errPrometheusDown) {
		return err
	}
	if ok {
		return nil
	}
	logs := r.logs(r.prometheus)
	os.WriteFile(r.outPath("prometheus-startup.log"), []byte(logs.Output()), 0o644)
	os.WriteFile(r.outPath("prometheus-readiness.log"), []byte(last.Output()), 0o644)
	return errors.New("Prometheus did not report a running scrape target; see startup and readiness logs")
}

var errPrometheusDown = errors.New("prometheus stopped")

func (r *baselineRun) nodeCapacityServed(body []byte) bool {
	var response struct {
		Status string
		Data   struct {
			Result []struct {
				Metric map[string]string
				Value  [2]any
			}
		}
	}
	if json.Unmarshal(body, &response) != nil || response.Status != "success" || len(response.Data.Result) != 1 {
		return false
	}
	sample := response.Data.Result[0]
	text, _ := sample.Value[1].(string)
	var value float64
	if _, err := fmt.Sscan(text, &value); err != nil {
		return false
	}
	return sample.Metric["uid"] == r.nodeUID && value == r.inputs.NodeCPUCores.Float()
}

// buildAgentImage wraps the agent binary in a scratch image built with networking disabled.
func (s *Session) buildAgentImage(agentBinary, tag string) (string, error) {
	context := s.tempPath("agent-context")
	if err := os.Mkdir(context, 0o755); err != nil {
		return "", err
	}
	if err := copyFile(agentBinary, filepath.Join(context, "opencost"), 0o755); err != nil {
		return "", err
	}
	if err := os.Chmod(filepath.Join(context, "opencost"), 0o755); err != nil {
		return "", err
	}
	if err := copyFile(filepath.Join(s.RepoRoot, "configs", "default.json"), filepath.Join(context, "default.json"), 0o644); err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(context, "Dockerfile"), []byte(agentDockerfile), 0o644); err != nil {
		return "", err
	}
	if _, err := s.docker("build", "--network", "none", "--tag", tag, context); err != nil {
		return "", err
	}
	s.ImageTags = append(s.ImageTags, tag)
	return context, nil
}

func (r *baselineRun) buildAgentImage() error {
	r.imageTag = r.Name + "-agent:local"
	var err error
	r.contextDir, err = r.Session.buildAgentImage(r.o.AgentBinary, r.imageTag)
	return err
}

func (r *baselineRun) defaultPricing() (Object, error) {
	return readObject(filepath.Join(r.contextDir, "default.json"))
}

const statsPort = "19080"

func (s *Session) nodeStatsEnv(stats string) []string {
	return []string{"-e", "NODESTATS_INSECURE=true", "-e", "NODESTATS_FORCE_KUBE_PROXY=true", "-e", "NODESTATS_LOCAL_PROXY=http://" + stats + ":" + statsPort}
}

// startStatsServer serves a kubelet summary that the Collector reads through the simulated API proxy path.
func (s *Session) startStatsServer(summary Object) (name, file string, err error) {
	root := s.tempPath("stats")
	file = filepath.Join(root, "api/v1/nodes/"+NodeName+"/proxy/stats/summary")
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		return "", "", err
	}
	if err := writeCompact(file, summary); err != nil {
		return "", "", err
	}
	name = s.Name + "-stats"
	if err := s.create(name, s.Images["busybox"], "httpd", "-f", "-vv", "-p", statsPort, "-h", "/www"); err != nil {
		return "", "", err
	}
	if err := s.copyTo(root, name, "/www"); err != nil {
		return "", "", err
	}
	_, err = s.docker("start", name)
	return name, file, err
}

func writeCompact(path string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}

func idleSummary(seconds int) Object {
	return Object{"node": Object{"nodeName": NodeName, "cpu": Object{"time": "2026-01-01T00:00:00Z", "usageCoreNanoSeconds": seconds * 1000000000},
		"fs": Object{"time": "2026-01-01T00:00:00Z", "capacityBytes": 2000000000}}, "pods": []any{}}
}

func envFlags(env []string) []string {
	var out []string
	for _, item := range env {
		out = append(out, "-e", item)
	}
	return out
}

func (r *baselineRun) resolution() string {
	if r.inputs.ResolutionSeconds != nil {
		return r.inputs.ResolutionSeconds.String()
	}
	return "300"
}

func (r *baselineRun) baseEnv() []string {
	return []string{"KUBECONFIG=/kubeconfig", "KUBERNETES_PORT=1", "CLUSTER_ID=pilot", "USE_CUSTOM_PROVIDER=true", "CONFIG_PATH=/models",
		fmt.Sprintf("COLLECTOR_DATA_SOURCE_ENABLED=%t", r.o.Source == "collector"), "PROMETHEUS_SERVER_ENDPOINT=http://" + r.prometheus + ":9090"}
}

// ingestEnv is the environment of the agent that serves allocations: it keeps pod UIDs and
// uses the fixture's resolution.
func (r *baselineRun) ingestEnv() []string {
	return append(envFlags([]string{"KUBECONFIG=/kubeconfig", "KUBERNETES_PORT=1", "INGEST_POD_UID=true",
		"PROMETHEUS_QUERY_RESOLUTION_SECONDS=" + r.resolution(), "CLUSTER_ID=pilot", "USE_CUSTOM_PROVIDER=true", "CONFIG_PATH=/models",
		fmt.Sprintf("COLLECTOR_DATA_SOURCE_ENABLED=%t", r.o.Source == "collector"), "PROMETHEUS_SERVER_ENDPOINT=http://" + r.prometheus + ":9090"}), r.extraEnv...)
}

func (r *baselineRun) startAgent() error {
	if r.o.BingenExport != "" {
		r.extraEnv = append(r.extraEnv, "-e", "EXPORT_KUBEMODEL=true")
	}
	if r.o.Source == "collector" {
		if err := r.seedCollector(); err != nil {
			return err
		}
	}
	if r.csvMode == "all" || r.csvMode == "both" {
		r.extraEnv = append(r.extraEnv, "-e", "EXPORT_CSV_LABELS_ALL=true")
	}
	if r.csvMode == "list" || r.csvMode == "both" {
		r.extraEnv = append(r.extraEnv, "-e", "EXPORT_CSV_LABELS_LIST=team,environment")
	}
	if !r.csvOff {
		r.extraEnv = append(r.extraEnv, "-e", "EXPORT_CSV_FILE=/models/export.csv")
	}
	r.agent = r.Name + "-agent"
	if err := r.create(r.agent, append(append([]string{"--tmpfs", "/tmp"}, r.ingestEnv()...), r.imageTag)...); err != nil {
		return err
	}
	if err := r.copyTo(r.tempPath("helper-config"), r.agent, "/kubeconfig"); err != nil {
		return err
	}
	if r.o.Source == "collector" {
		if err := r.copyTo(filepath.Join(r.wal, "Opencost"), r.agent, "/models/Opencost"); err != nil {
			return err
		}
	}
	if _, err := r.docker("start", r.agent); err != nil {
		return err
	}
	return r.waitForAgent()
}

// seedCollector generates the Collector WAL in a container with no network and starts the
// kubelet summary server the Collector scrapes.
func (r *baselineRun) seedCollector() error {
	r.wal = r.tempPath("wal")
	if err := os.Mkdir(r.wal, 0o755); err != nil {
		return err
	}
	fixture := r.fixture
	if r.o.ZeroCollectorCPU {
		manifest, err := readObject(fixture)
		if err != nil {
			return err
		}
		inputs, _ := manifest["inputs"].(Object)
		inputs["container_cpu_usage_cores"] = 0
		fixture = r.tempPath("zero-cpu-baseline.json")
		if err := writeCompact(fixture, manifest); err != nil {
			return err
		}
	}
	if err := copyFile(r.o.CollectorFixture, r.tempPath("collector-fixture"), 0o755); err != nil {
		return err
	}
	if err := os.Chmod(r.tempPath("collector-fixture"), 0o755); err != nil {
		return err
	}
	if err := copyFile(fixture, r.tempPath("collector-input.json"), 0o644); err != nil {
		return err
	}
	generator := r.Name + "-collector-fixture"
	r.track(generator)
	if _, err := r.docker("create", "--name", generator, "--network", "none", "-v", r.Temp+":/fixture", "--entrypoint", "/fixture/collector-fixture", r.Images["busybox"],
		"--anchor", isoSecond(r.anchor), "--output", "/fixture/wal", "--fixture", "/fixture/collector-input.json",
		"--node-uid", r.nodeUID, "--pod-uid", r.podUID, "--namespace-uid", r.nsUID, "--cluster-uid", r.clusterUID,
		"--pv-uid", r.pvUID, "--pvc-uid", r.pvcUID, "--container", r.container); err != nil {
		return err
	}
	if err := r.requireNetworks(generator, "Collector fixture", "none"); err != nil {
		return err
	}
	if _, err := r.docker("start", "-a", generator); err != nil {
		return err
	}
	var err error
	if r.stats, r.statsFile, err = r.startStatsServer(idleSummary(2)); err != nil {
		return err
	}
	r.extraEnv = append(r.extraEnv, "-e", "NODESTATS_INSECURE=true", "-e", "NODESTATS_FORCE_KUBE_PROXY=true", "-e", "NODESTATS_LOCAL_PROXY=http://"+r.stats+":"+statsPort)
	return nil
}

func (r *baselineRun) waitForAgent() error {
	ok, err := r.poll(120*time.Second, time.Second, func() (bool, error) {
		if r.wgetTry("-q", "-O", "/dev/null", "http://"+r.agent+":9003/metrics").Code == 0 {
			return true, nil
		}
		running, err := r.isRunning(r.agent)
		if err != nil {
			return false, err
		}
		if !running {
			return false, errAgentDown
		}
		return false, nil
	})
	if err != nil && !errors.Is(err, errAgentDown) {
		return err
	}
	if ok {
		return r.checkWALRestore()
	}
	os.WriteFile(r.outPath("agent.log"), []byte(r.logs(r.agent).Output()), 0o644)
	os.WriteFile(r.outPath("prometheus.log"), []byte(r.logs(r.prometheus).Output()), 0o644)
	return errors.New("agent did not become ready; see agent.log and prometheus.log")
}

var errAgentDown = errors.New("agent stopped")

func (r *baselineRun) checkWALRestore() error {
	if r.o.Source != "collector" {
		return nil
	}
	seconds := int64(300)
	if r.inputs.ResolutionSeconds != nil {
		seconds = r.inputs.ResolutionSeconds.Int64()
	}
	want := fmt.Sprintf("restoring %d wal files", 86400/seconds+1)
	if !strings.Contains(r.logs(r.agent).Output(), want) {
		return errors.New("Collector agent did not report restoring the required WAL files")
	}
	return nil
}

func (r *baselineRun) window() string {
	return quote(isoSecond(r.anchor.Add(-24*time.Hour))+","+isoSecond(r.anchor), ":,-")
}

func (r *baselineRun) fetch(path, destination string) error {
	data, err := r.wget("-q", "-O", "-", "http://"+r.agent+":9003"+path)
	if err != nil {
		return err
	}
	return os.WriteFile(r.outPath(destination), data, 0o644)
}

// queries are the allocation and summary requests every baseline-style scenario records.
func (r *baselineRun) queries() [][2]string {
	w := r.window()
	team := quote(`label[team]:"payments.core"`, "")
	match := quote(`namespace:"default"`, "")
	absent := quote(`namespace:"not-present"`, "")
	both := "aggregate=namespace,pod,container"
	return [][2]string{
		{"/allocation?window=" + w + "&" + both, "allocation.json"},
		{"/allocation/summary?window=" + w + "&" + both, "summary.json"},
		{"/allocation?window=" + w + "&aggregate=namespace", "allocation-namespace.json"},
		{"/allocation/summary?window=" + w + "&aggregate=namespace", "summary-namespace.json"},
		{"/allocation?window=" + w + "&aggregate=node", "allocation-node.json"},
		{"/allocation/summary?window=" + w + "&aggregate=node", "summary-node.json"},
		{"/allocation?window=" + w + "&aggregate=label:team", "allocation-label-team.json"},
		{"/allocation/summary?window=" + w + "&aggregate=label:team", "summary-label-team.json"},
		{"/allocation?window=" + w + "&aggregate=namespace&filter=" + team, "allocation-filter-team.json"},
		{"/allocation/summary?window=" + w + "&aggregate=namespace&filter=" + team, "summary-filter-team.json"},
		{"/allocation?window=" + w + "&aggregate=namespace&step=12h&accumulate=false", "allocation-partitions.json"},
		{"/allocation?window=" + w + "&aggregate=namespace&step=12h&accumulate=true", "allocation-accumulated.json"},
		{"/allocation/summary?window=" + w + "&aggregate=namespace&step=12h&accumulate=false", "summary-partitions.json"},
		{"/allocation/summary?window=" + w + "&aggregate=namespace&step=12h&accumulate=true", "summary-accumulated.json"},
		{"/allocation?window=" + w + "&aggregate=namespace&includeIdle=true", "allocation-idle-cluster.json"},
		{"/allocation?window=" + w + "&aggregate=namespace&includeIdle=true&idleByNode=true", "allocation-idle-node.json"},
		{"/allocation?window=" + w + "&aggregate=namespace&includeIdle=true&shareIdle=true", "allocation-idle-shared.json"},
		{"/allocation?window=" + w + "&aggregate=namespace&filter=" + match, "allocation-filter-match.json"},
		{"/allocation?window=" + w + "&aggregate=namespace&filter=" + absent, "allocation-filter-empty.json"},
	}
}

func (r *baselineRun) fetchQueries() error {
	for _, query := range r.queries() {
		if err := r.fetch(query[0], query[1]); err != nil {
			return err
		}
	}
	invalid := r.wgetTry("-S", "-O", "-", "http://"+r.agent+":9003/allocation?window="+r.window()+"&filter="+quote(`notafield:"x"`, ""))
	if err := os.WriteFile(r.outPath("invalid-filter.txt"), []byte(invalid.Output()), 0o644); err != nil {
		return err
	}
	if invalid.Code == 0 || !strings.Contains(string(invalid.Stderr), "HTTP/1.1 400") {
		return errors.New("invalid allocation filter did not return HTTP 400")
	}
	if r.scenario == "time-windows" {
		if err := r.fetchHourly(); err != nil {
			return err
		}
	}
	if err := r.fetch("/assets?window="+r.window(), "assets.json"); err != nil {
		return err
	}
	if err := r.fetch("/metrics", "metrics.txt"); err != nil {
		return err
	}
	if r.o.Source == "prometheus" {
		return r.checkRawCPUQuery()
	}
	return nil
}

func (r *baselineRun) fetchHourly() error {
	w := r.window()
	oneHour := quote(isoSecond(r.anchor.Add(-13*time.Hour))+","+isoSecond(r.anchor.Add(-12*time.Hour)), ":,-")
	for _, query := range [][2]string{
		{"/allocation?window=" + w + "&aggregate=namespace&step=1h&accumulate=false", "allocation-hourly.json"},
		{"/allocation/summary?window=" + w + "&aggregate=namespace&step=1h&accumulate=false", "summary-hourly.json"},
		{"/allocation?window=" + oneHour + "&aggregate=namespace", "allocation-one-hour.json"},
		{"/allocation/summary?window=" + w + "&aggregate=namespace&step=1d&accumulate=false", "summary-daily.json"},
	} {
		if err := r.fetch(query[0], query[1]); err != nil {
			return err
		}
	}
	return nil
}

func (r *baselineRun) checkTimeWindows() error {
	expected, err := validate.FixtureExpected(r.fixture)
	if err != nil {
		return err
	}
	return validate.CheckTimeWindows(r.Output, r.anchor, expected)
}

// checkRawCPUQuery requires the agent to have asked Prometheus for raw container CPU usage,
// so a replay without that series cannot pass by accident.
func (r *baselineRun) checkRawCPUQuery() error {
	logPath := r.outPath("prometheus-query.log")
	if _, err := r.docker("cp", r.prometheus+":/tmp/prometheus-query.log", logPath); err != nil {
		return err
	}
	data, err := os.ReadFile(logPath)
	if err != nil {
		return err
	}
	for _, line := range strings.Split(string(data), "\n") {
		if line == "" {
			continue
		}
		var entry struct{ Params struct{ Query string } }
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			return err
		}
		if strings.Contains(entry.Params.Query, "container_cpu_usage_seconds_total") {
			return nil
		}
	}
	return errors.New("Prometheus did not receive the raw container CPU usage query")
}
