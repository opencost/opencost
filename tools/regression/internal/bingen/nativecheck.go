package bingen

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/opencost/opencost/tools/regression/internal/replay"
)

// pollInterval spaces the checks of the agent's exported hour.
const pollInterval = 5 * time.Second

// exportGrace is how long past the closed hour the controller may take to revisit it.
const exportGrace = 420 * time.Second

// NativeCheck holds what exercising the native KubeModel controller needs from the
// probe cluster. Run executes a command, failing on a nonzero exit, and returns its
// standard output. Create is the probe's docker create wrapper for a named container.
type NativeCheck struct {
	Run    func(args ...string) ([]byte, error)
	Create func(name string, args ...string) error
	// Track registers a container the caller removes when the probe ends.
	Track func(name string)
	// Try runs a command whose failure is an answer, not an error: the export is not there yet.
	Try func(args ...string) error
	// Logs returns the agent container's combined output.
	Logs func(container string) ([]byte, error)

	ClusterName string
	Temporary   string
	Output      string
	Images      map[string]string
	ImageTag    string
	Source      string
	StatsHost   string
	FixturePath string
	Decoder     string
	// Objects holds clusterUid, nodeUid, podUid, namespaceUid and container.
	Objects Object
	Now     func() time.Time
	Sleep   func(time.Duration)
}

// WaitForTargetHour returns the target hour start, first sleeping into the next UTC
// day when today has no suitable hour left.
func WaitForTargetHour(now func() time.Time, sleep func(time.Duration)) (time.Time, time.Time) {
	for {
		current := now().UTC()
		if start, ok := TargetHourStart(current); ok {
			return current, start
		}
		tomorrow := current.Truncate(24 * time.Hour).Add(24*time.Hour + 30*time.Second)
		sleep(tomorrow.Sub(current))
	}
}

func str(o Object, key string) string {
	s, _ := o[key].(string)
	return s
}

// Exec seeds simulated telemetry, waits for the native controller to export the
// completed UTC hour, and validates that export and the whole native store.
func (c NativeCheck) Exec() (err error) {
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.Sleep == nil {
		c.Sleep = time.Sleep
	}
	_, start := WaitForTargetHour(c.Now, c.Sleep)
	end := start.Add(time.Hour)
	anchor := end.Add(-time.Microsecond).Add(24 * time.Hour).Truncate(24 * time.Hour).Format(isoSecond)
	clusterUID, nodeUID, podUID := str(c.Objects, "clusterUid"), str(c.Objects, "nodeUid"), str(c.Objects, "podUid")
	namespaceUID, container := str(c.Objects, "namespaceUid"), str(c.Objects, "container")
	nativeProm := c.ClusterName + "-native-prometheus"
	nativeWAL := filepath.Join(c.Temporary, "native-wal")
	if c.Source == "prometheus" {
		if err := c.seedPrometheus(anchor, nodeUID, podUID, namespaceUID, clusterUID, container, nativeProm); err != nil {
			return err
		}
	} else if err := c.seedCollector(anchor, nativeWAL, nodeUID, podUID, namespaceUID, clusterUID, container); err != nil {
		return err
	}
	agent := c.ClusterName + "-native-agent"
	var collectorEnv []string
	if c.Source == "collector" {
		collectorEnv = []string{"-e", "COLLECTOR_SCRAPE_INTERVAL=5m", "-e", "NODESTATS_INSECURE=true", "-e", "NODESTATS_FORCE_KUBE_PROXY=true", "-e", "NODESTATS_LOCAL_PROXY=http://" + c.StatsHost + ":19080"}
	}
	args := []string{"--tmpfs", "/tmp", "-e", "KUBECONFIG=/kubeconfig", "-e", "KUBERNETES_PORT=1",
		"-e", "INGEST_POD_UID=true", "-e", "CLUSTER_ID=pilot", "-e", "USE_CUSTOM_PROVIDER=true",
		"-e", "CONFIG_PATH=/models", "-e", "EXPORT_KUBEMODEL=true",
		"-e", "COLLECTOR_DATA_SOURCE_ENABLED=" + strconv.FormatBool(c.Source == "collector"),
		"-e", "PROMETHEUS_SERVER_ENDPOINT=http://" + nativeProm + ":9090"}
	if err := c.Create(agent, append(append(args, collectorEnv...), c.ImageTag)...); err != nil {
		return err
	}
	if _, err := c.Run("docker", "cp", filepath.Join(c.Temporary, "helper-config"), agent+":/kubeconfig"); err != nil {
		return err
	}
	if c.Source == "collector" {
		if _, err := c.Run("docker", "cp", filepath.Join(nativeWAL, "Opencost"), agent+":/models/Opencost"); err != nil {
			return err
		}
	}
	if _, err := c.Run("docker", "start", agent); err != nil {
		return err
	}
	if !c.Now().UTC().Before(start) {
		return errors.New("native agent started too late to isolate the target hour from its first live scrape")
	}
	deadline := c.Now().Add(end.Sub(c.Now().UTC()) + exportGrace)
	path := fmt.Sprintf("/models/Opencost/%s/kubemodel/1h/%s", clusterUID, start.Format("2006/01/02/20060102150405"))
	captured := filepath.Join(c.Temporary, "native-kubemodel")
	initialObserved := false
	for {
		timestamp := c.Now().UTC()
		if c.Try("docker", "cp", agent+":"+path, captured) == nil {
			info, serr := os.Stat(captured)
			if serr != nil {
				return serr
			}
			if timestamp.Before(end) {
				initialObserved = true
			}
			if !timestamp.Before(end) && initialObserved && info.ModTime().Unix() >= end.Unix() {
				return c.validateExport(captured, agent, start, end, clusterUID)
			}
		}
		running, err := c.Run("docker", "inspect", "--format", "{{.State.Running}}", agent)
		if err != nil {
			return err
		}
		if strings.TrimSpace(string(running)) != "true" || !c.Now().Before(deadline) {
			return errors.New("native KubeModel agent did not export the completed UTC hour")
		}
		c.Sleep(pollInterval)
	}
}

func (c NativeCheck) validateExport(captured, agent string, start, end time.Time, clusterUID string) error {
	model, raw, err := Decode(c.Decoder, "kubemodel", captured)
	if err != nil {
		return err
	}
	content, err := os.ReadFile(captured)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(c.Output, "native-kubemodel"), content, 0o644); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(c.Output, "native-kubemodel.json"), raw, 0o644); err != nil {
		return err
	}
	scenario := merged(c.Objects, Object{"source": c.Source})
	if !jsonEqual(model["window"], Object{"start": start.Format(isoSecond), "end": end.Format(isoSecond)}) {
		return fmt.Errorf("native KubeModel has the wrong completed window: %s", show(model["window"]))
	}
	fixtureBytes, err := os.ReadFile(c.FixturePath)
	if err != nil {
		return err
	}
	var fixture Object
	if err := json.Unmarshal(fixtureBytes, &fixture); err != nil {
		return err
	}
	if err := ValidateKubeModel(model, fixture, scenario); err != nil {
		return err
	}
	store := filepath.Join(c.Output, "native-kubemodel-store")
	if _, err := c.Run("docker", "cp", agent+":/models/Opencost/"+clusterUID+"/kubemodel", store); err != nil {
		return err
	}
	decode := func(path string) (Object, error) {
		model, _, err := Decode(c.Decoder, "kubemodel", path)
		return model, err
	}
	checked, err := ValidateNativeStore(c.Now(), store, decode, fixture, scenario)
	if err != nil {
		return err
	}
	manifest, _ := json.MarshalIndent(checked, "", "  ")
	if err := os.WriteFile(filepath.Join(c.Output, "native-kubemodel-store-manifest.json"), append(manifest, '\n'), 0o644); err != nil {
		return err
	}
	logs, err := c.Logs(agent)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(c.Output, "native-kubemodel-agent.log"), logs, 0o644); err != nil {
		return err
	}
	_, err = c.Run("docker", "stop", "--time", "10", agent)
	return err
}

func (c NativeCheck) seedPrometheus(anchor, nodeUID, podUID, namespaceUID, clusterUID, container, nativeProm string) error {
	replayPath := filepath.Join(c.Temporary, "native-replay.om")
	fixture, err := replay.LoadFixture(c.FixturePath)
	if err != nil {
		return err
	}
	when, err := replay.ParseAnchor(anchor)
	if err != nil {
		return err
	}
	var generated bytes.Buffer
	params := replay.BaselineParams{Anchor: when, NodeUID: nodeUID, PodUID: podUID, NamespaceUID: namespaceUID, ClusterUID: clusterUID, Container: container}
	if err := replay.GenerateBaseline(&generated, fixture, params); err != nil {
		return err
	}
	if err := os.WriteFile(replayPath, generated.Bytes(), 0o644); err != nil {
		return err
	}
	importer := c.ClusterName + "-native-promtool"
	if err := c.Create(importer, "--user", "0", "--entrypoint", "/bin/promtool", c.Images["prometheus"],
		"tsdb", "create-blocks-from", "openmetrics", "/tmp/replay.om", "/tmp/tsdb"); err != nil {
		return err
	}
	tsdb := filepath.Join(c.Temporary, "native-tsdb")
	config := filepath.Join(c.Temporary, "native-prometheus.yml")
	if err := os.WriteFile(config, []byte("global:\n  scrape_interval: 5s\nscrape_configs: []\n"), 0o644); err != nil {
		return err
	}
	steps := [][]string{
		{"docker", "cp", replayPath, importer + ":/tmp/replay.om"},
		{"docker", "start", "-a", importer},
		{"docker", "cp", importer + ":/tmp/tsdb", tsdb},
	}
	for _, step := range steps {
		if _, err := c.Run(step...); err != nil {
			return err
		}
	}
	if err := c.Create(nativeProm, "--user", "0", c.Images["prometheus"], "--config.file=/etc/prometheus/prometheus.yml",
		"--storage.tsdb.path=/prometheus/tsdb", "--storage.tsdb.retention.time=72h"); err != nil {
		return err
	}
	for _, step := range [][]string{
		{"docker", "cp", tsdb, nativeProm + ":/prometheus/tsdb"},
		{"docker", "cp", config, nativeProm + ":/etc/prometheus/prometheus.yml"},
		{"docker", "start", nativeProm},
	} {
		if _, err := c.Run(step...); err != nil {
			return err
		}
	}
	return nil
}

func (c NativeCheck) seedCollector(anchor, nativeWAL, nodeUID, podUID, namespaceUID, clusterUID, container string) error {
	if err := os.Mkdir(nativeWAL, 0o755); err != nil {
		return err
	}
	fixture, err := os.ReadFile(c.FixturePath)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(c.Temporary, "native-collector-input.json"), fixture, 0o644); err != nil {
		return err
	}
	writer := c.ClusterName + "-native-collector-fixture"
	c.Track(writer)
	if _, err := c.Run("docker", "create", "--name", writer, "--network", "none", "-v", c.Temporary+":/fixture",
		"--entrypoint", "/fixture/collector-fixture", c.Images["busybox"], "--anchor", anchor,
		"--output", "/fixture/native-wal", "--fixture", "/fixture/native-collector-input.json",
		"--node-uid", nodeUID, "--pod-uid", podUID, "--namespace-uid", namespaceUID,
		"--cluster-uid", clusterUID, "--container", container); err != nil {
		return err
	}
	_, err = c.Run("docker", "start", "-a", writer)
	return err
}
