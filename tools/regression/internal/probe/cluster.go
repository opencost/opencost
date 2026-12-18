package probe

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"

	"github.com/opencost/opencost/tools/regression/internal/matrix"
)

// node is the simulated node every scenario schedules onto. The taint keeps real pods off it.
const node = `apiVersion: v1
kind: Node
metadata:
  name: node-000000
  annotations:
    kwok.x-k8s.io/node: fake
  labels:
    type: kwok
    topology.kubernetes.io/region: test-region
spec:
  taints:
  - key: kwok.x-k8s.io/node
    value: fake
    effect: NoSchedule
`

// Config is everything one probe run is told by its command line.
type Config struct {
	DockerHost string
	StageDir   string
	LinuxArch  string
	Output     string
	Workspace  string
	RunID      string
	// Root is the tools/regression directory and RepoRoot the module root.
	Root     string
	RepoRoot string
	Scenario Options
}

// Options select what runs inside the cluster once it is ready.
type Options struct {
	AgentBinary       string
	Anchor            string
	Source            string
	Scenario          string
	CollectorFixture  string
	BingenExport      string
	BingenInspect     string
	NativeReplayAgent string
	OmitCPUUsage      bool
	ZeroCollectorCPU  bool
	CSVLabels         bool
	RestartCheck      bool
}

var runIDPattern = regexp.MustCompile(`^[0-9a-f]{8}$`)

// Validate applies the rules that relate flags to each other and returns the first violation.
func (c Config) Validate() error {
	o := c.Scenario
	if (o.AgentBinary != "") != (o.Anchor != "") {
		return errors.New("--agent-binary and --anchor must be provided together")
	}
	if o.Source != "prometheus" && o.Source != "collector" {
		return fmt.Errorf("invalid --source %q", o.Source)
	}
	if !contains(matrix.AllScenarios(), o.Scenario) {
		return fmt.Errorf("invalid --scenario %q", o.Scenario)
	}
	if c.LinuxArch != "amd64" && c.LinuxArch != "arm64" {
		return fmt.Errorf("invalid --linux-arch %q", c.LinuxArch)
	}
	baselined := o.AgentBinary != ""
	switch {
	case o.OmitCPUUsage && (!baselined || o.Source != "prometheus"):
		return errors.New("--omit-cpu-usage requires the Prometheus baseline")
	case baselined && o.Source == "collector" && o.CollectorFixture == "":
		return errors.New("the Collector baseline requires --collector-fixture")
	case o.BingenExport != "" && o.BingenInspect == "":
		return errors.New("--bingen-export requires --bingen-inspect")
	case o.Scenario == "collector-acquisition" && o.BingenInspect == "":
		return errors.New("collector acquisition requires --bingen-inspect")
	case o.BingenExport != "" && (!baselined || (o.Scenario != "baseline" && o.Scenario != "network-cost")):
		return errors.New("--bingen-export requires a baseline or network-cost scenario")
	case o.ZeroCollectorCPU && (!baselined || o.Source != "collector"):
		return errors.New("--zero-collector-cpu requires the Collector baseline")
	case (o.CSVLabels || o.RestartCheck) && !baselined:
		return errors.New("CSV label and restart checks require a baseline")
	case !strings.HasPrefix(c.DockerHost, "unix://"):
		return errors.New("docker-host must be a local Unix socket URI")
	case c.RunID != "" && !runIDPattern.MatchString(c.RunID):
		return errors.New("run-id must be eight lowercase hexadecimal characters")
	}
	return nil
}

func contains(list []string, item string) bool {
	for _, entry := range list {
		if entry == item {
			return true
		}
	}
	return false
}

// Versions is versions.json: the pinned tools and images a probe may use.
type Versions struct {
	Kwokctl struct {
		Version string            `json:"version"`
		SHA256  map[string]string `json:"sha256"`
	} `json:"kwokctl"`
	Kubectl struct {
		Version string            `json:"version"`
		SHA256  map[string]string `json:"sha256"`
	} `json:"kubectl"`
	Images map[string]string `json:"images"`
}

func LoadVersions(root string) (*Versions, error) {
	data, err := os.ReadFile(filepath.Join(root, "versions.json"))
	if err != nil {
		return nil, err
	}
	var versions Versions
	return &versions, json.Unmarshal(data, &versions)
}

// VerifyStagedBinaries requires kwokctl and kubectl for this machine, and kubectl for the
// Linux helper container, to exist in stage with the SHA-256 versions.json pins.
func VerifyStagedBinaries(stage string, versions *Versions, target, linuxArch string) error {
	pins := []struct{ name, expected string }{
		{"kwokctl", versions.Kwokctl.SHA256[target]},
		{"kubectl", versions.Kubectl.SHA256[target]},
		{"kubectl-linux", versions.Kubectl.SHA256["linux-"+linuxArch]},
	}
	for _, pin := range pins {
		data, err := os.ReadFile(filepath.Join(stage, pin.name))
		sum := sha256.Sum256(data)
		if pin.expected == "" || err != nil || hex.EncodeToString(sum[:]) != pin.expected {
			return fmt.Errorf("%s is missing or does not match its pinned SHA-256", pin.name)
		}
	}
	return nil
}

var apiServerEndpoint = regexp.MustCompile(`server: https://127\.0\.0\.1:\d+`)

// RewriteKubeconfig points a kubeconfig at the API server container by name, so the helper
// container on the internal network can reach it, keeping the certificate's 127.0.0.1 name.
func RewriteKubeconfig(raw, name string) (string, error) {
	if len(apiServerEndpoint.FindAllString(raw, -1)) != 1 {
		return "", errors.New("could not locate the single simulated API endpoint")
	}
	replacement := "server: https://kwok-" + name + "-kube-apiserver:6443\n    tls-server-name: 127.0.0.1"
	return apiServerEndpoint.ReplaceAllLiteralString(raw, replacement), nil
}

// CheckNodeResources requires the node's capacity and allocatable to equal want.
func CheckNodeResources(nodeJSON []byte, want map[string]string) error {
	var observed struct {
		Status struct {
			Capacity    map[string]string `json:"capacity"`
			Allocatable map[string]string `json:"allocatable"`
		} `json:"status"`
	}
	if err := json.Unmarshal(nodeJSON, &observed); err != nil {
		return err
	}
	for _, got := range []map[string]string{observed.Status.Capacity, observed.Status.Allocatable} {
		if len(got) != len(want) {
			return errors.New("simulated node capacity does not match the baseline fixture")
		}
		for resource, quantity := range want {
			if got[resource] != quantity {
				return errors.New("simulated node capacity does not match the baseline fixture")
			}
		}
	}
	return nil
}

// Environment is the complete environment for every command of one probe: staged tools first
// on PATH, a private home and Docker config, and a proxy that refuses all outbound traffic.
func Environment(stage, tmp, dockerHost string) []string {
	return []string{
		"PATH=" + stage + string(os.PathListSeparator) + os.Getenv("PATH"),
		"HOME=" + tmp, "DOCKER_CONFIG=" + filepath.Join(tmp, "docker"), "DOCKER_HOST=" + dockerHost,
		"KWOK_WORKDIR=" + filepath.Join(tmp, "kwok"), "KUBECONFIG=" + filepath.Join(tmp, "kubeconfig"),
		"HTTP_PROXY=http://127.0.0.1:9", "HTTPS_PROXY=http://127.0.0.1:9",
		"ALL_PROXY=http://127.0.0.1:9", "NO_PROXY=localhost,127.0.0.1,::1",
	}
}

func hostTarget() string { return runtime.GOOS + "-" + runtime.GOARCH }

// Run creates the cluster, runs the selected scenario when an agent binary was given, and
// removes everything it created whether or not the scenario passed.
func Run(ctx context.Context, cfg Config, stdout io.Writer) (err error) {
	if err := cfg.Validate(); err != nil {
		return err
	}
	versions, err := LoadVersions(cfg.Root)
	if err != nil {
		return err
	}
	stage, err := filepath.EvalSymlinks(cfg.StageDir)
	if err != nil {
		return err
	}
	if err := VerifyStagedBinaries(stage, versions, hostTarget(), cfg.LinuxArch); err != nil {
		return err
	}
	if err := os.Mkdir(cfg.Output, 0o755); err != nil {
		return err
	}
	info, err := os.Stat(cfg.Workspace)
	if err != nil || !info.IsDir() {
		return errors.New("workspace must be an existing Docker-visible directory")
	}
	runID := cfg.RunID
	if runID == "" {
		random := make([]byte, 4)
		if _, err := rand.Read(random); err != nil {
			return err
		}
		runID = hex.EncodeToString(random)
	}
	workspace, err := filepath.Abs(cfg.Workspace)
	if err != nil {
		return err
	}
	tmp, err := os.MkdirTemp(workspace, "opencost-regression-cluster-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	if err := os.Mkdir(filepath.Join(tmp, "docker"), 0o755); err != nil {
		return err
	}
	env := Environment(stage, tmp, cfg.DockerHost)
	name := "r-" + runID
	session := &Session{
		Sh:   &Shell{Env: env, Stderr: os.Stderr, Context: ctx},
		Name: name, Network: "kwok-" + name, Client: name + "-client", Images: versions.Images,
		Temp: tmp, Output: cfg.Output, Root: cfg.Root, RepoRoot: cfg.RepoRoot,
		Now: time.Now, Sleep: time.Sleep,
	}
	// Cleanup must outlive a cancelled run, so it runs on a shell with no context.
	cleanup := &Shell{Env: env}
	var created struct{ network, cluster, client bool }
	defer func() {
		if cleanupErr := session.cleanup(cleanup, stage, created.network, created.cluster, created.client); cleanupErr != nil {
			err = errors.Join(err, cleanupErr)
		}
	}()
	return session.exercise(cfg, stage, stdout, &created)
}

func (s *Session) exercise(cfg Config, stage string, stdout io.Writer, created *struct{ network, cluster, client bool }) error {
	for _, image := range s.Images {
		if _, err := s.docker("image", "inspect", image); err != nil {
			return err
		}
	}
	if _, err := s.docker("network", "create", "--internal", s.Network); err != nil {
		return err
	}
	created.network, created.cluster = true, true
	images := s.Images
	if _, err := s.Sh.Run(filepath.Join(stage, "kwokctl"), "--name", s.Name, "create", "cluster", "--runtime", "docker",
		"--wait", "0s", "--timeout", "5m", "--quiet-pull",
		"--extra-args", "kube-apiserver=advertise-address=127.0.0.1",
		"--etcd-image", images["etcd"], "--kube-apiserver-image", images["kube_apiserver"],
		"--kube-controller-manager-image", images["kube_controller_manager"],
		"--kube-scheduler-image", images["kube_scheduler"], "--kwok-controller-image", images["kwok_controller"]); err != nil {
		return err
	}
	kubeconfig := filepath.Join(s.Temp, "kwok", "clusters", s.Name, "kubeconfig.yaml")
	raw, err := s.Sh.Run(filepath.Join(stage, "kubectl"), "--kubeconfig", kubeconfig, "config", "view", "--raw", "--flatten")
	if err != nil {
		return err
	}
	rewritten, err := RewriteKubeconfig(string(raw), s.Name)
	if err != nil {
		return err
	}
	helperConfig := s.tempPath("helper-config")
	if err := os.WriteFile(helperConfig, []byte(rewritten), 0o600); err != nil {
		return err
	}
	if _, err := s.docker("run", "-d", "--name", s.Client, "--network", s.Network, images["busybox"], "sleep", "600"); err != nil {
		return err
	}
	created.client = true
	nodeFile := s.tempPath("node.yaml")
	if err := os.WriteFile(nodeFile, []byte(node), 0o644); err != nil {
		return err
	}
	for source, destination := range map[string]string{filepath.Join(stage, "kubectl-linux"): "/kubectl", helperConfig: "/kubeconfig", nodeFile: "/node.yaml"} {
		if err := s.copyTo(source, s.Client, destination); err != nil {
			return err
		}
	}
	if err := s.waitForAPI(); err != nil {
		return err
	}
	if err := s.readyNode(); err != nil {
		return err
	}
	if err := s.checkIsolation(); err != nil {
		return err
	}
	fmt.Fprintln(stdout, "Simulated node reached Ready on the internal network")
	if cfg.Scenario.AgentBinary == "" {
		return nil
	}
	return s.runScenario(cfg.Scenario)
}

func (s *Session) waitForAPI() error {
	var last Result
	ok, err := s.poll(60*time.Second, time.Second, func() (bool, error) {
		last = s.kubectlTry("get", "nodes")
		return last.Code == 0, nil
	})
	if err != nil || ok {
		return err
	}
	status, _ := s.docker("ps", "-a", "--filter", "name=kwok-"+s.Name+"-", "--format", "{{.Names}} {{.Status}}")
	api := s.logs("kwok-" + s.Name + "-kube-apiserver")
	return fmt.Errorf("simulated API did not become ready: %s\n%s%s", last.Stderr, status, api.Stderr)
}

func (s *Session) readyNode() error {
	if _, err := s.kubectl("apply", "-f", "/node.yaml"); err != nil {
		return err
	}
	if _, err := s.kubectl("wait", "--for=condition=Ready", "node/"+NodeName, "--timeout=60s"); err != nil {
		return err
	}
	resources := map[string]string{"cpu": "2", "memory": "4Gi", "pods": "110"}
	if err := s.patchNodeStatus(resources); err != nil {
		return err
	}
	nodeJSON, err := s.kubectl("get", "node", NodeName, "-o", "json")
	if err != nil {
		return err
	}
	if err := CheckNodeResources(nodeJSON, resources); err != nil {
		return err
	}
	return os.WriteFile(s.outPath("node.json"), nodeJSON, 0o644)
}

// checkIsolation requires the network and every control-plane container to be internal-only.
func (s *Session) checkIsolation() error {
	out, err := s.docker("network", "inspect", s.Network)
	if err != nil {
		return err
	}
	var networks []struct{ Internal bool }
	if err := json.Unmarshal(out, &networks); err != nil || len(networks) != 1 || !networks[0].Internal {
		return errors.New("cluster network is not internal")
	}
	for _, component := range []string{"etcd", "kube-apiserver", "kube-controller-manager", "kube-scheduler", "kwok-controller"} {
		if err := s.requireNetworks("kwok-"+s.Name+"-"+component, component, s.Network); err != nil {
			return err
		}
	}
	return nil
}

func (s *Session) requireNetworks(container, label string, want ...string) error {
	out, err := s.docker("inspect", container)
	if err != nil {
		return err
	}
	var data []struct {
		NetworkSettings struct{ Networks map[string]json.RawMessage }
	}
	if err := json.Unmarshal(out, &data); err != nil || len(data) != 1 {
		return fmt.Errorf("%s has an unexpected network", label)
	}
	got := data[0].NetworkSettings.Networks
	if len(got) != len(want) {
		return fmt.Errorf("%s has an unexpected network", label)
	}
	for _, name := range want {
		if _, ok := got[name]; !ok {
			return fmt.Errorf("%s has an unexpected network", label)
		}
	}
	return nil
}

// cleanup saves each container's log, then removes containers, images, the helper, the
// cluster and the network, reporting every removal that failed.
func (s *Session) cleanup(sh Commander, stage string, network, cluster, client bool) error {
	var failures []string
	remove := func(kind string, args ...string) {
		if result := sh.Try(args...); result.Code != 0 {
			failures = append(failures, kind+": "+strings.TrimSpace(string(result.Stderr)))
		}
	}
	for _, container := range s.Containers {
		os.WriteFile(s.outPath(container+".log"), []byte(sh.Try("docker", "logs", container).Output()), 0o644)
	}
	for i := len(s.Containers) - 1; i >= 0; i-- {
		remove("docker container", "docker", "rm", "-f", s.Containers[i])
	}
	for i := len(s.ImageTags) - 1; i >= 0; i-- {
		remove("docker image", "docker", "image", "rm", s.ImageTags[i])
	}
	if client {
		remove("docker", "docker", "rm", "-f", s.Client)
	}
	if cluster {
		remove(filepath.Join(stage, "kwokctl"), filepath.Join(stage, "kwokctl"), "--name", s.Name, "delete", "cluster")
	}
	if network {
		if result := sh.Try("docker", "network", "rm", s.Network); result.Code != 0 && !strings.Contains(string(result.Stderr), "not found") {
			failures = append(failures, "docker network: "+strings.TrimSpace(string(result.Stderr)))
		}
	}
	if len(failures) > 0 {
		return errors.New("cluster cleanup failed: " + strings.Join(failures, "; "))
	}
	return nil
}
