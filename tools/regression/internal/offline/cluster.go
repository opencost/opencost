package offline

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/opencost/opencost/tools/regression/internal/matrix"
	"github.com/opencost/opencost/tools/regression/internal/probe"
)

// ClusterOptions name the inputs of the offline cluster probe. Binaries are Linux builds.
type ClusterOptions struct {
	Root             string // tools/regression, which holds versions.json
	DockerHost       string
	DaemonSocket     string // the Docker daemon's own socket path, mounted into the controller
	SourceArchive    string
	StageDir         string
	Workspace        string
	LinuxArch        string
	Anchor           string
	Source           string
	Scenario         string
	AgentBinary      string
	CollectorFixture string
	ProbeCluster     string
	BingenExport     string
	BingenInspect    string
	NativeReplay     string
	OmitCPUUsage     bool
	ZeroCollectorCPU bool
	Shells           Shells
	Stdout           io.Writer
}

// Validate applies the rules that relate the options to each other.
func (o ClusterOptions) Validate() error {
	switch {
	case o.Source != "prometheus" && o.Source != "collector":
		return fmt.Errorf("invalid --source %q", o.Source)
	case o.LinuxArch != "amd64" && o.LinuxArch != "arm64":
		return fmt.Errorf("invalid --linux-arch %q", o.LinuxArch)
	case !isScenario(o.Scenario):
		return fmt.Errorf("invalid --scenario %q", o.Scenario)
	case (o.OmitCPUUsage && o.Source != "prometheus") || (o.ZeroCollectorCPU && o.Source != "collector") || (o.OmitCPUUsage && o.ZeroCollectorCPU):
		return errors.New("CPU controls apply only to their corresponding source")
	case !strings.HasPrefix(o.DockerHost, "unix://") || !strings.HasPrefix(o.DaemonSocket, "/"):
		return errors.New("Docker sockets must be local Unix paths")
	case o.BingenExport != "" && o.BingenInspect == "":
		return errors.New("--bingen-export requires --bingen-inspect")
	case o.Scenario == "collector-acquisition" && o.BingenInspect == "":
		return errors.New("collector acquisition requires --bingen-inspect")
	case o.BingenExport != "" && o.Scenario == "baseline" && o.NativeReplay == "":
		return errors.New("Bingen baseline requires the native replay agent")
	}
	return nil
}

func isScenario(name string) bool {
	for _, scenario := range matrix.AllScenarios() {
		if scenario == name {
			return true
		}
	}
	return false
}

// binaries maps each file the controller finds in the workspace to the Linux binary it is
// copied from; optional ones are left out when not given.
func (o ClusterOptions) binaries() map[string]string {
	all := map[string]string{
		"agent": o.AgentBinary, "collector-fixture": o.CollectorFixture, "probe-cluster": o.ProbeCluster,
		"bingen-export": o.BingenExport, "bingen-inspect": o.BingenInspect, "native-replay-agent": o.NativeReplay,
	}
	for name, path := range all {
		if path == "" {
			delete(all, name)
		}
	}
	return all
}

func flag(set bool) string { return strconv.Itoa(map[bool]int{false: 0, true: 1}[set]) }

// ClusterProbe runs probe-cluster in a controller container with no network. The controller
// reaches only the dedicated Docker daemon, through its mounted socket, and whatever it
// creates there is removed whether or not the scenario passed.
func ClusterProbe(o ClusterOptions) (err error) {
	if err := o.Validate(); err != nil {
		return err
	}
	paths := o.binaries()
	if o.AgentBinary == "" || o.CollectorFixture == "" || o.ProbeCluster == "" {
		return errors.New("--agent-binary, --collector-fixture and --probe-cluster are required")
	}
	paths["source"] = o.SourceArchive
	for name, path := range paths {
		resolved, err := filepath.Abs(path)
		if err == nil {
			_, err = os.Stat(resolved)
		}
		if err != nil {
			return err
		}
		paths[name] = resolved
	}
	source := paths["source"]
	delete(paths, "source")
	stage, err := filepath.Abs(o.StageDir)
	if err != nil {
		return err
	}
	if info, err := os.Stat(stage); err != nil || !info.IsDir() {
		return errors.New("stage-dir must exist")
	}
	workspace, err := newDirectory(o.Workspace)
	if err != nil {
		return err
	}
	versions, err := probe.LoadVersions(o.Root)
	if err != nil {
		return err
	}
	image := versions.Images["docker_cli"]
	suffix, err := token()
	if err != nil {
		return err
	}
	container, cluster := "opencost-controller-"+suffix, "r-"+suffix[:8]
	home, err := os.MkdirTemp("", "opencost-controller-docker-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(home)
	env := dockerEnv(home, o.DockerHost)
	docker, cleanup := o.Shells.Run(env, ""), o.Shells.Cleanup(env, "")
	creationAttempted := false
	defer func() {
		var errs []error
		if creationAttempted {
			errs = append(errs, removeController(cleanup, container), removeCluster(cleanup, cluster, workspace))
		}
		for name := range paths {
			if err := os.Remove(filepath.Join(workspace, name)); err != nil && !os.IsNotExist(err) {
				errs = append(errs, fmt.Errorf("removing temporary binary: %w", err))
			}
		}
		if cleanupErr := errors.Join(errs...); cleanupErr != nil {
			err = errors.Join(err, fmt.Errorf("cleanup failed: %w", cleanupErr))
		}
	}()
	for name, path := range paths {
		if err := copyExecutable(path, filepath.Join(workspace, name)); err != nil {
			return err
		}
	}
	if _, err := docker.Run("docker", "image", "inspect", image); err != nil {
		return err
	}
	creationAttempted = true
	if _, err := docker.Run("docker", "create", "--name", container, "--network", "none",
		"-v", o.DaemonSocket+":/var/run/docker.sock", "-v", stage+":/input/stage:ro", "-v", workspace+":"+workspace,
		"-e", "WORKSPACE="+workspace, "-e", "ARCH="+o.LinuxArch, "-e", "ANCHOR="+o.Anchor, "-e", "SOURCE="+o.Source,
		"-e", "SCENARIO="+o.Scenario, "-e", "RUN_ID="+suffix[:8],
		"-e", "OMIT_CPU_USAGE="+flag(o.OmitCPUUsage), "-e", "ZERO_COLLECTOR_CPU="+flag(o.ZeroCollectorCPU),
		"-e", "BINGEN_EXPORT="+flag(o.BingenExport != ""), "-e", "BINGEN_INSPECT="+flag(o.BingenInspect != ""),
		"-e", "NATIVE_REPLAY_AGENT="+flag(o.NativeReplay != ""), image, "/bin/sh", "-c", controllerScript); err != nil {
		return err
	}
	inspection, err := docker.Run("docker", "inspect", container)
	if err != nil {
		return err
	}
	if !hasOnlyNoneNetwork(inspection) {
		return errors.New("controller has an unexpected network")
	}
	if _, err := docker.Run("docker", "cp", source, container+":/tmp/source.tar"); err != nil {
		return err
	}
	start := docker.Try("docker", "start", "-a", container)
	io.WriteString(o.Stdout, start.Output())
	if start.Code != 0 {
		return fmt.Errorf("controller exited with %d", start.Code)
	}
	return nil
}

func removeController(docker probe.Commander, container string) error {
	docker.Try("docker", "stop", "--time", "60", container)
	return removeIfPresent(docker, "container", []string{"rm", "-f", container}, container)
}

// removeCluster removes what probe-cluster created for cluster that it did not get to remove,
// keeping each leftover container's logs as evidence.
func removeCluster(docker probe.Commander, cluster, workspace string) error {
	var errs []error
	listing := docker.Try("docker", "ps", "-a", "--format", "{{.Names}}")
	if listing.Code != 0 {
		errs = append(errs, fmt.Errorf("listing cluster containers: %s", strings.TrimSpace(string(listing.Stderr))))
	} else {
		for _, name := range strings.Fields(string(listing.Stdout)) {
			if !strings.HasPrefix(name, cluster+"-") && !strings.HasPrefix(name, "kwok-"+cluster+"-") {
				continue
			}
			logs := docker.Try("docker", "logs", name)
			errs = append(errs, os.WriteFile(filepath.Join(workspace, name+"-recovery.log"), append(logs.Stdout, logs.Stderr...), 0o644))
			if result := docker.Try("docker", "rm", "-f", name); result.Code != 0 {
				errs = append(errs, fmt.Errorf("cluster container: %s", strings.TrimSpace(string(result.Stderr))))
			}
		}
	}
	errs = append(errs,
		removeIfPresent(docker, "network", []string{"network", "rm", "kwok-" + cluster}, "kwok-"+cluster),
		removeIfPresent(docker, "image", []string{"image", "rm", cluster + "-agent:local"}, cluster+"-agent:local"))
	leftovers, _ := filepath.Glob(filepath.Join(workspace, "opencost-regression-cluster-*"))
	for _, path := range leftovers {
		if info, err := os.Lstat(path); err == nil && info.IsDir() {
			errs = append(errs, os.RemoveAll(path))
		}
	}
	return errors.Join(errs...)
}
