package offline

import (
	"encoding/xml"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/opencost/opencost/tools/regression/internal/fakeshell"
	"github.com/opencost/opencost/tools/regression/internal/probe"
)

func fail(stderr string) probe.Result { return probe.Result{Code: 1, Stderr: []byte(stderr)} }

func allPassing() string {
	var tsv strings.Builder
	for _, name := range UnitChecks() {
		tsv.WriteString(name + "\t0\n")
	}
	return tsv.String()
}

func TestScriptsAreValidShell(t *testing.T) {
	for name, script := range map[string]string{"unit": unitScript, "controller": controllerScript} {
		command := exec.Command("sh", "-n")
		if name == "unit" {
			command = exec.Command("bash", "-n")
		}
		command.Stdin = strings.NewReader(script)
		if out, err := command.CombinedOutput(); err != nil {
			t.Errorf("%s script: %v\n%s", name, err, out)
		}
	}
}

func TestParseStatusesRequiresEveryCheckExactlyOnce(t *testing.T) {
	complete := allPassing()
	lines := strings.Split(strings.TrimSpace(complete), "\n")
	tests := []struct {
		name, tsv string
		ok        bool
	}{
		{"complete", complete, true},
		{"missing check", strings.Join(lines[1:], "\n"), false},
		{"duplicated check", complete + lines[0] + "\n", false},
		{"unknown check", complete + "surprise\t0\n", false},
		{"one replaced by another", strings.Replace(complete, "format\t0", "format2\t0", 1), false},
		{"malformed line", complete + "garbage\n", false},
		{"non-numeric status", strings.Replace(complete, "format\t0", "format\tx", 1), false},
		{"empty", "", false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			statuses, err := parseStatuses(test.tsv)
			if (err == nil) != test.ok {
				t.Fatalf("err %v, want ok=%v", err, test.ok)
			}
			if test.ok && len(statuses) != len(UnitChecks()) {
				t.Fatalf("%d statuses", len(statuses))
			}
		})
	}
}

func TestJUnitCountsFailuresAndNamesThem(t *testing.T) {
	suite := junit([]status{{"format", 0}, {"test-core", 1}, {"vet-core", 3}})
	if suite.Tests != 3 || suite.Failures != 2 {
		t.Fatalf("tests %d failures %d", suite.Tests, suite.Failures)
	}
	path := filepath.Join(t.TempDir(), "junit.xml")
	if err := writeJUnit(path, suite); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(path)
	var back testSuite
	if err := xml.Unmarshal(data, &back); err != nil || !strings.HasPrefix(string(data), "<?xml") {
		t.Fatalf("report %q: %v", data, err)
	}
	if back.Cases[1].Failure == nil || back.Cases[1].Failure.Message != "test-core failed; see its log" || back.Cases[0].Failure != nil {
		t.Fatalf("cases %+v", back.Cases)
	}
}

func repoRoot(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	os.WriteFile(filepath.Join(root, "versions.json"), []byte(`{"images":{"go":"golang:1","docker_cli":"docker:cli"}}`), 0o644)
	return root
}

type unitFixture struct {
	docker *fakeshell.Shell
	opts   UnitOptions
	out    string
	status string
}

func newUnitFixture(t *testing.T) *unitFixture {
	t.Helper()
	work := t.TempDir()
	source, cache := filepath.Join(work, "source.tar"), filepath.Join(work, "cache")
	os.WriteFile(source, []byte("tar"), 0o644)
	os.Mkdir(cache, 0o755)
	f := &unitFixture{docker: &fakeshell.Shell{}, status: allPassing(), out: filepath.Join(work, "out")}
	f.docker.Respond = func(command string) probe.Result {
		if strings.HasPrefix(command, "docker cp opencost-unit-") {
			os.WriteFile(filepath.Join(f.out, "status.tsv"), []byte(f.status), 0o644)
		}
		return probe.Result{}
	}
	f.opts = UnitOptions{Root: repoRoot(t), DockerHost: "unix:///var/run/docker.sock", SourceArchive: source, ModuleCache: cache, Output: f.out,
		Shells: Shells{Run: f.docker.Factory(), Cleanup: f.docker.Factory()}, Stdout: &strings.Builder{}}
	return f
}

func readJUnit(t *testing.T, dir string) testSuite {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "junit.xml"))
	if err != nil {
		t.Fatal(err)
	}
	var suite testSuite
	if err := xml.Unmarshal(data, &suite); err != nil {
		t.Fatal(err)
	}
	return suite
}

func TestUnitProbeRunsOfflineContainerAndRemovesIt(t *testing.T) {
	f := newUnitFixture(t)
	if err := UnitProbe(f.opts); err != nil {
		t.Fatal(err)
	}
	create := ""
	for _, command := range f.docker.Commands() {
		if strings.HasPrefix(command, "docker create") {
			create = command
		}
	}
	for _, required := range []string{"--network none", "GOPROXY=off", "GOSUMDB=off", "GOTOOLCHAIN=local", "GOFLAGS=-mod=readonly", "golang:1 /bin/bash -c"} {
		if !strings.Contains(create, required) {
			t.Errorf("create %q lacks %q", create, required)
		}
	}
	if f.docker.Count("docker rm -f opencost-unit-") != 1 {
		t.Errorf("container not removed: %v", f.docker.Commands())
	}
	if suite := readJUnit(t, f.out); suite.Tests != len(UnitChecks()) || suite.Failures != 0 {
		t.Errorf("suite %+v", suite)
	}
	if env := strings.Join(f.docker.Calls[0].Env, " "); strings.Contains(env, "HOME="+os.Getenv("HOME")+" ") || !strings.Contains(env, "DOCKER_HOST=unix:///var/run/docker.sock") {
		t.Errorf("docker environment %q", env)
	}
}

func TestUnitProbeFailsOnAFailedCheckButKeepsEvidence(t *testing.T) {
	f := newUnitFixture(t)
	f.status = strings.Replace(allPassing(), "vet-core\t0", "vet-core\t1", 1)
	err := UnitProbe(f.opts)
	if err == nil || !strings.Contains(err.Error(), "offline unit probe failed; see retained logs") {
		t.Fatalf("error %v", err)
	}
	if suite := readJUnit(t, f.out); suite.Failures != 1 || suite.Cases[len(suite.Cases)-1].Name == "probe-error" {
		t.Errorf("suite %+v", suite)
	}
	if f.docker.Count("docker rm -f") != 1 {
		t.Error("container not removed after a failed check")
	}
}

func TestUnitProbeFailsWhenContainerExitsNonzeroEvenIfAllChecksPassed(t *testing.T) {
	f := newUnitFixture(t)
	respond := f.docker.Respond
	f.docker.Respond = func(command string) probe.Result {
		if strings.HasPrefix(command, "docker start -a") {
			return fail("oom killed")
		}
		return respond(command)
	}
	if err := UnitProbe(f.opts); err == nil || !strings.Contains(err.Error(), "offline unit probe failed") {
		t.Fatalf("error %v", err)
	}
}

func TestUnitProbeWritesProbeErrorReport(t *testing.T) {
	tests := []struct {
		name   string
		answer func(f *unitFixture, command string) probe.Result
		want   string
	}{
		{"image not staged", func(f *unitFixture, c string) probe.Result {
			if strings.HasPrefix(c, "docker image inspect") {
				return fail("no such image")
			}
			return probe.Result{}
		}, "no such image"},
		{"checks not all reported", func(f *unitFixture, c string) probe.Result {
			if strings.HasPrefix(c, "docker cp opencost-unit-") {
				os.WriteFile(filepath.Join(f.out, "status.tsv"), []byte("network\t0\n"), 0o644)
			}
			return probe.Result{}
		}, "did not report every required check exactly once"},
		{"container removal fails", func(f *unitFixture, c string) probe.Result {
			if strings.HasPrefix(c, "docker cp opencost-unit-") {
				os.WriteFile(filepath.Join(f.out, "status.tsv"), []byte(f.status), 0o644)
			}
			if strings.HasPrefix(c, "docker rm") {
				return fail("device busy")
			}
			return probe.Result{}
		}, "failed to remove unit test container: device busy"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newUnitFixture(t)
			f.docker.Respond = func(command string) probe.Result { return test.answer(f, command) }
			err := UnitProbe(f.opts)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error %v, want %q", err, test.want)
			}
			if suite := readJUnit(t, f.out); suite.Failures == 0 {
				t.Errorf("a failed probe left a passing report: %+v", suite)
			}
		})
	}
}

func TestUnitProbeInputRefusals(t *testing.T) {
	tests := map[string]func(*UnitOptions){
		"tcp daemon":        func(o *UnitOptions) { o.DockerHost = "tcp://h:2375" },
		"missing archive":   func(o *UnitOptions) { o.SourceArchive = filepath.Join(o.SourceArchive, "..", "none") },
		"archive directory": func(o *UnitOptions) { o.SourceArchive = o.ModuleCache },
		"missing cache":     func(o *UnitOptions) { o.ModuleCache = filepath.Join(o.ModuleCache, "none") },
		"cache is a file":   func(o *UnitOptions) { o.ModuleCache = o.SourceArchive },
		"existing output":   func(o *UnitOptions) { o.Output = o.ModuleCache },
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			f := newUnitFixture(t)
			change(&f.opts)
			if err := UnitProbe(f.opts); err == nil {
				t.Fatal("input accepted")
			}
			if f.docker.Count("docker") != 0 {
				t.Errorf("ran docker despite the refusal: %v", f.docker.Commands())
			}
		})
	}
}

func TestClusterOptionsValidate(t *testing.T) {
	valid := ClusterOptions{DockerHost: "unix:///x", DaemonSocket: "/var/run/docker.sock", LinuxArch: "amd64", Source: "prometheus", Scenario: "baseline"}
	tests := []struct {
		name   string
		change func(*ClusterOptions)
		want   string
	}{
		{"valid", func(*ClusterOptions) {}, ""},
		{"unknown source", func(o *ClusterOptions) { o.Source = "x" }, `invalid --source "x"`},
		{"unknown architecture", func(o *ClusterOptions) { o.LinuxArch = "386" }, `invalid --linux-arch "386"`},
		{"unknown scenario", func(o *ClusterOptions) { o.Scenario = "nope" }, `invalid --scenario "nope"`},
		{"omit cpu on collector", func(o *ClusterOptions) { o.Source, o.OmitCPUUsage = "collector", true }, "CPU controls apply only to their corresponding source"},
		{"zero collector cpu on prometheus", func(o *ClusterOptions) { o.ZeroCollectorCPU = true }, "CPU controls apply only to their corresponding source"},
		{"both cpu controls", func(o *ClusterOptions) { o.OmitCPUUsage, o.ZeroCollectorCPU = true, true }, "CPU controls apply only to their corresponding source"},
		{"tcp daemon", func(o *ClusterOptions) { o.DockerHost = "tcp://h:1" }, "Docker sockets must be local Unix paths"},
		{"relative daemon socket", func(o *ClusterOptions) { o.DaemonSocket = "docker.sock" }, "Docker sockets must be local Unix paths"},
		{"export without inspector", func(o *ClusterOptions) { o.BingenExport = "e" }, "--bingen-export requires --bingen-inspect"},
		{"acquisition without inspector", func(o *ClusterOptions) { o.Scenario = "collector-acquisition" }, "collector acquisition requires --bingen-inspect"},
		{"baseline export without replay agent", func(o *ClusterOptions) { o.BingenExport, o.BingenInspect = "e", "i" }, "Bingen baseline requires the native replay agent"},
		{"baseline export with replay agent", func(o *ClusterOptions) { o.BingenExport, o.BingenInspect, o.NativeReplay = "e", "i", "n" }, ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			o := valid
			test.change(&o)
			err := o.Validate()
			if got := ""; err != nil {
				got = err.Error()
				if got != test.want {
					t.Fatalf("error %q, want %q", got, test.want)
				}
			} else if test.want != "" {
				t.Fatalf("accepted, want %q", test.want)
			}
		})
	}
}

type clusterFixture struct {
	docker    *fakeshell.Shell
	opts      ClusterOptions
	workspace string
	networks  string
	leftovers string
}

func newClusterFixture(t *testing.T) *clusterFixture {
	t.Helper()
	dir := t.TempDir()
	f := &clusterFixture{docker: &fakeshell.Shell{}, workspace: filepath.Join(dir, "workspace"), networks: `[{"NetworkSettings":{"Networks":{"none":{}}}}]`}
	for _, name := range []string{"source.tar", "agent", "fixture", "probe-cluster", "inspect"} {
		os.WriteFile(filepath.Join(dir, name), []byte(name), 0o644)
	}
	os.Mkdir(filepath.Join(dir, "stage"), 0o755)
	f.docker.Respond = func(command string) probe.Result {
		switch {
		case strings.HasPrefix(command, "docker inspect opencost-controller-"):
			return probe.Result{Stdout: []byte(f.networks)}
		case strings.HasPrefix(command, "docker ps -a"):
			return probe.Result{Stdout: []byte(f.leftovers)}
		case strings.HasPrefix(command, "docker logs "):
			return probe.Result{Stdout: []byte("logs of " + command)}
		}
		return probe.Result{}
	}
	f.opts = ClusterOptions{Root: repoRoot(t), DockerHost: "unix:///var/run/docker.sock", DaemonSocket: "/var/run/docker.sock",
		SourceArchive: filepath.Join(dir, "source.tar"), StageDir: filepath.Join(dir, "stage"), Workspace: f.workspace, LinuxArch: "arm64",
		Anchor: "2026-12-16T00:00:00Z", Source: "collector", Scenario: "network-cost", AgentBinary: filepath.Join(dir, "agent"),
		CollectorFixture: filepath.Join(dir, "fixture"), ProbeCluster: filepath.Join(dir, "probe-cluster"), BingenInspect: filepath.Join(dir, "inspect"),
		Shells: Shells{Run: f.docker.Factory(), Cleanup: f.docker.Factory()}, Stdout: &strings.Builder{}}
	return f
}

func (f *clusterFixture) command(prefix string) string {
	for _, command := range f.docker.Commands() {
		if strings.HasPrefix(command, prefix) {
			return command
		}
	}
	return ""
}

func TestClusterProbeStartsNetworklessControllerWithPlainInputs(t *testing.T) {
	f := newClusterFixture(t)
	if err := ClusterProbe(f.opts); err != nil {
		t.Fatal(err)
	}
	create := f.command("docker create")
	for _, required := range []string{"--network none", "-v /var/run/docker.sock:/var/run/docker.sock", "/input/stage:ro", "-e ARCH=arm64",
		"-e SOURCE=collector", "-e SCENARIO=network-cost", "-e BINGEN_INSPECT=1", "-e BINGEN_EXPORT=0", "-e OMIT_CPU_USAGE=0", "-e NATIVE_REPLAY_AGENT=0", "docker:cli /bin/sh -c"} {
		if !strings.Contains(create, required) {
			t.Errorf("create %q lacks %q", create, required)
		}
	}
	if f.command("docker cp ") == "" || !strings.Contains(f.command("docker cp "), ":/tmp/source.tar") {
		t.Errorf("source archive was not copied in: %v", f.docker.Commands())
	}
	if entries, _ := os.ReadDir(f.workspace); len(entries) != 0 {
		t.Errorf("temporary binaries left in the workspace: %v", entries)
	}
	if f.docker.Count("docker rm -f opencost-controller-") != 1 {
		t.Errorf("controller not removed: %v", f.docker.Commands())
	}
}

func TestClusterProbeRefusesControllerWithNetwork(t *testing.T) {
	f := newClusterFixture(t)
	f.networks = `[{"NetworkSettings":{"Networks":{"none":{},"bridge":{}}}}]`
	err := ClusterProbe(f.opts)
	if err == nil || !strings.Contains(err.Error(), "controller has an unexpected network") {
		t.Fatalf("error %v", err)
	}
	if f.command("docker start") != "" {
		t.Error("started a controller that has a network")
	}
	if f.docker.Count("docker rm -f opencost-controller-") != 1 {
		t.Error("controller not removed")
	}
}

func TestClusterProbeRemovesWhatTheScenarioLeftBehind(t *testing.T) {
	f := newClusterFixture(t)
	f.leftovers = "unrelated\nr-0-client\n"
	respond := f.docker.Respond
	var cluster string
	f.docker.Respond = func(command string) probe.Result {
		if strings.HasPrefix(command, "docker create") {
			cluster = "r-" + strings.TrimPrefix(strings.Fields(strings.SplitN(command, "RUN_ID=", 2)[1])[0], "")
			f.leftovers = "unrelated\n" + cluster + "-client\nkwok-" + cluster + "-etcd\nr-other-client\n"
		}
		if strings.HasPrefix(command, "docker start -a") {
			os.MkdirAll(filepath.Join(f.workspace, "opencost-regression-cluster-x", "kwok"), 0o755)
			return fail("scenario failed")
		}
		return respond(command)
	}
	err := ClusterProbe(f.opts)
	if err == nil || !strings.Contains(err.Error(), "controller exited with 1") {
		t.Fatalf("error %v", err)
	}
	for _, removed := range []string{"docker rm -f " + cluster + "-client", "docker rm -f kwok-" + cluster + "-etcd"} {
		if f.command(removed) == "" {
			t.Errorf("missing %q in %v", removed, f.docker.Commands())
		}
	}
	if f.command("docker rm -f unrelated") != "" || f.command("docker rm -f r-other-client") != "" {
		t.Errorf("removed a container this run does not own: %v", f.docker.Commands())
	}
	if _, err := os.Stat(filepath.Join(f.workspace, cluster+"-client-recovery.log")); err != nil {
		t.Errorf("no recovery log kept: %v", err)
	}
	if _, err := os.Stat(filepath.Join(f.workspace, "opencost-regression-cluster-x")); err == nil {
		t.Error("probe workspace survived")
	}
}

func TestClusterProbeReportsCleanupFailure(t *testing.T) {
	f := newClusterFixture(t)
	respond := f.docker.Respond
	f.docker.Respond = func(command string) probe.Result {
		if strings.HasPrefix(command, "docker rm -f opencost-controller-") {
			return fail("device busy")
		}
		return respond(command)
	}
	err := ClusterProbe(f.opts)
	if err == nil || !strings.Contains(err.Error(), "cleanup failed") || !strings.Contains(err.Error(), "device busy") {
		t.Fatalf("error %v", err)
	}
}

func TestClusterProbeInputRefusals(t *testing.T) {
	tests := map[string]func(*ClusterOptions){
		"missing agent":      func(o *ClusterOptions) { o.AgentBinary = "" },
		"missing fixture":    func(o *ClusterOptions) { o.CollectorFixture = "" },
		"missing probe":      func(o *ClusterOptions) { o.ProbeCluster = "" },
		"absent binary":      func(o *ClusterOptions) { o.AgentBinary += ".none" },
		"absent archive":     func(o *ClusterOptions) { o.SourceArchive += ".none" },
		"absent stage":       func(o *ClusterOptions) { o.StageDir += ".none" },
		"existing workspace": func(o *ClusterOptions) { o.Workspace = o.StageDir },
		"invalid options":    func(o *ClusterOptions) { o.Scenario = "nope" },
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			f := newClusterFixture(t)
			change(&f.opts)
			if err := ClusterProbe(f.opts); err == nil {
				t.Fatal("input accepted")
			}
			if f.docker.Count("docker") != 0 {
				t.Errorf("ran docker despite the refusal: %v", f.docker.Commands())
			}
		})
	}
}
