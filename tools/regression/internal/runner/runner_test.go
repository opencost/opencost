package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/opencost/opencost/tools/regression/internal/matrix"
	"github.com/opencost/opencost/tools/regression/internal/offline"
)

var testNow = time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)

const testAnchor = "2026-12-16T00:00:00Z"

// fakeSteps stands in for the Docker probes. Its cluster checks behave as passing ones do:
// they leave a result directory, the Bingen verdicts matrix.json requires of them, and for a
// negative control the validator's failure with the restored request and cost.
type fakeSteps struct {
	mu          sync.Mutex
	archive     string
	manifest    string
	unit        []offline.UnitOptions
	clusters    []offline.ClusterOptions
	bingen      map[string][]matrix.BingenResult
	snapshotErr error
	notBuilt    string
	cluster     func(ctx context.Context, o offline.ClusterOptions) error
}

func newFakeSteps(t *testing.T, m *matrix.Matrix) *fakeSteps {
	t.Helper()
	f := &fakeSteps{bingen: map[string][]matrix.BingenResult{}}
	for _, c := range m.Cases {
		for _, source := range c.Owners {
			name := matrix.CheckNames(c, source)[0]
			for _, output := range c.BingenOutputs {
				f.bingen[name] = append(f.bingen[name], matrix.BingenResult{Output: output, Source: source, Status: matrix.StatusPassed, Detail: "fixture matched"})
			}
		}
	}
	return f
}

func (f *fakeSteps) steps() Steps {
	return Steps{
		Snapshot: func(_ context.Context, log io.Writer, archive, manifest string) error {
			f.archive, f.manifest = archive, manifest
			if f.snapshotErr != nil {
				return f.snapshotErr
			}
			return errors.Join(os.WriteFile(archive, nil, 0o644), os.WriteFile(manifest, []byte("{}\n"), 0o644))
		},
		Unit: func(_ context.Context, _ io.Writer, o offline.UnitOptions) error {
			f.unit = append(f.unit, o)
			if err := os.Mkdir(o.Output, 0o755); err != nil {
				return err
			}
			for _, binary := range []string{"opencost", "opencost-native-replay", "collector-fixture", "bingen-export", "bingen-inspect", "probe-cluster"} {
				if binary == f.notBuilt {
					continue
				}
				if err := os.WriteFile(filepath.Join(o.Output, binary), []byte("#!/bin/sh\n"), 0o755); err != nil {
					return err
				}
			}
			return nil
		},
		Cluster: func(ctx context.Context, log io.Writer, o offline.ClusterOptions) error {
			f.mu.Lock()
			f.clusters = append(f.clusters, o)
			f.mu.Unlock()
			name := filepath.Base(o.Workspace)
			result := filepath.Join(o.Workspace, "result")
			if err := os.MkdirAll(result, 0o755); err != nil {
				return err
			}
			if outputs, ok := f.bingen[name]; ok {
				if err := writeJSON(filepath.Join(result, "bingen-results.json"), map[string]any{"results": outputs}); err != nil {
					return err
				}
			}
			if f.cluster != nil {
				if err := f.cluster(ctx, o); err != nil {
					return err
				}
			}
			if o.OmitCPUUsage || o.ZeroCollectorCPU {
				if err := writeControl(result, "pod-uid", 0, 0.5, 0.37933); err != nil {
					return err
				}
				io.WriteString(log, "cpuCoreUsageAverage: "+NegativeCPUError+"\n")
				return errors.New("controller exited with 1")
			}
			return nil
		},
	}
}

func (f *fakeSteps) clusterNames() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var names []string
	for _, o := range f.clusters {
		names = append(names, filepath.Base(o.Workspace))
	}
	return names
}

// writeControl writes the allocation and scenario a baseline negative control leaves.
func writeControl(dir, podUID string, usage, request, cost float64) error {
	allocation := map[string]any{"code": 200, "data": []any{map[string]any{
		"default/pod-000000 " + podUID + "/container-0": map[string]any{
			"name": "default/pod-000000 " + podUID + "/container-0", "cpuCoreUsageAverage": usage,
			"cpuCoreRequestAverage": request, "cpuCost": cost,
		},
	}}}
	return errors.Join(writeJSON(filepath.Join(dir, "allocation.json"), allocation),
		writeJSON(filepath.Join(dir, "scenario.json"), map[string]any{"anchor": testAnchor, "podUid": podUID}))
}

type env struct {
	o      Options
	root   string
	output string
	stdout *bytes.Buffer
	steps  *fakeSteps
	matrix *matrix.Matrix
}

// newEnv makes a checkout holding a copy of the real matrix.json, edited by edit, and a
// workspace with a staged directory and module cache.
func newEnv(t *testing.T, edit func(m *matrix.Matrix)) *env {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "matrix.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m matrix.Matrix
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatal(err)
	}
	if edit != nil {
		edit(&m)
	}
	root := t.TempDir()
	tools := filepath.Join(root, "tools", "regression")
	if err := os.MkdirAll(tools, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(filepath.Join(tools, "matrix.json"), m); err != nil {
		t.Fatal(err)
	}
	workspace := t.TempDir()
	for _, dir := range []string{"stage", "go-modules"} {
		if err := os.Mkdir(filepath.Join(workspace, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	e := &env{root: root, output: filepath.Join(workspace, "results"), stdout: &bytes.Buffer{}, matrix: &m}
	e.steps = newFakeSteps(t, &m)
	e.o = Options{
		RepoRoot: root, DockerHost: "unix:///var/run/docker.sock", DaemonSocket: "/var/run/docker.sock",
		StageDir: filepath.Join(workspace, "stage"), ModuleCache: filepath.Join(workspace, "go-modules"),
		Workspace: workspace, Output: e.output, LinuxArch: "amd64", Stdout: e.stdout,
		Now: func() time.Time { return testNow },
	}
	return e
}

func (e *env) run(t *testing.T, ctx context.Context) error {
	t.Helper()
	e.o.Steps = e.steps.steps()
	return Run(ctx, e.o)
}

func (e *env) checks(t *testing.T) []matrix.Check {
	t.Helper()
	checks, err := matrix.ReadChecks(filepath.Join(e.output, "checks.json"))
	if err != nil {
		t.Fatal(err)
	}
	return checks
}

func byName(checks []matrix.Check) map[string]matrix.Check {
	out := map[string]matrix.Check{}
	for _, c := range checks {
		out[c.Name] = c
	}
	return out
}

func junitCounts(t *testing.T, path string) (tests, failures int) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var suite struct {
		Tests    int `xml:"tests,attr"`
		Failures int `xml:"failures,attr"`
	}
	if err := xml.Unmarshal(data, &suite); err != nil {
		t.Fatal(err)
	}
	return suite.Tests, suite.Failures
}

// Source: regression_local.py argument checks, each a parser error before anything ran.
func TestRunRefusesOptions(t *testing.T) {
	tests := []struct {
		name  string
		setup func(t *testing.T, e *env)
		want  string
	}{
		{"tcp docker host", func(t *testing.T, e *env) { e.o.DockerHost = "tcp://127.0.0.1:2375" }, "docker-host must be a Unix socket URI"},
		{"unknown architecture", func(t *testing.T, e *env) { e.o.LinuxArch = "386" }, `invalid --linux-arch "386"`},
		{"missing workspace", func(t *testing.T, e *env) { e.o.Workspace = filepath.Join(e.o.Workspace, "absent") },
			"output must be a new directory inside an existing Docker-visible workspace"},
		{"output is the workspace", func(t *testing.T, e *env) { e.o.Output = e.o.Workspace },
			"output must be a new directory inside an existing Docker-visible workspace"},
		{"output beside the workspace", func(t *testing.T, e *env) { e.o.Output = filepath.Join(t.TempDir(), "results") },
			"output must be a new directory inside an existing Docker-visible workspace"},
		{"output through a link leaving the workspace", func(t *testing.T, e *env) {
			if err := os.Symlink(t.TempDir(), filepath.Join(e.o.Workspace, "elsewhere")); err != nil {
				t.Fatal(err)
			}
			e.o.Output = filepath.Join(e.o.Workspace, "elsewhere", "results")
		}, "output must be a new directory inside an existing Docker-visible workspace"},
		{"output named outside the workspace through a link into it", func(t *testing.T, e *env) {
			link := filepath.Join(t.TempDir(), "workspace")
			if err := os.Symlink(e.o.Workspace, link); err != nil {
				t.Fatal(err)
			}
			e.o.Output = filepath.Join(link, "results")
		}, "output must be a new directory inside an existing Docker-visible workspace"},
		{"output inside the working tree", func(t *testing.T, e *env) {
			e.o.Workspace = e.root
			e.o.Output = filepath.Join(e.root, "results")
		}, "output must be outside the working tree"},
		{"missing stage", func(t *testing.T, e *env) { e.o.StageDir = filepath.Join(e.o.Workspace, "absent") }, "stage-dir and module-cache must exist"},
		{"missing module cache", func(t *testing.T, e *env) { e.o.ModuleCache = filepath.Join(e.o.Workspace, "absent") }, "stage-dir and module-cache must exist"},
		{"existing output", func(t *testing.T, e *env) {
			if err := os.Mkdir(e.output, 0o755); err != nil {
				t.Fatal(err)
			}
		}, "output must be a new directory"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			e := newEnv(t, nil)
			test.setup(t, e)
			err := e.run(t, context.Background())
			var usage UsageError
			if !errors.As(err, &usage) || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("err %v, want a usage error containing %q", err, test.want)
			}
			if e.steps.archive != "" || len(e.steps.clusters) > 0 {
				t.Fatal("a refused run started a step")
			}
			if _, err := os.Stat(filepath.Join(e.o.Output, "checks.json")); err == nil {
				t.Fatal("a refused run wrote a report")
			}
		})
	}
}

// Source: regression_local.py main, which ran every looped scenario for both sources (the
// two tenancy worlds for Prometheus only), the backend-error and acquisition diagnostics, and
// a negative control and restored run per source.
func TestClusterPlan(t *testing.T) {
	plan := clusterPlan()
	var all []clusterCheck
	for _, group := range plan {
		all = append(all, group...)
	}
	// 38 looped scenarios for two sources, less the two Prometheus-only worlds, plus the two
	// single-source diagnostics and two pairs of controls.
	if len(all) != 80 {
		t.Fatalf("%d cluster checks, want 80", len(all))
	}
	names := map[string]clusterCheck{}
	for _, c := range all {
		if _, ok := names[c.name]; ok {
			t.Fatalf("duplicate check %s", c.name)
		}
		names[c.name] = c
	}
	first := []string{"cluster-prometheus", "cluster-collector", "cluster-prometheus-usage-equal", "cluster-collector-usage-equal"}
	for i, name := range first {
		if all[i].name != name {
			t.Errorf("check %d is %s, want %s", i, all[i].name, name)
		}
	}
	last := plan[len(plan)-2:]
	for i, source := range []string{"prometheus", "collector"} {
		want := []string{"cluster-" + source + "-negative-cpu", "cluster-" + source + "-restored-cpu"}
		if len(last[i]) != 2 || last[i][0].name != want[0] || last[i][1].name != want[1] {
			t.Errorf("anchor group %v, want %v sharing one anchor", last[i], want)
		}
	}
	tests := []struct {
		name                                         string
		source, scenario                             string
		export, inspect, native, omit, zero, concurr bool
		expectedError                                string
	}{
		{"cluster-prometheus", "prometheus", "baseline", true, true, true, false, false, true, ""},
		{"cluster-collector", "collector", "baseline", true, true, true, false, false, true, ""},
		{"cluster-prometheus-network-cost", "prometheus", "network-cost", true, true, false, false, false, false, ""},
		{"cluster-collector-network-cost", "collector", "network-cost", true, true, false, false, false, false, ""},
		{"cluster-collector-usage-equal", "collector", "usage-equal", false, false, false, false, false, false, ""},
		{"cluster-prometheus-world-tenancy-colliding", "prometheus", "world-tenancy-colliding", false, false, false, false, false, false, ""},
		{"cluster-prometheus-world-tenancy-custom-label", "prometheus", "world-tenancy-custom-label", false, false, false, false, false, false, ""},
		{"cluster-collector-world-csv-new-day", "collector", "world-csv-new-day", false, false, false, false, false, false, ""},
		{"cluster-prometheus-backend-error", "prometheus", "prometheus-backend-error", false, false, false, false, false, false, ""},
		{"cluster-collector-collector-acquisition", "collector", "collector-acquisition", false, true, false, false, false, false, ""},
		{"cluster-prometheus-negative-cpu", "prometheus", "baseline", false, false, false, true, false, false, "expected 0.25000 within 1e-06, got 0.0"},
		{"cluster-prometheus-restored-cpu", "prometheus", "baseline", false, false, false, false, false, false, ""},
		{"cluster-collector-negative-cpu", "collector", "baseline", false, false, false, false, true, false, "expected 0.25000 within 1e-06, got 0.0"},
		{"cluster-collector-restored-cpu", "collector", "baseline", false, false, false, false, false, false, ""},
	}
	for _, test := range tests {
		c, ok := names[test.name]
		if !ok {
			t.Errorf("%s is not planned", test.name)
			continue
		}
		got := []any{c.source, c.scenario, c.bingenExport, c.bingenInspect, c.nativeReplay, c.omitCPUUsage, c.zeroCollectorCPU, c.concurrent, c.expectedError}
		want := []any{test.source, test.scenario, test.export, test.inspect, test.native, test.omit, test.zero, test.concurr, test.expectedError}
		if !slices.Equal(got, want) {
			t.Errorf("%s: got %v, want %v", test.name, got, want)
		}
	}
	for _, name := range []string{"cluster-collector-world-tenancy-colliding", "cluster-collector-world-tenancy-custom-label"} {
		if _, ok := names[name]; ok {
			t.Errorf("%s is planned, but one Collector store holds one cluster", name)
		}
	}
}

// Every check an implemented matrix case names must be one the runner starts, or the case can
// only ever be missing.
func TestClusterPlanCoversTheMatrix(t *testing.T) {
	m, err := matrix.Load(filepath.Join("..", "..", "matrix.json"))
	if err != nil {
		t.Fatal(err)
	}
	planned := map[string]bool{}
	for _, group := range clusterPlan() {
		for _, c := range group {
			planned[c.name] = true
		}
	}
	for _, c := range m.Cases {
		if c.Status != matrix.StatusImplemented {
			continue
		}
		for _, source := range c.Owners {
			for _, name := range matrix.CheckNames(c, source) {
				if !planned[name] {
					t.Errorf("case %s/%s needs %s, which is not planned", c.ID, source, name)
				}
			}
		}
	}
}

// Source: regression_local.py main end to end: snapshot, offline unit probe, the cluster
// checks with their inputs, derived matrix results, the gate and the reports.
func TestRunPassesWhenEveryCheckPasses(t *testing.T) {
	e := newEnv(t, nil)
	if err := e.run(t, context.Background()); err != nil {
		t.Fatalf("Run: %v\n%s", err, e.stdout)
	}
	if e.steps.archive != filepath.Join(e.output, "source.tar") || e.steps.manifest != filepath.Join(e.output, "source-manifest.json") {
		t.Errorf("snapshot wrote %s and %s", e.steps.archive, e.steps.manifest)
	}
	tools := filepath.Join(e.root, "tools", "regression")
	unit := filepath.Join(e.output, "unit")
	if len(e.steps.unit) != 1 {
		t.Fatalf("unit probe ran %d times", len(e.steps.unit))
	}
	got := e.steps.unit[0]
	if got.Root != tools || got.DockerHost != e.o.DockerHost || got.SourceArchive != filepath.Join(e.output, "source.tar") ||
		got.ModuleCache != e.o.ModuleCache || got.Output != unit {
		t.Errorf("unit probe options %+v", got)
	}
	if len(e.steps.clusters) != 80 {
		t.Fatalf("%d cluster checks ran, want 80", len(e.steps.clusters))
	}
	for _, o := range e.steps.clusters {
		name := filepath.Base(o.Workspace)
		if o.Workspace != filepath.Join(e.output, name) || o.Anchor != testAnchor || o.Root != tools ||
			o.DockerHost != e.o.DockerHost || o.DaemonSocket != "/var/run/docker.sock" || o.StageDir != e.o.StageDir ||
			o.LinuxArch != "amd64" || o.SourceArchive != filepath.Join(e.output, "source.tar") ||
			o.AgentBinary != filepath.Join(unit, "opencost") || o.CollectorFixture != filepath.Join(unit, "collector-fixture") ||
			o.ProbeCluster != filepath.Join(unit, "probe-cluster") {
			t.Errorf("%s ran with %+v", name, o)
		}
		if err := o.Validate(); err != nil {
			t.Errorf("%s: the cluster probe would refuse its options: %v", name, err)
		}
		wantOptional := map[string]string{}
		switch name {
		case "cluster-prometheus", "cluster-collector":
			wantOptional = map[string]string{"export": "bingen-export", "inspect": "bingen-inspect", "native": "opencost-native-replay"}
		case "cluster-prometheus-network-cost", "cluster-collector-network-cost":
			wantOptional = map[string]string{"export": "bingen-export", "inspect": "bingen-inspect"}
		case "cluster-collector-collector-acquisition":
			wantOptional = map[string]string{"inspect": "bingen-inspect"}
		}
		for key, got := range map[string]string{"export": o.BingenExport, "inspect": o.BingenInspect, "native": o.NativeReplay} {
			want := ""
			if wantOptional[key] != "" {
				want = filepath.Join(unit, wantOptional[key])
			}
			if got != want {
				t.Errorf("%s %s binary %q, want %q", name, key, got, want)
			}
		}
	}
	checks := e.checks(t)
	if len(checks) != 83 {
		t.Fatalf("%d checks recorded, want snapshot, offline-unit, 80 cluster checks and required-matrix", len(checks))
	}
	for _, c := range checks {
		if c.ExitCode != 0 {
			t.Errorf("%s failed: %+v", c.Name, c)
		}
	}
	if checks[0].Name != "snapshot" || checks[1].Name != "offline-unit" || checks[len(checks)-1].Name != "required-matrix" {
		t.Errorf("checks start %s, %s and end %s", checks[0].Name, checks[1].Name, checks[len(checks)-1].Name)
	}
	recorded := byName(checks)
	for _, name := range []string{"cluster-prometheus-negative-cpu", "cluster-collector-negative-cpu"} {
		c := recorded[name]
		if c.RawExitCode != 1 || c.ExitCode != 0 || c.ExpectedError == nil || *c.ExpectedError != NegativeCPUError || c.Anchor != testAnchor {
			t.Errorf("negative control %+v", c)
		}
	}
	if got := len(recorded["cluster-prometheus"].BingenResults); got != 4 {
		t.Errorf("Prometheus baseline recorded %d Bingen results, want 4", got)
	}
	report, err := matrix.ReadReport(filepath.Join(e.output, "matrix-results.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, result := range report.Results {
		if result.Status != matrix.StatusPassed && result.Status != matrix.StatusUnsupported {
			t.Errorf("%s/%s is %s", result.ID, result.Source, result.Status)
		}
	}
	if tests, failures := junitCounts(t, filepath.Join(e.output, "junit.xml")); failures != 0 || tests < 83 {
		t.Errorf("junit has %d tests and %d failures", tests, failures)
	}
	var info map[string]any
	if err := readJSON(filepath.Join(e.output, "run.json"), &info); err != nil {
		t.Fatal(err)
	}
	if info["linuxArch"] != "amd64" || info["anchorPolicy"] != "per scenario; negative controls share the restored anchor" || info["completeMatrix"] != false {
		t.Errorf("run.json %v", info)
	}
	if !strings.Contains(e.stdout.String(), "cluster-collector-negative-cpu: passed\n") || !strings.Contains(e.stdout.String(), "required-matrix: passed\n") {
		t.Errorf("stdout %q", e.stdout)
	}
}

// newRun prepares a run for driving check directly.
func newRun(t *testing.T, now func() time.Time) *run {
	t.Helper()
	e := newEnv(t, nil)
	e.o.Now = now
	r, err := prepare(e.o)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func (r *run) only(t *testing.T) matrix.Check {
	t.Helper()
	if len(r.results) != 1 {
		t.Fatalf("%d checks recorded", len(r.results))
	}
	return r.results[0]
}

// Source: regression_local.py check, which passed a negative control only when the run failed
// with the expected error, did not fail cleanup, and still served the restored request and
// cost with no usage.
func TestNegativeControl(t *testing.T) {
	tests := []struct {
		name    string
		output  string
		err     bool
		control func(dir string) error
		pass    bool
	}{
		{"fails with the expected error while request and cost held", NegativeCPUError, true,
			func(dir string) error { return writeControl(dir, "pod-uid", 0, 0.5, 0.37933) }, true},
		{"cost within the tolerance", NegativeCPUError, true,
			func(dir string) error { return writeControl(dir, "pod-uid", 0, 0.5, 0.379330000005) }, true},
		{"run passed", NegativeCPUError, false,
			func(dir string) error { return writeControl(dir, "pod-uid", 0, 0.5, 0.37933) }, false},
		{"failed for another reason", "expected 24 hourly sets", true,
			func(dir string) error { return writeControl(dir, "pod-uid", 0, 0.5, 0.37933) }, false},
		{"cleanup failed", NegativeCPUError + "\ncleanup failed: network kwok-r", true,
			func(dir string) error { return writeControl(dir, "pod-uid", 0, 0.5, 0.37933) }, false},
		{"usage still present", NegativeCPUError, true,
			func(dir string) error { return writeControl(dir, "pod-uid", 0.25, 0.5, 0.37933) }, false},
		{"request changed", NegativeCPUError, true,
			func(dir string) error { return writeControl(dir, "pod-uid", 0, 0.25, 0.37933) }, false},
		{"cost changed", NegativeCPUError, true,
			func(dir string) error { return writeControl(dir, "pod-uid", 0, 0.5, 0.37934) }, false},
		{"no allocation", NegativeCPUError, true, func(dir string) error { return nil }, false},
		{"allocation of another pod", NegativeCPUError, true, func(dir string) error {
			return errors.Join(writeControl(dir, "pod-uid", 0, 0.5, 0.37933),
				writeJSON(filepath.Join(dir, "scenario.json"), map[string]any{"podUid": "other-uid"}))
		}, false},
		{"usage field missing", NegativeCPUError, true, func(dir string) error {
			return writeJSON(filepath.Join(dir, "allocation.json"), map[string]any{"data": []any{map[string]any{
				"default/pod-000000 pod-uid/container-0": map[string]any{"cpuCoreRequestAverage": 0.5, "cpuCost": 0.37933}}}})
		}, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			r := newRun(t, func() time.Time { return testNow })
			passed, err := r.check(context.Background(), step{name: "cluster-prometheus-negative-cpu", anchor: testAnchor, expectedError: NegativeCPUError,
				run: func(_ context.Context, log io.Writer) error {
					dir := filepath.Join(r.output, "cluster-prometheus-negative-cpu", "result")
					if err := os.MkdirAll(dir, 0o755); err != nil {
						return err
					}
					if err := test.control(dir); err != nil {
						return err
					}
					io.WriteString(log, test.output+"\n")
					if test.err {
						return errors.New("controller exited with 1")
					}
					return nil
				}})
			if err != nil {
				t.Fatal(err)
			}
			c := r.only(t)
			if passed != test.pass || (c.ExitCode == 0) != test.pass || c.ExpectedError == nil || *c.ExpectedError != NegativeCPUError {
				t.Fatalf("passed %v, recorded %+v; want passed %v", passed, c, test.pass)
			}
			if wantRaw := map[bool]int{true: 1, false: 0}[test.err]; c.RawExitCode != wantRaw {
				t.Fatalf("raw exit code %d, want %d", c.RawExitCode, wantRaw)
			}
		})
	}
}

// Source: regression_local.py check, which failed an anchor-bound check that ended on a later
// UTC day, except the baselines, whose native export may finish after midnight.
func TestAnchorMustStillBeCurrent(t *testing.T) {
	tests := []struct {
		name       string
		anchor     string
		nativeHour bool
		nextDay    bool
		pass       bool
	}{
		{"same day", testAnchor, false, false, true},
		{"crossed midnight", testAnchor, false, true, false},
		{"baseline crossed midnight", testAnchor, true, true, true},
		{"not anchor bound", "", false, true, true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			now := testNow
			r := newRun(t, func() time.Time { return now })
			passed, err := r.check(context.Background(), step{name: "cluster-prometheus-usage-equal", anchor: test.anchor, nativeHour: test.nativeHour,
				run: func(context.Context, io.Writer) error {
					if test.nextDay {
						now = time.Date(2026, 12, 17, 0, 0, 1, 0, time.UTC)
					}
					return nil
				}})
			if err != nil {
				t.Fatal(err)
			}
			if passed != test.pass || r.only(t).Anchor != test.anchor {
				t.Fatalf("passed %v, recorded %+v; want passed %v", passed, r.only(t), test.pass)
			}
			log, err := os.ReadFile(filepath.Join(r.output, "cluster-prometheus-usage-equal.log"))
			if err != nil {
				t.Fatal(err)
			}
			if crossed := strings.Contains(string(log), "Scenario crossed UTC midnight; its replay anchor is no longer current."); crossed == test.pass {
				t.Fatalf("log %q", log)
			}
		})
	}
}

// Source: regression_local.py check, which failed a check whose expected-failures.jsonl was
// not one object per line with exactly an issue and an assertion.
func TestExpectedFailureRecords(t *testing.T) {
	tests := []struct {
		name     string
		content  *string
		pass     bool
		recorded int
	}{
		{"no file", nil, true, 0},
		{"empty file", ptr(""), true, 0},
		{"two defects", ptr(`{"issue": "#4374", "assertion": "Collector incomplete-day CSV"}` + "\n" + `{"issue": "#3630", "assertion": "partition truncated"}` + "\n"), true, 2},
		{"last line without newline", ptr(`{"issue": "#3769", "assertion": "spot indicator"}`), true, 1},
		{"extra key", ptr(`{"issue": "#3630", "assertion": "a", "note": "b"}` + "\n"), false, 0},
		{"missing assertion", ptr(`{"issue": "#3630"}` + "\n"), false, 0},
		{"blank line between records", ptr(`{"issue": "#3630", "assertion": "a"}` + "\n\n" + `{"issue": "#3211", "assertion": "b"}` + "\n"), false, 0},
		{"not JSON", ptr("issue #3630\n"), false, 0},
		{"not an object", ptr(`["issue", "assertion"]` + "\n"), false, 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			r := newRun(t, func() time.Time { return testNow })
			passed, err := r.check(context.Background(), step{name: "cluster-collector", run: func(context.Context, io.Writer) error {
				dir := filepath.Join(r.output, "cluster-collector", "result")
				if test.content == nil {
					return nil
				}
				return errors.Join(os.MkdirAll(dir, 0o755), os.WriteFile(filepath.Join(dir, "expected-failures.jsonl"), []byte(*test.content), 0o644))
			}})
			if err != nil {
				t.Fatal(err)
			}
			if c := r.only(t); passed != test.pass || len(c.ExpectedFailures) != test.recorded {
				t.Fatalf("passed %v, recorded %+v; want passed %v with %d defects", passed, c, test.pass, test.recorded)
			}
		})
	}
}

// Source: regression_local.py check, which failed a check whose bingen-results.json was not a
// results list of objects with exactly output, source, status and detail, and a known status.
func TestBingenResultRecords(t *testing.T) {
	passed := `{"output": "allocation", "source": "prometheus", "status": "passed", "detail": "independent values checked"}`
	tests := []struct {
		name     string
		content  *string
		pass     bool
		recorded int
	}{
		{"no file", nil, true, 0},
		{"each status", ptr(`{"results": [` + passed + `,
			{"output": "network-insight", "source": "prometheus", "status": "expected-failure", "detail": "issue #4375"},
			{"output": "kubemodel", "source": "prometheus", "status": "failed", "detail": "wrong bytes"}]}`), true, 3},
		{"empty list", ptr(`{"results": []}`), true, 0},
		{"unknown status", ptr(`{"results": [{"output": "allocation", "source": "prometheus", "status": "skipped", "detail": ""}]}`), false, 0},
		{"extra key", ptr(`{"results": [{"output": "allocation", "source": "prometheus", "status": "passed", "detail": "", "check": "c"}]}`), false, 0},
		{"missing detail", ptr(`{"results": [{"output": "allocation", "source": "prometheus", "status": "passed"}]}`), false, 0},
		{"results not a list", ptr(`{"results": ` + passed + `}`), false, 0},
		{"no results", ptr(`{"outputs": []}`), false, 0},
		{"not JSON", ptr(`results: []`), false, 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			r := newRun(t, func() time.Time { return testNow })
			ok, err := r.check(context.Background(), step{name: "cluster-prometheus", run: func(context.Context, io.Writer) error {
				dir := filepath.Join(r.output, "cluster-prometheus", "result")
				if test.content == nil {
					return nil
				}
				return errors.Join(os.MkdirAll(dir, 0o755), os.WriteFile(filepath.Join(dir, "bingen-results.json"), []byte(*test.content), 0o644))
			}})
			if err != nil {
				t.Fatal(err)
			}
			if c := r.only(t); ok != test.pass || len(c.BingenResults) != test.recorded {
				t.Fatalf("passed %v, recorded %+v; want passed %v with %d results", ok, c, test.pass, test.recorded)
			}
		})
	}
}

func ptr(s string) *string { return &s }

// Source: regression_local.py main, which ran no cluster check without a captured source and
// every Linux build, recorded cluster-binaries as failed, and still gated and reported.
func TestClusterChecksNeedSourceAndBinaries(t *testing.T) {
	tests := []struct {
		name        string
		snapshotErr error
		notBuilt    string
		ranUnit     bool
	}{
		{"snapshot failed", errors.New("snapshot artifacts must be outside the working tree"), "", false},
		{"agent not built", nil, "opencost", true},
		{"native replay agent not built", nil, "opencost-native-replay", true},
		{"collector fixture not built", nil, "collector-fixture", true},
		{"bingen exporter not built", nil, "bingen-export", true},
		{"bingen inspector not built", nil, "bingen-inspect", true},
		{"probe-cluster not built", nil, "probe-cluster", true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			e := newEnv(t, nil)
			e.steps.snapshotErr, e.steps.notBuilt = test.snapshotErr, test.notBuilt
			if err := e.run(t, context.Background()); !errors.Is(err, ErrFailed) {
				t.Fatalf("Run: %v, want ErrFailed", err)
			}
			if len(e.steps.clusters) != 0 || (len(e.steps.unit) == 1) != test.ranUnit {
				t.Fatalf("ran %d unit and %d cluster checks", len(e.steps.unit), len(e.steps.clusters))
			}
			recorded := byName(e.checks(t))
			binaries := recorded["cluster-binaries"]
			if binaries.ExitCode != 1 || binaries.Log != "offline-unit.log" {
				t.Errorf("cluster-binaries %+v", binaries)
			}
			if gate, ok := recorded["required-matrix"]; !ok || gate.ExitCode == 0 {
				t.Errorf("required-matrix %+v, want a failed gate", gate)
			}
			if _, failures := junitCounts(t, filepath.Join(e.output, "junit.xml")); failures == 0 {
				t.Error("junit reports no failure")
			}
		})
	}
}

// Source: regression_local.py signal handling: a signal stops the checks in flight, starts no
// more, skips the matrix derivation and gate, and still writes checks.json and junit.xml with
// an interrupted check.
func TestInterruptStopsStartingChecks(t *testing.T) {
	tests := []struct {
		at      string
		started int
	}{
		{"cluster-prometheus-usage-equal", 3},
		{"cluster-collector-restored-cpu", 80},
	}
	for _, test := range tests {
		t.Run(test.at, func(t *testing.T) {
			e := newEnv(t, nil)
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			var baselines sync.WaitGroup
			baselines.Add(2)
			e.steps.cluster = func(ctx context.Context, o offline.ClusterOptions) error {
				switch filepath.Base(o.Workspace) {
				case "cluster-prometheus", "cluster-collector":
					baselines.Done()
					<-ctx.Done()
					return errors.New("controller exited with -1")
				case test.at:
					baselines.Wait()
					cancel(errors.New("received signal terminated"))
					return errors.New("controller exited with -1")
				}
				return nil
			}
			if err := e.run(t, ctx); !errors.Is(err, ErrFailed) {
				t.Fatalf("Run: %v, want ErrFailed", err)
			}
			if started := e.steps.clusterNames(); len(started) != test.started || !slices.Contains(started, test.at) {
				t.Fatalf("started %v, want %d checks including %s", started, test.started, test.at)
			}
			recorded := byName(e.checks(t))
			for _, name := range []string{"cluster-prometheus", "cluster-collector", test.at} {
				if recorded[name].ExitCode != 1 {
					t.Errorf("%s recorded %+v", name, recorded[name])
				}
			}
			if interrupted := recorded["interrupted"]; interrupted.ExitCode != 1 || interrupted.Log != "received signal terminated" {
				t.Errorf("interrupted %+v", interrupted)
			}
			for _, name := range []string{"required-matrix", "runner-error"} {
				if _, ok := recorded[name]; ok {
					t.Errorf("%s recorded after an interruption", name)
				}
			}
			if _, err := os.Stat(filepath.Join(e.output, "matrix-results.json")); err == nil {
				t.Error("matrix results were derived after an interruption")
			}
			if _, failures := junitCounts(t, filepath.Join(e.output, "junit.xml")); failures == 0 {
				t.Error("junit reports no failure")
			}
		})
	}
}

// Source: regression_local.py check, which raised before starting a command once a signal had
// arrived.
func TestCancelledRunStartsNoCheck(t *testing.T) {
	r := newRun(t, func() time.Time { return testNow })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	started := false
	_, err := r.check(ctx, step{name: "cluster-prometheus-usage-equal", run: func(context.Context, io.Writer) error {
		started = true
		return nil
	}})
	if !errors.Is(err, errInterrupted) || started || len(r.results) != 0 {
		t.Fatalf("err %v, started %v, recorded %v", err, started, r.results)
	}
}

// Source: regression_local.py main, which recorded any other failure of its own as
// runner-error with its message in runner-error.log, stopping the checks still running.
func TestRunnerErrorStopsBackgroundChecks(t *testing.T) {
	e := newEnv(t, nil)
	var baselines sync.WaitGroup
	baselines.Add(2)
	e.steps.cluster = func(ctx context.Context, o offline.ClusterOptions) error {
		switch filepath.Base(o.Workspace) {
		case "cluster-prometheus", "cluster-collector":
			baselines.Done()
			<-ctx.Done()
			return errors.New("controller exited with -1")
		case "cluster-prometheus-usage-equal":
			baselines.Wait()
			// A directory where the next check's log belongs makes that log impossible to create.
			return os.Mkdir(filepath.Join(e.output, "cluster-collector-usage-equal.log"), 0o755)
		}
		return nil
	}
	if err := e.run(t, context.Background()); !errors.Is(err, ErrFailed) {
		t.Fatalf("Run: %v, want ErrFailed", err)
	}
	recorded := byName(e.checks(t))
	if c := recorded["runner-error"]; c.ExitCode != 1 || c.Log != "runner-error.log" {
		t.Errorf("runner-error %+v", c)
	}
	log, err := os.ReadFile(filepath.Join(e.output, "runner-error.log"))
	if err != nil || !strings.Contains(string(log), "cluster-collector-usage-equal.log") {
		t.Errorf("runner-error.log %q: %v", log, err)
	}
	for _, name := range []string{"cluster-prometheus", "cluster-collector"} {
		if recorded[name].ExitCode != 1 {
			t.Errorf("%s recorded %+v, want stopped and failed", name, recorded[name])
		}
	}
	for _, name := range []string{"required-matrix", "interrupted", "cluster-collector-usage-equal", "cluster-prometheus-usage-above"} {
		if _, ok := recorded[name]; ok {
			t.Errorf("%s recorded after a runner error", name)
		}
	}
}

// Source: regression_local.py main, which raised "matrix result derivation failed" when the
// checks could not be mapped to matrix results.
func TestDerivationFailureIsARunnerError(t *testing.T) {
	e := newEnv(t, func(m *matrix.Matrix) {
		m.Cases[0].Checks = []string{"cluster-{source}"}
		m.Cases[0].Scenarios = []string{"baseline"}
	})
	if err := e.run(t, context.Background()); !errors.Is(err, ErrFailed) {
		t.Fatalf("Run: %v, want ErrFailed", err)
	}
	log, err := os.ReadFile(filepath.Join(e.output, "runner-error.log"))
	if err != nil || !strings.HasPrefix(string(log), "matrix result derivation failed") {
		t.Fatalf("runner-error.log %q: %v", log, err)
	}
	if _, ok := byName(e.checks(t))["required-matrix"]; ok {
		t.Error("the gate ran without matrix results")
	}
}

// Source: regression_local.py --implemented-only, passed to the gate: an unimplemented case
// fails the strict gate and is only reported by the implemented-only one.
func TestImplementedOnlyReachesTheGate(t *testing.T) {
	for _, implementedOnly := range []bool{false, true} {
		e := newEnv(t, func(m *matrix.Matrix) {
			for i := range m.Cases {
				if m.Cases[i].ID == "allocation-usage-equal-request" {
					m.Cases[i].Status = "unimplemented"
				}
			}
		})
		e.o.ImplementedOnly = implementedOnly
		err := e.run(t, context.Background())
		if implementedOnly != (err == nil) {
			t.Errorf("implemented-only %v: Run returned %v", implementedOnly, err)
		}
		gate, err := os.ReadFile(filepath.Join(e.output, "required-matrix.log"))
		if err != nil || !strings.Contains(string(gate), "allocation-usage-equal-request/prometheus") {
			t.Errorf("implemented-only %v: gate log %q: %v", implementedOnly, gate, err)
		}
	}
}
