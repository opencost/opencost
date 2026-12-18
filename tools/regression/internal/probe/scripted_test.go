package probe

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/opencost/opencost/tools/regression/internal/replay"
	"github.com/opencost/opencost/tools/regression/internal/validate"
)

// scripted answers each command by its joined arguments, so a test can state what Docker said.
type scripted struct {
	calls   []string
	respond func(command string) Result
}

func (s *scripted) Try(args ...string) Result {
	command := strings.Join(args, " ")
	s.calls = append(s.calls, command)
	if s.respond == nil {
		return Result{}
	}
	return s.respond(command)
}

func (s *scripted) Run(args ...string) ([]byte, error) {
	result := s.Try(args...)
	if result.Code != 0 {
		return result.Stdout, errors.New(strings.TrimSpace(string(result.Stderr)))
	}
	return result.Stdout, nil
}

func (s *scripted) called(fragment string) bool {
	for _, call := range s.calls {
		if strings.Contains(call, fragment) {
			return true
		}
	}
	return false
}

func newSession(t *testing.T, sh Commander) *Session {
	t.Helper()
	clock := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	return &Session{
		Sh: sh, Name: "r-0123abcd", Network: "kwok-r-0123abcd", Client: "r-0123abcd-client",
		Images: map[string]string{"busybox": "busybox:1", "prometheus": "prom:1"}, Temp: t.TempDir(), Output: t.TempDir(),
		Root: "../..", RepoRoot: "../../../..", Now: func() time.Time { return clock }, Sleep: func(d time.Duration) { clock = clock.Add(d) },
	}
}

func newBaselineRun(t *testing.T, sh Commander, scenario, source string) *baselineRun {
	t.Helper()
	s := newSession(t, sh)
	r := &baselineRun{Session: s, o: Options{Source: source, Scenario: scenario}, scenario: scenario, anchor: time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC),
		nodeUID: "uid-node", podUID: "uid-pod", container: "container-0", imageTag: "agent:local", agent: "r-0123abcd-agent", prometheus: "r-0123abcd-prometheus"}
	r.record = validate.RecordDefect(r.outPath("expected-failures.jsonl"))
	r.contextDir = t.TempDir()
	data, err := os.ReadFile(filepath.Join(s.RepoRoot, "configs", "default.json"))
	if err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(r.contextDir, "default.json"), data, 0o644)
	r.fixture = filepath.Join(s.Root, "baseline.json")
	fixture, err := replay.LoadFixture(r.fixture)
	if err != nil {
		t.Fatal(err)
	}
	r.inputs = fixture.Inputs
	return r
}

func TestShellReportsExitCodesAndStreams(t *testing.T) {
	sh := &Shell{Env: []string{"PATH=" + os.Getenv("PATH"), "PROBE_VALUE=kept"}}
	ok := sh.Try("sh", "-c", `printf "%s" "$PROBE_VALUE"; printf oops >&2`)
	if ok.Code != 0 || string(ok.Stdout) != "kept" || string(ok.Stderr) != "oops" {
		t.Fatalf("unexpected result %+v", ok)
	}
	failed := sh.Try("sh", "-c", "echo broken >&2; exit 3")
	if failed.Code != 3 || !strings.Contains(string(failed.Stderr), "broken") {
		t.Fatalf("a nonzero exit must be reported, got %+v", failed)
	}
	if _, err := sh.Run("sh", "-c", "echo broken >&2; exit 3"); err == nil || !strings.Contains(err.Error(), "exited with 3: broken") {
		t.Fatalf("Run must fail with the exit code and stderr, got %v", err)
	}
	if missing := sh.Try("probe-no-such-program"); missing.Code == 0 {
		t.Fatal("a program that cannot start must not look successful")
	}
	if _, err := (&Shell{Env: []string{"PATH=" + os.Getenv("PATH"), "A=1"}}).Run("sh", "-c", `test -z "$HOME" && test "$A" = 1`); err != nil {
		t.Fatalf("the environment must be exactly the one given: %v", err)
	}
}

func TestCleanupRemovesEverythingAndReportsFailures(t *testing.T) {
	sh := &scripted{}
	s := newSession(t, sh)
	s.Containers = []string{"c1", "c2"}
	s.ImageTags = []string{"img1", "img2"}
	if err := s.cleanup(sh, "/stage", true, true, true); err != nil {
		t.Fatal(err)
	}
	want := []string{"docker logs c1", "docker logs c2", "docker rm -f c2", "docker rm -f c1", "docker image rm img2", "docker image rm img1",
		"docker rm -f r-0123abcd-client", "/stage/kwokctl --name r-0123abcd delete cluster", "docker network rm kwok-r-0123abcd"}
	if strings.Join(sh.calls, "\n") != strings.Join(want, "\n") {
		t.Fatalf("calls:\n%s\nwant:\n%s", strings.Join(sh.calls, "\n"), strings.Join(want, "\n"))
	}
	if _, err := os.Stat(filepath.Join(s.Output, "c1.log")); err != nil {
		t.Fatalf("container log was not saved: %v", err)
	}

	failing := &scripted{respond: func(command string) Result {
		switch {
		case strings.HasPrefix(command, "docker rm -f c1"):
			return Result{Code: 1, Stderr: []byte("busy")}
		case strings.HasPrefix(command, "docker network rm"):
			return Result{Code: 1, Stderr: []byte("network kwok-x not found")}
		case strings.Contains(command, "delete cluster"):
			return Result{Code: 1, Stderr: []byte("no cluster")}
		}
		return Result{}
	}}
	s = newSession(t, failing)
	s.Containers = []string{"c1"}
	err := s.cleanup(failing, "/stage", true, true, false)
	if err == nil || err.Error() != "cluster cleanup failed: docker container: busy; /stage/kwokctl: no cluster" {
		t.Fatalf("a missing network is fine but other failures must be reported, got %v", err)
	}
	untouched := &scripted{}
	s = newSession(t, untouched)
	if err := s.cleanup(untouched, "/stage", false, false, false); err != nil || len(untouched.calls) != 0 {
		t.Fatalf("nothing created means nothing removed: %v %v", err, untouched.calls)
	}
}

func TestWaitForAPIReportsClusterState(t *testing.T) {
	sh := &scripted{respond: func(command string) Result {
		switch {
		case strings.Contains(command, "/kubectl"):
			return Result{Code: 1, Stderr: []byte("connection refused")}
		case strings.HasPrefix(command, "docker ps"):
			return Result{Stdout: []byte("kwok-r-0123abcd-etcd Exited\n")}
		case strings.HasPrefix(command, "docker logs"):
			return Result{Stderr: []byte("apiserver crashed")}
		}
		return Result{}
	}}
	err := newSession(t, sh).waitForAPI()
	want := "simulated API did not become ready: connection refused\nkwok-r-0123abcd-etcd Exited\napiserver crashed"
	if err == nil || err.Error() != want {
		t.Fatalf("got %v, want %q", err, want)
	}

	attempts := 0
	sh = &scripted{respond: func(command string) Result {
		attempts++
		if attempts < 3 {
			return Result{Code: 1}
		}
		return Result{}
	}}
	if err := newSession(t, sh).waitForAPI(); err != nil || attempts != 3 {
		t.Fatalf("API became ready on the third try: %v after %d", err, attempts)
	}
}

func TestIsolationRequiresInternalNetworkAndOnlyThatNetwork(t *testing.T) {
	build := func(internal bool, networks string) *scripted {
		return &scripted{respond: func(command string) Result {
			switch {
			case strings.HasPrefix(command, "docker network inspect"):
				if internal {
					return Result{Stdout: []byte(`[{"Internal":true}]`)}
				}
				return Result{Stdout: []byte(`[{"Internal":false}]`)}
			case strings.HasPrefix(command, "docker inspect"):
				return Result{Stdout: []byte(`[{"NetworkSettings":{"Networks":` + networks + `}}]`)}
			}
			return Result{}
		}}
	}
	if err := newSession(t, build(true, `{"kwok-r-0123abcd":{}}`)).checkIsolation(); err != nil {
		t.Fatal(err)
	}
	if err := newSession(t, build(false, `{"kwok-r-0123abcd":{}}`)).checkIsolation(); err == nil || err.Error() != "cluster network is not internal" {
		t.Fatalf("an external network must be refused: %v", err)
	}
	for _, networks := range []string{`{"kwok-r-0123abcd":{},"bridge":{}}`, `{"bridge":{}}`, `{}`} {
		if err := newSession(t, build(true, networks)).checkIsolation(); err == nil || err.Error() != "etcd has an unexpected network" {
			t.Errorf("networks %s: got %v", networks, err)
		}
	}
}

func TestPrepareClusterLabelsAndGPU(t *testing.T) {
	sh := &scripted{}
	r := newBaselineRun(t, sh, "gpu-shared", "prometheus")
	fixture, err := replay.LoadFixture(filepath.Join(r.Root, "gpu-shared.json"))
	if err != nil {
		t.Fatal(err)
	}
	r.inputs = fixture.Inputs
	r.inputs.NodeLabels = map[string]string{"b": "2", "a": "1"}
	if err := r.prepareCluster(); err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(sh.calls, "\n")
	for _, want := range []string{
		"label node node-000000 a=1 b=2 --overwrite",
		`"nvidia.com/gpu":"1"`, `"nvidia.com/gpu.shared":"2"`,
		"apply -f /pod.yaml", "wait --for=condition=Ready pod/pod-000000 --timeout=60s",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("missing command fragment %q in\n%s", want, joined)
		}
	}
	if strings.Contains(joined, "label namespace") {
		t.Error("a fixture with no namespace labels must not label the namespace")
	}
	pod, _ := os.ReadFile(r.tempPath("pod.yaml"))
	if !strings.Contains(string(pod), `nvidia.com/gpu.shared: "1"`) {
		t.Errorf("a shared GPU is requested as nvidia.com/gpu.shared:\n%s", pod)
	}
}

func TestPodManifestVariants(t *testing.T) {
	r := newBaselineRun(t, &scripted{}, "baseline", "prometheus")
	base := r.podManifest()
	if !strings.Contains(base, "    resources:\n      requests:\n") || !strings.Contains(base, "nodeName: node-000000") {
		t.Fatalf("the baseline pod requests resources on the simulated node:\n%s", base)
	}
	r.inputs.OmitRequests = true
	if bare := r.podManifest(); strings.Contains(bare, "resources") || strings.Contains(bare, "requests") {
		t.Fatalf("a pod without requests must not carry resources:\n%s", bare)
	}
	r.inputs.OmitRequests = false
	r.podPhase = "pending"
	pending := r.podManifest()
	if strings.Contains(pending, "nodeName") || !strings.Contains(pending, `regression.example.com/unschedulable: "true"`) {
		t.Fatalf("a pending pod selects a node no node has:\n%s", pending)
	}
	r.podPhase = ""
	r.inputs.Volume = &replay.VolumeInputs{PVCName: "claim-1"}
	if mounted := r.podManifest(); !strings.Contains(mounted, "claimName: claim-1") {
		t.Fatalf("a volume fixture mounts its claim:\n%s", mounted)
	}
}

// metricsFor answers the agent's /metrics with node series priced for its mode.
func metricsFor(cpu, ram, indicator string) string {
	return strings.Join([]string{
		`node_cpu_hourly_cost{node="node-000000",uid="uid-node"} ` + cpu,
		`node_ram_hourly_cost{node="node-000000",uid="uid-node"} ` + ram,
		`node_total_hourly_cost{node="node-000000",uid="uid-node"} TOTAL`,
		`kubecost_node_is_spot{node="node-000000",uid="uid-node"} ` + indicator,
	}, "\n")
}

func spotCluster(t *testing.T, indicator func(mode string) string, spotCPU string) (*scripted, *baselineRun) {
	t.Helper()
	prices := map[string][2]string{
		"on-demand": {"0.031611", "0.004237"}, "spot": {spotCPU, "0.000892"}, "restored": {"0.031611", "0.004237"},
	}
	totals := map[string]string{"on-demand": "0.08017", "spot": "0.016878", "restored": "0.08017"}
	sh := &scripted{}
	sh.respond = func(command string) Result {
		if strings.Contains(command, ":9003/metrics") {
			for mode, price := range prices {
				if strings.Contains(command, "-spot-"+mode+":9003") {
					body := strings.Replace(metricsFor(price[0], price[1], indicator(mode)), "TOTAL", totals[mode], 1)
					return Result{Stdout: []byte(body)}
				}
			}
		}
		return Result{}
	}
	return sh, newBaselineRun(t, sh, "spot-price", "prometheus")
}

func TestSpotPriceRecordsOnlyTheKnownIndicatorDefect(t *testing.T) {
	always0 := func(string) string { return "0" }
	sh, r := spotCluster(t, always0, "0.006655")
	if err := r.spotPrice(); err != nil {
		t.Fatal(err)
	}
	recorded, _ := os.ReadFile(r.outPath("expected-failures.jsonl"))
	if !strings.Contains(string(recorded), `"issue":"issue #3769"`) {
		t.Fatalf("the known spot indicator defect must be recorded, got %q", recorded)
	}
	if _, err := os.Stat(r.outPath("spot-price-rejection.txt")); err != nil {
		t.Fatalf("the on-demand price must have been shown to reject spot pricing: %v", err)
	}
	if !sh.called("label node node-000000 cost.example.com/lifecycle-") {
		t.Error("the lifecycle label must be removed afterwards")
	}

	correct := func(mode string) string {
		if mode == "spot" {
			return "1"
		}
		return "0"
	}
	_, r = spotCluster(t, correct, "0.006655")
	if err := r.spotPrice(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(r.outPath("expected-failures.jsonl")); !os.IsNotExist(err) {
		t.Fatal("a correct indicator must not record a defect")
	}

	for name, indicator := range map[string]func(string) string{
		"regular node marked spot": func(mode string) string {
			if mode == "restored" {
				return "0"
			}
			return "1"
		},
		"both wrong": func(string) string { return "1" },
	} {
		_, r = spotCluster(t, indicator, "0.006655")
		err := r.spotPrice()
		if err == nil || !strings.HasPrefix(err.Error(), "custom-provider spot indicator mismatch: ") {
			t.Errorf("%s: got %v", name, err)
		}
	}

	_, r = spotCluster(t, correct, "0.031611")
	if err := r.spotPrice(); err == nil || !strings.Contains(err.Error(), "node_cpu_hourly_cost price 0.031611 differs from 0.006655") {
		t.Fatalf("spot nodes priced at the on-demand rate must fail, got %v", err)
	}
}

func TestRejectsDemandsTheWrongValueFail(t *testing.T) {
	r := newBaselineRun(t, &scripted{}, "csv-provider", "prometheus")
	metrics := `node_total_hourly_cost{node="node-000000",uid="uid-node"} 0.16034`
	if err := r.rejects(metrics, "node_total_hourly_cost", 0.08017, "rejection.txt", "assertion accepted the changed price"); err != nil {
		t.Fatal(err)
	}
	saved, _ := os.ReadFile(r.outPath("rejection.txt"))
	if string(saved) != "emitted node_total_hourly_cost price 0.16034 differs from 0.08017\n" {
		t.Fatalf("rejection evidence: %q", saved)
	}
	if err := r.rejects(metrics, "node_total_hourly_cost", 0.16034, "same.txt", "assertion accepted the changed price"); err == nil || err.Error() != "assertion accepted the changed price" {
		t.Fatalf("a check that accepts the wrong value must fail the run: %v", err)
	}
}

func TestPricingMetricsWaitsForEveryRequiredSeries(t *testing.T) {
	polls := 0
	sh := &scripted{respond: func(command string) Result {
		if strings.Contains(command, ":9003/metrics") {
			polls++
			if polls < 3 {
				return Result{Stdout: []byte(`node_cpu_hourly_cost{a="b"} 1`)}
			}
			return Result{Stdout: []byte(`node_cpu_hourly_cost{a="b"} 1` + "\n" + `node_ram_hourly_cost{a="b"} 2`)}
		}
		return Result{Stdout: []byte("true\n")}
	}}
	r := newBaselineRun(t, sh, "csv-provider", "prometheus")
	if _, err := r.pricingMetrics("agent-x", []string{"node_cpu_hourly_cost", "node_ram_hourly_cost"}, "custom"); err != nil || polls != 3 {
		t.Fatalf("waited %d times: %v", polls, err)
	}

	stopped := &scripted{respond: func(command string) Result {
		if strings.HasPrefix(command, "docker inspect") {
			return Result{Stdout: []byte("false\n")}
		}
		return Result{Code: 1}
	}}
	r = newBaselineRun(t, stopped, "csv-provider", "prometheus")
	if _, err := r.pricingMetrics("agent-x", []string{"node_cpu_hourly_cost"}, "CSV-priced original"); err == nil || err.Error() != "CSV-priced original agent did not emit required pricing" {
		t.Fatalf("an agent that stopped must fail with its description: %v", err)
	}

	hanging := &scripted{respond: func(command string) Result {
		if strings.HasPrefix(command, "docker inspect") {
			return Result{Stdout: []byte("true\n")}
		}
		return Result{Code: 1}
	}}
	r = newBaselineRun(t, hanging, "csv-provider", "prometheus")
	start := r.Now()
	if _, err := r.pricingMetrics("agent-x", []string{"node_cpu_hourly_cost"}, "late"); err == nil {
		t.Fatal("an agent that never serves metrics must time out")
	}
	if waited := r.Now().Sub(start); waited < 120*time.Second || waited > 122*time.Second {
		t.Fatalf("gave up after %v, want the 120 second limit", waited)
	}
}

func TestCSVLabelControlNeedsHeaderRejection(t *testing.T) {
	r := newBaselineRun(t, &scripted{}, "csv-label-negative", "prometheus")
	r.csvMode = "list"
	req := r.baselineRequest()
	if err := r.csvLabelControl(req); err == nil || err.Error() != "CSV label control requires both label modes" {
		t.Fatalf("got %v", err)
	}
	r.csvMode = "both"
	req = r.baselineRequest()
	writeFile(t, r.Output, "export.csv", "Date,Namespace,Label_environment\n2026-12-16,default,prod\n")
	if err := r.csvLabelControl(req); err == nil || err.Error() != "CSV label control did not find the required team column" {
		t.Fatalf("a CSV without the team column cannot serve as the control: %v", err)
	}
}

func TestBingenFixtureRewritesLabelExpectations(t *testing.T) {
	r := newBaselineRun(t, &scripted{}, "baseline", "prometheus")
	r.o.BingenExport = "bingen-export"
	r.fixture = filepath.Join(r.Root, "baseline.json")
	r.node = Object{"metadata": Object{"labels": Object{"topology.kubernetes.io/region": "test-region", "type": "kwok"}}}
	r.pod = Object{"metadata": Object{"labels": Object{"team": "payments.core"}}}
	r.namespace = Object{"metadata": Object{"labels": Object{"kubernetes.io/metadata.name": "default"}}}
	if err := r.writeBingenFixture(); err != nil {
		t.Fatal(err)
	}
	manifest, err := readObject(r.outPath("bingen-fixture.json"))
	if err != nil {
		t.Fatal(err)
	}
	labels, _ := digAny(manifest, "expected", "allocation_labels").(Object)
	for key, want := range map[string]string{"topology_kubernetes_io_region": "test-region", "type": "kwok", "team": "payments.core", "kubernetes_io_metadata_name": "default"} {
		if labels[key] != want {
			t.Errorf("allocation label %s = %v, want %s", key, labels[key], want)
		}
	}
	if r.fixture != r.tempPath("bingen-fixture.json") {
		t.Errorf("the rewritten fixture must replace the scenario fixture, got %s", r.fixture)
	}
	if got := r.inputs.PodLabels["team"]; got != "payments.core" {
		t.Errorf("replay inputs must carry the observed pod labels, got %q", got)
	}
}

// A real run lost the default service account's create to the cluster's controller and
// kubectl reported AlreadyExists; a second apply must succeed, while other errors still fail.
func TestApplyListToleratingRace(t *testing.T) {
	applies := 0
	sh := &scripted{respond: func(command string) Result {
		if strings.Contains(command, "apply -f /service-accounts.json") {
			applies++
			if applies == 1 {
				return Result{Code: 1, Stderr: []byte(`Error from server (AlreadyExists): error when creating "/service-accounts.json": serviceaccounts "default" already exists`)}
			}
		}
		return Result{}
	}}
	if err := newSession(t, sh).applyListToleratingRace("service-accounts", []Object{}); err != nil || applies != 2 {
		t.Fatalf("err = %v after %d applies, want success on the second", err, applies)
	}

	sh = &scripted{respond: func(command string) Result {
		if strings.Contains(command, "apply -f") {
			return Result{Code: 1, Stderr: []byte("Forbidden")}
		}
		return Result{}
	}}
	if err := newSession(t, sh).applyListToleratingRace("service-accounts", []Object{}); err == nil || err.Error() != "Forbidden" {
		t.Fatalf("err = %v, want Forbidden at once", err)
	}
}
