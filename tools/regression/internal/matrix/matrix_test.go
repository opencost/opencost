package matrix

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func loadMatrix(t *testing.T) *Matrix {
	t.Helper()
	m, err := Load(filepath.Join("..", "..", "matrix.json"))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func pass(names ...string) []Check {
	checks := make([]Check, len(names))
	for i, name := range names {
		checks[i] = Check{Name: name}
	}
	return checks
}

func derive(t *testing.T, m *Matrix, checks []Check) *Report {
	t.Helper()
	report, err := Derive(m, checks)
	if err != nil {
		t.Fatal(err)
	}
	return report
}

func statuses(report *Report) map[string]string {
	out := map[string]string{}
	for _, r := range report.Results {
		out[r.ID+"/"+r.Source] = r.Status
	}
	return out
}

func implementedPassed(m *Matrix) *Report {
	report := &Report{}
	for _, c := range m.Cases {
		if c.Status != StatusImplemented {
			continue
		}
		for _, owner := range c.Owners {
			report.Results = append(report.Results, Result{ID: c.ID, Source: owner, Status: StatusPassed})
		}
	}
	return report
}

func gate(m *Matrix, report *Report, implementedOnly bool) (stdout string, err error) {
	var out bytes.Buffer
	err = Gate(&out, m, report, implementedOnly)
	return out.String(), err
}

func wantContains(t *testing.T, what, got string, wants ...string) {
	t.Helper()
	for _, want := range wants {
		if !strings.Contains(got, want) {
			t.Errorf("%s = %q, want it to contain %q", what, got, want)
		}
	}
}

// Source: test_matrix_results.py test_gate_never_passes_missing_or_failed_scenarios.
func TestGateNeverPassesMissingOrFailedScenarios(t *testing.T) {
	m := loadMatrix(t)
	checks := []Check{
		{Name: "cluster-prometheus"},
		{Name: "cluster-collector", ExitCode: 1},
		{Name: "cluster-prometheus-pv-bound", ExitCode: 1},
	}
	report := derive(t, m, checks)
	got := statuses(report)
	for id, want := range map[string]string{
		"baseline-node-assets/prometheus":   StatusPassed,
		"baseline-node-assets/collector":    StatusFailed,
		"storage-bound-pvc/prometheus":      StatusFailed,
		"storage-bound-pvc/collector":       StatusMissing,
		"idle-provider-identity/prometheus": StatusFailed,
		"storage-shared-pvc/prometheus":     StatusMissing,
		"bingen-collector-wal/prometheus":   StatusUnsupported,
	} {
		if got[id] != want {
			t.Errorf("%s = %q, want %q", id, got[id], want)
		}
	}
	_, err := gate(m, report, false)
	if err == nil {
		t.Fatal("gate passed a run with failed and missing scenarios")
	}
	wantContains(t, "gate error", err.Error(),
		"baseline-node-assets/collector: failed",
		"storage-bound-pvc/collector: missing",
		"storage-shared-pvc/prometheus: missing")
}

// Source: test_matrix_results.py test_ci_keeps_known_defects_visible_and_missing_checks_fatal.
func TestCIKeepsKnownDefectsVisibleAndMissingChecksFatal(t *testing.T) {
	m := loadMatrix(t)
	checks := []Check{
		{Name: "cluster-prometheus"},
		{Name: "cluster-collector", ExpectedFailures: []ExpectedFailure{
			{Issue: "issue #3630", Assertion: "allocation partition truncated"},
			{Issue: "issue #4374", Assertion: "native CSV includes the incomplete current UTC day"},
		}},
	}
	report := derive(t, m, checks)
	got := statuses(report)
	for id, want := range map[string]string{
		"baseline-node-assets/prometheus": StatusPassed,
		"baseline-node-assets/collector":  StatusExpectedFailure,
		"storage-bound-pvc/collector":     StatusMissing,
	} {
		if got[id] != want {
			t.Errorf("%s = %q, want %q", id, got[id], want)
		}
	}
	stdout, err := gate(m, report, true)
	if err == nil {
		t.Fatal("gate passed a run with missing scenarios")
	}
	wantContains(t, "stdout", stdout,
		"baseline-node-assets/collector: expected failure",
		"time-tenancy-colliding-clusters/collector: unsupported")
	wantContains(t, "gate error", err.Error(), "storage-bound-pvc/collector: missing")
}

// Source: test_matrix_results.py test_initial_gate_rejects_a_matrix_with_no_implemented_cases.
func TestGateRejectsMatrixWithNoImplementedCases(t *testing.T) {
	m := loadMatrix(t)
	for i := range m.Cases {
		m.Cases[i].Status = "unimplemented"
	}
	_, err := gate(m, &Report{}, true)
	if err == nil {
		t.Fatal("gate accepted a matrix with no implemented cases")
	}
	wantContains(t, "gate error", err.Error(), "no implemented source scenarios")
}

// Source: test_matrix_results.py test_bingen_cases_remain_required_in_implemented_only_mode.
func TestMandatoryCasesRemainRequiredInImplementedOnlyMode(t *testing.T) {
	m := loadMatrix(t)
	for i := range m.Cases {
		if m.Cases[i].ID == "bingen-allocations" {
			m.Cases[i].Status = "unimplemented"
		}
	}
	stdout, err := gate(m, implementedPassed(m), true)
	if err == nil {
		t.Fatal("gate accepted an unimplemented mandatory case")
	}
	wantContains(t, "gate error", err.Error(), "bingen-allocations/prometheus: not implemented")
	wantContains(t, "stdout", stdout, "bingen-collector-wal/prometheus: unsupported")
}

// Source: test_matrix_results.py test_gate_rejects_a_passed_case_without_its_bingen_output.
func TestGateRejectsPassedCaseWithoutBingenOutput(t *testing.T) {
	m := loadMatrix(t)
	_, err := gate(m, implementedPassed(m), true)
	if err == nil {
		t.Fatal("gate accepted passed cases with no Bingen outputs")
	}
	wantContains(t, "gate error", err.Error(), "cluster-prometheus/native-kubemodel/prometheus: missing output")
}

// Source: test_matrix_results.py test_gate_rejects_unsupported_output_as_passed.
func TestGateRejectsUnsupportedOutputAsPassed(t *testing.T) {
	m := loadMatrix(t)
	report := derive(t, m, nil)
	for i, r := range report.Results {
		if r.ID == "bingen-collector-wal" && r.Source == SourcePrometheus {
			report.Results[i].Status = StatusPassed
		}
	}
	_, err := gate(m, report, true)
	if err == nil {
		t.Fatal("gate accepted an unsupported scenario as passed")
	}
	wantContains(t, "gate error", err.Error(), "unsupported scenario cannot pass")
}

// Source: test_matrix_results.py test_network_bingen_old_defect_is_not_accepted.
func TestNetworkBingenOldDefectIsNotAccepted(t *testing.T) {
	m := loadMatrix(t)
	report := derive(t, m, []Check{{
		Name:          "cluster-prometheus-network-cost",
		BingenResults: []BingenResult{{Output: "network-insight", Source: SourcePrometheus, Status: StatusExpectedFailure, Detail: "issue #4375: bytes are GiB"}},
	}})
	if len(report.BingenOutputs) != 1 || report.BingenOutputs[0].Status != StatusExpectedFailure {
		t.Fatalf("BingenOutputs = %+v, want one expected-failure entry", report.BingenOutputs)
	}
	_, err := gate(m, report, true)
	if err == nil {
		t.Fatal("gate accepted a Bingen expected failure")
	}
	wantContains(t, "gate error", err.Error(), "unrecognized Bingen expected failure")
}

// Source: test_matrix_results.py test_gate_rejects_an_unrecognized_bingen_expected_failure.
func TestGateRejectsUnrecognizedBingenExpectedFailure(t *testing.T) {
	report := &Report{BingenOutputs: []BingenOutput{{
		Check: "cluster-prometheus", Output: "native-kubemodel", Source: SourcePrometheus,
		Status: StatusExpectedFailure, Detail: "an unrelated native export failure",
	}}}
	_, err := gate(loadMatrix(t), report, true)
	if err == nil {
		t.Fatal("gate accepted a Bingen expected failure")
	}
	wantContains(t, "gate error", err.Error(), "unrecognized Bingen expected failure")
}

// Source: test_matrix_results.py test_bingen_kubemodel_requires_the_native_result.
func TestBingenKubemodelRequiresNativeResult(t *testing.T) {
	report := derive(t, loadMatrix(t), []Check{{
		Name:          "cluster-prometheus",
		BingenResults: []BingenResult{{Output: "kubemodel", Source: SourcePrometheus, Status: StatusPassed, Detail: "fixture matched"}},
	}})
	if got := statuses(report)["bingen-kubemodel/prometheus"]; got != StatusMissing {
		t.Errorf("bingen-kubemodel/prometheus = %q, want %q", got, StatusMissing)
	}
}

// Source: test_matrix_results.py test_network_bingen_junit_reports_failure_not_passed.
func TestJUnitReportsBingenFailureNotPassed(t *testing.T) {
	checks := []Check{{
		Name: "cluster-prometheus-network-cost", ElapsedSeconds: 1.2, Log: "cluster-prometheus-network-cost.log",
		BingenResults: []BingenResult{
			{Output: "allocation", Source: SourcePrometheus, Status: StatusPassed, Detail: "independent values checked"},
			{Output: "network-insight", Source: SourcePrometheus, Status: StatusFailed, Detail: "wrong network bytes"},
		},
	}}
	var buf bytes.Buffer
	if err := WriteJUnit(&buf, checks, nil, nil, []string{"bingen-collector-wal/prometheus"}); err != nil {
		t.Fatal(err)
	}
	var suite junitSuite
	if err := xml.Unmarshal(buf.Bytes(), &suite); err != nil {
		t.Fatal(err)
	}
	if suite.Tests != 4 || suite.Skipped != 1 || suite.Failures != 1 {
		t.Errorf("tests/skipped/failures = %d/%d/%d, want 4/1/1", suite.Tests, suite.Skipped, suite.Failures)
	}
	cases := map[string]junitCase{}
	for _, c := range suite.Cases {
		cases[c.Name] = c
	}
	network := cases["cluster-prometheus-network-cost: bingen-network-insight/prometheus"]
	if network.Failure == nil || network.Failure.Message != "wrong network bytes" || network.Skipped != nil {
		t.Errorf("network-insight case = %+v, want a failure with the detail and no skip", network)
	}
	if cases["cluster-prometheus-network-cost: bingen-allocation/prometheus"].Skipped != nil {
		t.Error("passed Bingen output was reported as skipped")
	}
	if cases["unsupported: bingen-collector-wal/prometheus"].Skipped == nil {
		t.Error("unsupported combination was not reported as skipped")
	}
}

// Source: test_matrix_results.py test_case_with_explicit_checks_needs_every_named_check.
func TestCaseWithExplicitChecksNeedsEveryNamedCheck(t *testing.T) {
	m := loadMatrix(t)
	all := []string{"cluster-collector", "cluster-collector-negative-cpu", "cluster-collector-restored-cpu"}
	failedRestored := pass(all...)
	failedRestored[2].ExitCode = 1
	for _, tc := range []struct {
		name   string
		checks []Check
		want   string
	}{
		{"every check passed", pass(all...), StatusPassed},
		{"negative control missing", pass(all[0], all[2]), StatusMissing},
		{"restored run failed", failedRestored, StatusFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := statuses(derive(t, m, tc.checks))["baseline-cpu-ram-usage/collector"]; got != tc.want {
				t.Errorf("status = %q, want %q", got, tc.want)
			}
		})
	}
}

// Source: test_matrix_results.py test_source_without_the_capability_is_unsupported_not_passed.
func TestSourceWithoutCapabilityIsUnsupportedNotPassed(t *testing.T) {
	got := statuses(derive(t, loadMatrix(t), nil))
	for _, id := range []string{"network-cni0-exclusion/prometheus", "output-failure-backend-error/collector"} {
		if got[id] != StatusUnsupported {
			t.Errorf("%s = %q, want %q", id, got[id], StatusUnsupported)
		}
	}
}

// Source: test_matrix_results.py test_gate_rejects_duplicate_check_names.
func TestDeriveRejectsDuplicateCheckNames(t *testing.T) {
	_, err := Derive(loadMatrix(t), []Check{{Name: "cluster-prometheus"}, {Name: "cluster-prometheus", ExitCode: 1}})
	if err == nil || !strings.Contains(err.Error(), "duplicate check names") {
		t.Errorf("error = %v, want duplicate check names", err)
	}
}

// Source: regression_local.py matrix_results, which required exactly one of scenarios or checks.
func TestDeriveRejectsImplementedCaseWithoutExactlyOneCheckSource(t *testing.T) {
	for name, c := range map[string]Case{
		"neither": {ID: "x", Owners: []string{SourcePrometheus}, Status: StatusImplemented},
		"both":    {ID: "x", Owners: []string{SourcePrometheus}, Status: StatusImplemented, Scenarios: []string{"baseline"}, Checks: []string{"cluster-{source}"}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Derive(&Matrix{Cases: []Case{c}}, nil)
			if err == nil || !strings.Contains(err.Error(), "needs exactly one of scenarios or checks") {
				t.Errorf("error = %v, want exactly-one-of rejection", err)
			}
		})
	}
}

// Source: regression_local.py check_names.
func TestCheckNames(t *testing.T) {
	for _, tc := range []struct {
		name   string
		c      Case
		source string
		want   []string
	}{
		{"baseline scenario has no suffix", Case{Scenarios: []string{"baseline"}}, "collector", []string{"cluster-collector"}},
		{"scenario suffix", Case{Scenarios: []string{"spot-price", "pv-bound"}}, "prometheus", []string{"cluster-prometheus-spot-price", "cluster-prometheus-pv-bound"}},
		{"explicit checks expand source", Case{Checks: []string{"cluster-{source}", "cluster-{source}-negative-cpu"}}, "collector", []string{"cluster-collector", "cluster-collector-negative-cpu"}},
		{"explicit checks win over scenarios", Case{Checks: []string{"only-{source}"}, Scenarios: []string{"baseline"}}, "prometheus", []string{"only-prometheus"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := CheckNames(tc.c, tc.source); !slices.Equal(got, tc.want) {
				t.Errorf("CheckNames = %v, want %v", got, tc.want)
			}
		})
	}
}

// Source: check_matrix.py structural rejections.
func TestGateRejectsMalformedInputs(t *testing.T) {
	impl := func(id string, owners ...string) Case {
		return Case{ID: id, Owners: owners, Status: StatusImplemented, Scenarios: []string{"baseline"}}
	}
	valid := &Matrix{Cases: []Case{impl("a", SourcePrometheus)}}
	for _, tc := range []struct {
		name   string
		m      *Matrix
		report *Report
		want   string
	}{
		{"empty matrix", &Matrix{}, &Report{}, "matrix is empty"},
		{"case without owner", &Matrix{Cases: []Case{impl("a")}}, &Report{}, "scenario a has no source owner"},
		{"duplicate required", &Matrix{Cases: []Case{impl("a", SourcePrometheus), impl("a", SourcePrometheus)}}, &Report{}, "duplicate required scenario a/prometheus"},
		{"owner also unsupported", &Matrix{Cases: []Case{{ID: "a", Owners: []string{SourcePrometheus}, Status: StatusImplemented, Unsupported: []string{SourcePrometheus}}}}, &Report{}, "duplicate supported or unsupported scenario a/prometheus"},
		{"duplicate unsupported", &Matrix{Cases: []Case{impl("b", SourceCollector), {ID: "a", Owners: []string{SourcePrometheus}, Unsupported: []string{SourceCollector, SourceCollector}}}}, &Report{}, "duplicate supported or unsupported scenario a/collector"},
		{"unknown result", valid, &Report{Results: []Result{{ID: "z", Source: SourcePrometheus, Status: StatusPassed}}}, "unknown scenario result z/prometheus"},
		{"duplicate result", valid, &Report{Results: []Result{{ID: "a", Source: SourcePrometheus, Status: StatusPassed}, {ID: "a", Source: SourcePrometheus, Status: StatusPassed}}}, "duplicate scenario result a/prometheus"},
		{"duplicate bingen output", valid, &Report{Results: []Result{{ID: "a", Source: SourcePrometheus, Status: StatusPassed}}, BingenOutputs: []BingenOutput{
			{Check: "c", Output: "allocation", Source: SourcePrometheus, Status: StatusPassed}, {Check: "c", Output: "allocation", Source: SourcePrometheus, Status: StatusPassed}}}, "duplicate Bingen output result"},
		{"unknown bingen output", valid, &Report{Results: []Result{{ID: "a", Source: SourcePrometheus, Status: StatusPassed}}, BingenOutputs: []BingenOutput{
			{Check: "c", Output: "bogus", Source: SourcePrometheus, Status: StatusPassed}}}, "invalid Bingen output result"},
		{"unknown bingen status", valid, &Report{Results: []Result{{ID: "a", Source: SourcePrometheus, Status: StatusPassed}}, BingenOutputs: []BingenOutput{
			{Check: "c", Output: "allocation", Source: SourcePrometheus, Status: "skipped"}}}, "invalid Bingen output result"},
		{"failed bingen output", valid, &Report{Results: []Result{{ID: "a", Source: SourcePrometheus, Status: StatusPassed}}, BingenOutputs: []BingenOutput{
			{Check: "c", Output: "allocation", Source: SourcePrometheus, Status: StatusFailed, Detail: "wrong bytes"}}}, "c/allocation/prometheus: wrong bytes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := gate(tc.m, tc.report, false)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %v, want it to contain %q", err, tc.want)
			}
		})
	}
}

// Source: check_matrix.py, which counted a full pass and printed its summary.
func TestGateAcceptsCompletePassAndSummarizes(t *testing.T) {
	m := &Matrix{Cases: []Case{
		{ID: "a", Owners: []string{SourcePrometheus, SourceCollector}, Status: StatusImplemented, Scenarios: []string{"baseline"}},
		{ID: "b", Owners: []string{SourcePrometheus}, Status: StatusImplemented, Scenarios: []string{"x"}, Unsupported: []string{SourceCollector}},
	}}
	report := &Report{Results: []Result{
		{ID: "a", Source: SourcePrometheus, Status: StatusPassed},
		{ID: "a", Source: SourceCollector, Status: StatusExpectedFailure},
		{ID: "b", Source: SourcePrometheus, Status: StatusPassed},
		{ID: "b", Source: SourceCollector, Status: StatusUnsupported},
	}}
	stdout, err := gate(m, report, false)
	if err != nil {
		t.Fatal(err)
	}
	want := "a/collector: expected failure\nb/collector: unsupported\nChecked 3 implemented source scenarios; 1 expected failures and 0 not implemented\n"
	if stdout != want {
		t.Errorf("stdout = %q, want %q", stdout, want)
	}
}

// Source: check_matrix.py, which failed strict runs on any unimplemented case.
func TestStrictGateFailsOnUnimplementedCaseButImplementedOnlyDoesNot(t *testing.T) {
	m := &Matrix{Cases: []Case{
		{ID: "a", Owners: []string{SourcePrometheus}, Status: StatusImplemented, Scenarios: []string{"baseline"}},
		{ID: "b", Owners: []string{SourcePrometheus}, Status: "unimplemented"},
	}}
	report := &Report{Results: []Result{{ID: "a", Source: SourcePrometheus, Status: StatusPassed}}}
	if _, err := gate(m, report, true); err != nil {
		t.Errorf("implemented-only gate failed: %v", err)
	}
	_, err := gate(m, report, false)
	if err == nil || !strings.Contains(err.Error(), "b/prometheus: not implemented") {
		t.Errorf("strict gate error = %v, want b/prometheus: not implemented", err)
	}
}

// Source: check_matrix.py, which cross-checked each Bingen output against its scenario result.
func TestGateRejectsBingenOutputDisagreeingWithScenarioResult(t *testing.T) {
	m := &Matrix{Cases: []Case{{ID: "a", Owners: []string{SourcePrometheus}, Status: StatusImplemented, Scenarios: []string{"baseline"}, BingenOutputs: []string{"allocation"}}}}
	output := BingenOutput{Check: "cluster-prometheus", Output: "allocation", Source: SourcePrometheus, Status: StatusPassed}
	for _, tc := range []struct {
		name     string
		scenario string
		wantErr  bool
	}{
		{"passed agrees", StatusPassed, false},
		{"expected failure scenario may hold a passed output", StatusExpectedFailure, false},
		{"missing scenario disagrees", StatusMissing, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			report := &Report{Results: []Result{{ID: "a", Source: SourcePrometheus, Status: tc.scenario}}, BingenOutputs: []BingenOutput{output}}
			_, err := gate(m, report, true)
			if (err != nil) != tc.wantErr {
				t.Errorf("error = %v, want error %v", err, tc.wantErr)
			}
		})
	}
}

// Source: regression_local.py matrix_results bingen/expected-failure status derivation.
func TestDeriveBingenStatuses(t *testing.T) {
	m := &Matrix{Cases: []Case{{ID: "a", Owners: []string{SourcePrometheus}, Status: StatusImplemented, Scenarios: []string{"baseline"}, BingenOutputs: []string{"allocation", "asset"}}}}
	result := func(output, status string) BingenResult {
		return BingenResult{Output: output, Source: SourcePrometheus, Status: status}
	}
	for _, tc := range []struct {
		name    string
		results []BingenResult
		want    string
	}{
		{"all passed", []BingenResult{result("allocation", StatusPassed), result("asset", StatusPassed)}, StatusPassed},
		{"one failed", []BingenResult{result("allocation", StatusPassed), result("asset", StatusFailed)}, StatusFailed},
		{"expected failure", []BingenResult{result("allocation", StatusPassed), result("asset", StatusExpectedFailure)}, StatusExpectedFailure},
		{"failure outranks expected failure", []BingenResult{result("allocation", StatusExpectedFailure), result("asset", StatusFailed)}, StatusFailed},
		{"one output absent", []BingenResult{result("allocation", StatusPassed)}, StatusMissing},
		{"output repeated instead of second output", []BingenResult{result("allocation", StatusPassed), result("allocation", StatusPassed)}, StatusMissing},
		{"other source ignored", []BingenResult{result("allocation", StatusPassed), {Output: "asset", Source: SourceCollector, Status: StatusPassed}}, StatusMissing},
		{"unrecognized status", []BingenResult{result("allocation", StatusPassed), result("asset", "weird")}, StatusFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := statuses(derive(t, m, []Check{{Name: "cluster-prometheus", BingenResults: tc.results}}))["a/prometheus"]
			if got != tc.want {
				t.Errorf("status = %q, want %q", got, tc.want)
			}
		})
	}
	failed := derive(t, m, []Check{{Name: "cluster-prometheus", ExitCode: 1, BingenResults: []BingenResult{result("allocation", StatusPassed), result("asset", StatusPassed)}}})
	if got := statuses(failed)["a/prometheus"]; got != StatusFailed {
		t.Errorf("non-zero exit status = %q, want %q", got, StatusFailed)
	}
}

// Source: check_matrix.py, which read matrix-results.json and rejected Bingen entries with other fields.
func TestReadReportRequiresExactBingenFields(t *testing.T) {
	good := `{"check":"c","output":"allocation","source":"prometheus","status":"passed","detail":"d"}`
	for _, tc := range []struct {
		name  string
		entry string
		ok    bool
	}{
		{"exact fields", good, true},
		{"missing detail", `{"check":"c","output":"allocation","source":"prometheus","status":"passed"}`, false},
		{"extra field", `{"check":"c","output":"allocation","source":"prometheus","status":"passed","detail":"d","x":1}`, false},
		{"renamed field", `{"check":"c","output":"allocation","source":"prometheus","status":"passed","details":"d"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "results.json")
			if err := os.WriteFile(path, []byte(`{"results":[],"bingenOutputs":[`+tc.entry+`]}`), 0o644); err != nil {
				t.Fatal(err)
			}
			report, err := ReadReport(path)
			if tc.ok != (err == nil) {
				t.Fatalf("error = %v, want ok %v", err, tc.ok)
			}
			if tc.ok && len(report.BingenOutputs) != 1 {
				t.Errorf("BingenOutputs = %+v, want one entry", report.BingenOutputs)
			}
		})
	}
}

// Source: scenarios.py, whose name lists the runner and probes iterate.
func TestScenarioRegistry(t *testing.T) {
	looped := LoopedScenarios()
	all := AllScenarios()
	if looped[0] != "baseline" {
		t.Errorf("first looped scenario = %q, want baseline", looped[0])
	}
	if want := 1 + len(OwnFixtureScenarios) + len(BaselineFixtureScenarios) + len(WorldScenarios); len(looped) != want {
		t.Errorf("looped scenarios = %d, want %d", len(looped), want)
	}
	if !slices.Equal(all[len(looped):], SingleSourceScenarios) {
		t.Errorf("single-source scenarios = %v, want %v after the looped ones", all[len(looped):], SingleSourceScenarios)
	}
	seen := map[string]bool{}
	for _, name := range all {
		if seen[name] {
			t.Errorf("scenario %q is registered twice", name)
		}
		seen[name] = true
	}
	for _, name := range PrometheusOnlyWorldScenarios {
		if !slices.Contains(WorldScenarios, name) {
			t.Errorf("Prometheus-only %q is not a world scenario", name)
		}
	}
}

// Source: scenarios.py; every scenario name the matrix uses must be one the runner knows.
func TestMatrixScenariosAreRegistered(t *testing.T) {
	all := AllScenarios()
	for _, c := range loadMatrix(t).Cases {
		for _, s := range c.Scenarios {
			if !slices.Contains(all, s) {
				t.Errorf("case %s names unregistered scenario %q", c.ID, s)
			}
		}
	}
}

// Source: regression_local.py, which listed uncovered and unsupported cases for the JUnit report.
func TestGaps(t *testing.T) {
	m := &Matrix{Cases: []Case{
		{ID: "a", Owners: []string{SourcePrometheus, SourceCollector}, Status: "unimplemented"},
		{ID: "b", Owners: []string{SourceCollector}, Status: "unimplemented", Mandatory: true, Unsupported: []string{SourcePrometheus}},
		{ID: "c", Owners: []string{SourcePrometheus}, Status: StatusImplemented},
	}}
	uncovered, mandatory, unsupported := m.Gaps()
	if want := []string{"a/prometheus", "a/collector"}; !slices.Equal(uncovered, want) {
		t.Errorf("uncovered = %v, want %v", uncovered, want)
	}
	if want := []string{"b/collector"}; !slices.Equal(mandatory, want) {
		t.Errorf("mandatory = %v, want %v", mandatory, want)
	}
	if want := []string{"b/prometheus"}; !slices.Equal(unsupported, want) {
		t.Errorf("unsupported = %v, want %v", unsupported, want)
	}
}

func TestReportJSONShape(t *testing.T) {
	data, err := json.Marshal(derive(t, &Matrix{Cases: []Case{{ID: "a", Owners: []string{SourcePrometheus}, Status: StatusImplemented, Scenarios: []string{"baseline"}}}}, pass("cluster-prometheus")))
	if err != nil {
		t.Fatal(err)
	}
	want := `{"results":[{"id":"a","source":"prometheus","status":"passed","checks":["cluster-prometheus"]}],"bingenOutputs":[]}`
	if string(data) != want {
		t.Errorf("report = %s, want %s", data, want)
	}
}
