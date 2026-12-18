package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const testMatrix = `{"version":1,"cases":[
 {"id":"a","owners":["prometheus"],"status":"implemented","scenarios":["baseline"]},
 {"id":"b","owners":["prometheus"],"status":"unimplemented"}]}`

func write(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// Source: test_matrix_results.py, which ran check_matrix.py as a process and read its exit code and streams.
func TestRunGateExitCodeAndStreams(t *testing.T) {
	dir := t.TempDir()
	matrixPath := write(t, dir, "matrix.json", testMatrix)
	passing := write(t, dir, "passing.json", `{"results":[{"id":"a","source":"prometheus","status":"passed"}]}`)
	failing := write(t, dir, "failing.json", `{"results":[{"id":"a","source":"prometheus","status":"failed"}]}`)
	for _, tc := range []struct {
		name       string
		args       []string
		wantCode   int
		wantStdout string
		wantStderr string
	}{
		{"implemented-only passes", []string{"gate", "--matrix", matrixPath, "--results", passing, "--implemented-only"}, 0, "b/prometheus: not implemented", ""},
		{"strict fails on unimplemented", []string{"gate", "--matrix", matrixPath, "--results", passing}, 1, "", "b/prometheus: not implemented"},
		{"failed scenario", []string{"gate", "--matrix", matrixPath, "--results", failing, "--implemented-only"}, 1, "", "a/prometheus: failed"},
		{"results required", []string{"gate", "--matrix", matrixPath}, 2, "", "requires --results"},
		{"unknown command", []string{"nope"}, 2, "", "unknown command"},
		{"no command", nil, 2, "", "usage"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := run(tc.args, &stdout, &stderr); code != tc.wantCode {
				t.Errorf("exit code = %d, want %d (stderr %q)", code, tc.wantCode, stderr.String())
			}
			if !strings.Contains(stdout.String(), tc.wantStdout) || !strings.Contains(stderr.String(), tc.wantStderr) {
				t.Errorf("stdout %q stderr %q, want %q and %q", stdout.String(), stderr.String(), tc.wantStdout, tc.wantStderr)
			}
		})
	}
}

func TestRunDeriveThenGate(t *testing.T) {
	dir := t.TempDir()
	matrixPath := write(t, dir, "matrix.json", testMatrix)
	checks := write(t, dir, "checks.json", `{"elapsedSeconds":1,"checks":[{"name":"cluster-prometheus","exitCode":0,"elapsedSeconds":1,"log":"l"}]}`)
	results := filepath.Join(dir, "results.json")
	junit := filepath.Join(dir, "junit.xml")
	var stdout, stderr bytes.Buffer
	if code := run([]string{"derive", "--matrix", matrixPath, "--checks", checks, "--output", results}, &stdout, &stderr); code != 0 {
		t.Fatalf("derive exit code = %d: %s", code, stderr.String())
	}
	if code := run([]string{"gate", "--matrix", matrixPath, "--results", results, "--implemented-only"}, &stdout, &stderr); code != 0 {
		t.Fatalf("gate exit code = %d: %s", code, stderr.String())
	}
	if code := run([]string{"junit", "--matrix", matrixPath, "--checks", checks, "--output", junit}, &stdout, &stderr); code != 0 {
		t.Fatalf("junit exit code = %d: %s", code, stderr.String())
	}
	data, err := os.ReadFile(junit)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `name="uncovered: b/prometheus"`) {
		t.Errorf("junit = %s, want the uncovered case b/prometheus", data)
	}
}
