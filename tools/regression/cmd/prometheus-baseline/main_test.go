package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func baseArgs(output string, extra ...string) []string {
	args := []string{"--anchor", "2026-12-13T00:00:00Z", "--node-uid", "node-uid", "--pod-uid", "pod-uid", "--namespace-uid", "namespace-uid", "--container", "app", "--fixture", "../../baseline.json", "--output", output}
	return append(args, extra...)
}

// Source: test_prometheus_scenarios.py ran the generator as a process and read its exit code and stderr.
func TestRunExitCodeAndStreams(t *testing.T) {
	for _, tc := range []struct {
		name       string
		args       func(output string) []string
		wantCode   int
		wantStderr string
		wantOutput bool
	}{
		{"UTC midnight succeeds", func(o string) []string { return baseArgs(o) }, 0, "", true},
		{"anchor off midnight", func(o string) []string {
			args := baseArgs(o)
			args[1] = "2026-12-13T01:00:00Z"
			return args
		}, 2, "anchor must be UTC midnight", false},
		{"container required", func(o string) []string { return baseArgs(o)[:8] }, 2, "--container is required", false},
		{"fixture unreadable", func(o string) []string { return baseArgs(o, "--fixture", "missing.json") }, 1, "missing.json", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			output := filepath.Join(t.TempDir(), "baseline.om")
			var stderr bytes.Buffer
			if code := run(tc.args(output), &stderr); code != tc.wantCode {
				t.Fatalf("exit code %d, want %d; stderr: %s", code, tc.wantCode, stderr.String())
			}
			if !strings.Contains(stderr.String(), tc.wantStderr) {
				t.Errorf("stderr %q, want it to contain %q", stderr.String(), tc.wantStderr)
			}
			data, err := os.ReadFile(output)
			if tc.wantOutput {
				if err != nil || !bytes.HasSuffix(data, []byte("# EOF\n")) {
					t.Errorf("output not written: %v", err)
				}
			} else if err == nil {
				t.Error("output written despite failure")
			}
		})
	}
}
