package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func complete(extra ...string) []string {
	return append([]string{"--docker-host", "unix:///s", "--source-archive", "a", "--agent-binary", "b", "--collector-fixture", "c", "--probe-cluster", "p",
		"--stage-dir", "s", "--workspace", "w", "--linux-arch", "amd64", "--anchor", "2026-12-16T00:00:00Z", "--source", "prometheus"}, extra...)
}

func TestFlagErrors(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"nothing", nil, "--docker-host is required"},
		{"no probe binary", []string{"--docker-host", "unix:///s", "--source-archive", "a", "--agent-binary", "b", "--collector-fixture", "c"}, "--probe-cluster is required"},
		{"unknown scenario", complete("--scenario", "nope"), `invalid --scenario "nope"`},
		{"tcp docker host", append([]string{"--docker-host", "tcp://h:1"}, complete()[2:]...), "Docker sockets must be local Unix paths"},
		{"unknown flag", []string{"--nope"}, "flag provided but not defined"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := run(context.Background(), test.args, &stdout, &stderr); code != 2 {
				t.Fatalf("exit code %d, want 2; stderr %q", code, stderr.String())
			}
			if !strings.Contains(stderr.String(), test.want) {
				t.Fatalf("stderr %q does not mention %q", stderr.String(), test.want)
			}
		})
	}
}
