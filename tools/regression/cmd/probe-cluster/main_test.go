package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestFlagErrors(t *testing.T) {
	complete := []string{"--docker-host", "unix:///var/run/docker.sock", "--stage-dir", "s", "--linux-arch", "amd64", "--output", "o", "--workspace", "w"}
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"nothing", nil, "--docker-host is required"},
		{"no workspace", complete[:8], "--workspace is required"},
		{"agent without anchor", append(append([]string{}, complete...), "--agent-binary", "a"), "--agent-binary and --anchor must be provided together"},
		{"tcp docker host", append([]string{"--docker-host", "tcp://h:1"}, complete[2:]...), "docker-host must be a local Unix socket URI"},
		{"unknown scenario", append(append([]string{}, complete...), "--scenario", "nope"), `invalid --scenario "nope"`},
		{"missing agent binary", append(append([]string{}, complete...), "--agent-binary", "/no/such/agent", "--anchor", "2026-12-16T00:00:00Z"), "no such file"},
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
