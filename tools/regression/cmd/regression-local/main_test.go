package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestFlagErrors(t *testing.T) {
	complete := func(extra ...string) []string {
		return append([]string{"--docker-host", "unix:///var/run/docker.sock", "--stage-dir", "s", "--module-cache", "m",
			"--workspace", "w", "--output", "w/results", "--linux-arch", "amd64", "--repo-root", t.TempDir()}, extra...)
	}
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"nothing", nil, "--docker-host is required"},
		{"no output", []string{"--docker-host", "unix:///s", "--stage-dir", "s", "--module-cache", "m", "--workspace", "w"}, "--output is required"},
		{"no architecture", []string{"--docker-host", "unix:///s", "--stage-dir", "s", "--module-cache", "m", "--workspace", "w", "--output", "o"}, "--linux-arch is required"},
		{"unknown flag", []string{"--nope"}, "flag provided but not defined"},
		{"tcp docker host", append(complete(), "--docker-host", "tcp://127.0.0.1:2375"), "docker-host must be a Unix socket URI"},
		{"unknown architecture", append(complete(), "--linux-arch", "386"), `invalid --linux-arch "386"`},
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
