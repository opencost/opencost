package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestFlagErrors(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"nothing", nil, "--docker-host, --source-archive, --module-cache and --output are required"},
		{"no output", []string{"--docker-host", "unix:///s", "--source-archive", "a", "--module-cache", "c"}, "--output are required"},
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
