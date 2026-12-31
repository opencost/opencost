package stage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/opencost/opencost/tools/regression/internal/fakeshell"
	"github.com/opencost/opencost/tools/regression/internal/probe"
)

func digest(content string) string {
	sum := sha256.Sum256([]byte(content))
	return hex.EncodeToString(sum[:])
}

// stagedRoot writes a versions.json pinning the four files a linux-amd64 host downloads,
// served by the returned server, and returns the tools/regression directory.
func stagedRoot(t *testing.T, files map[string]string) (string, *httptest.Server) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		content, ok := files[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, content)
	}))
	t.Cleanup(server.Close)
	versions := map[string]any{
		"kwokctl": map[string]any{"version": "v0.8.0", "sha256": map[string]string{
			"linux-amd64": digest(files["/v0.8.0/kwokctl-linux-amd64"]), "linux-arm64": digest(files["/v0.8.0/kwokctl-linux-arm64"])}},
		"kubectl": map[string]any{"version": "v1.36.1", "sha256": map[string]string{
			"linux-amd64": digest(files["/v1.36.1/bin/linux/amd64/kubectl"]), "linux-arm64": digest(files["/v1.36.1/bin/linux/arm64/kubectl"])}},
		"images": map[string]string{"prometheus": "prom:3", "busybox": "busybox:1"},
	}
	root := t.TempDir()
	data, _ := json.Marshal(versions)
	if err := os.WriteFile(filepath.Join(root, "versions.json"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	return root, server
}

var served = map[string]string{
	"/v0.8.0/kwokctl-linux-amd64":      "kwok-host",
	"/v0.8.0/kwokctl-linux-arm64":      "kwok-arm",
	"/v1.36.1/bin/linux/amd64/kubectl": "kubectl-host",
	"/v1.36.1/bin/linux/arm64/kubectl": "kubectl-arm",
}

func imageOptions(root string, server *httptest.Server, docker *fakeshell.Shell) ImageOptions {
	return ImageOptions{
		Root: root, DockerHost: "unix:///var/run/docker.sock", Output: filepath.Join(root, "stage"),
		HostOS: "linux", HostArch: "amd64", KwokBase: server.URL, KubeBase: server.URL,
		NewShell: docker.Factory(), Stdout: &strings.Builder{},
	}
}

func TestStageImagesInstallsVerifiedBinaries(t *testing.T) {
	root, server := stagedRoot(t, served)
	docker := &fakeshell.Shell{}
	o := imageOptions(root, server, docker)
	o.LinuxArch = "arm64"
	if err := StageImages(context.Background(), o); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{"kwokctl": "kwok-host", "kubectl": "kubectl-host", "kubectl-linux": "kubectl-arm", "kwokctl-linux": "kwok-arm"} {
		path := filepath.Join(o.Output, name)
		data, err := os.ReadFile(path)
		info, _ := os.Stat(path)
		if err != nil || string(data) != want || info.Mode().Perm() != 0o755 {
			t.Errorf("%s = %q, mode %v, %v; want %q with mode 0755", name, data, info.Mode(), err, want)
		}
	}
	if got, want := strings.Join(docker.Commands(), "|"), "docker pull busybox:1|docker pull prom:3"; got != want {
		t.Errorf("pulls %q, want %q", got, want)
	}
	env := strings.Join(docker.Calls[0].Env, " ")
	if !strings.Contains(env, "DOCKER_HOST=unix:///var/run/docker.sock") || strings.Contains(env, "DOCKER_CONFIG="+os.Getenv("HOME")) {
		t.Errorf("pull environment %q must name the dedicated daemon and a private Docker config", env)
	}
}

func TestStageImagesRefusals(t *testing.T) {
	tests := []struct {
		name   string
		change func(*ImageOptions, *fakeshell.Shell)
		files  map[string]string
		want   string
		pulled bool
	}{
		{"TCP daemon", func(o *ImageOptions, _ *fakeshell.Shell) { o.DockerHost = "tcp://host:2375" }, served, "docker-host must be a local Unix socket URI", false},
		{"unsupported platform", func(o *ImageOptions, _ *fakeshell.Shell) { o.HostOS = "windows" }, served, "unsupported kwokctl platform: windows-amd64", false},
		{"unsupported architecture", func(o *ImageOptions, _ *fakeshell.Shell) { o.HostArch = "386" }, served, "unsupported kwokctl platform: linux-", false},
		{"pre-existing output", func(o *ImageOptions, _ *fakeshell.Shell) {
			os.MkdirAll(o.Output, 0o755)
			os.WriteFile(filepath.Join(o.Output, "kubectl"), []byte("mine"), 0o644)
		}, served, "refusing to overwrite", false},
		{"download not matching its pin", nil, map[string]string{
			"/v0.8.0/kwokctl-linux-amd64": "kwok-host", "/v1.36.1/bin/linux/amd64/kubectl": "kubectl-host",
			"/v0.8.0/kwokctl-linux-arm64": "kwok-arm", "/v1.36.1/bin/linux/arm64/kubectl": "kubectl-arm"}, "download did not match the pinned SHA-256", false},
		{"image pull failure", func(_ *ImageOptions, d *fakeshell.Shell) {
			d.Respond = func(string) probe.Result { return probe.Result{Code: 1, Stderr: []byte("pull denied")} }
		}, served, "pull denied", true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			root, server := stagedRoot(t, served)
			if test.name == "download not matching its pin" {
				// Pins were computed from the good files; serve different bytes.
				server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "tampered") })
			}
			docker := &fakeshell.Shell{}
			o := imageOptions(root, server, docker)
			if test.change != nil {
				test.change(&o, docker)
			}
			err := StageImages(context.Background(), o)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error %v, want one containing %q", err, test.want)
			}
			if !test.pulled && docker.Count("docker pull") != 0 {
				t.Errorf("pulled images despite the refusal: %v", docker.Commands())
			}
			if entries, _ := os.ReadDir(o.Output); test.name != "pre-existing output" && len(entries) != 0 {
				t.Errorf("refusal left staged files behind: %v", entries)
			}
		})
	}
}

func TestStageImagesDefaultsLinuxArchToHost(t *testing.T) {
	root, server := stagedRoot(t, served)
	o := imageOptions(root, server, &fakeshell.Shell{})
	if err := StageImages(context.Background(), o); err != nil {
		t.Fatal(err)
	}
	if data, _ := os.ReadFile(filepath.Join(o.Output, "kubectl-linux")); string(data) != "kubectl-host" {
		t.Fatalf("kubectl-linux = %q, want the amd64 download for an amd64 host", data)
	}
}

func TestStageImagesNotFound(t *testing.T) {
	root, server := stagedRoot(t, served)
	server.Config.Handler = http.NotFoundHandler()
	err := StageImages(context.Background(), imageOptions(root, server, &fakeshell.Shell{}))
	if err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("a missing release was accepted: %v", err)
	}
}

func goModules(t *testing.T, versions map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for _, module := range Modules {
		version := versions[module]
		if version == "" {
			version = "1.27.3"
		}
		dir := filepath.Join(root, module)
		os.MkdirAll(dir, 0o755)
		os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module m\n\ngo "+version+"\n"), 0o644)
	}
	return root
}

func goOptions(t *testing.T, root string, shell *fakeshell.Shell) GoOptions {
	t.Helper()
	toolchain := filepath.Join(t.TempDir(), "go")
	os.WriteFile(toolchain, nil, 0o755)
	return GoOptions{RepoRoot: root, Go: toolchain, ModuleCache: filepath.Join(t.TempDir(), "cache"), LinuxArch: "arm64", NewShell: shell.Factory(), Stdout: &strings.Builder{}}
}

func goVersionAnswer(version string) func(string) probe.Result {
	return func(command string) probe.Result {
		if strings.HasSuffix(command, "env GOVERSION") {
			return probe.Result{Stdout: []byte(version + "\n")}
		}
		return probe.Result{}
	}
}

func TestStageGoDependenciesEnumeratesEveryModuleForHostAndLinux(t *testing.T) {
	root := goModules(t, nil)
	shell := &fakeshell.Shell{Respond: goVersionAnswer("go1.27.3")}
	o := goOptions(t, root, shell)
	if err := StageGoDependencies(o); err != nil {
		t.Fatal(err)
	}
	var listed []fakeshell.Call
	for _, call := range shell.Calls {
		if strings.Contains(call.Command, " list -deps -test ./...") {
			listed = append(listed, call)
		}
	}
	if len(listed) != 2*len(Modules) {
		t.Fatalf("%d go list runs, want %d", len(listed), 2*len(Modules))
	}
	for i, call := range listed {
		module, linux := Modules[i%len(Modules)], i >= len(Modules)
		if call.Dir != filepath.Join(root, module) {
			t.Errorf("run %d in %s, want module %s", i, call.Dir, module)
		}
		env := strings.Join(call.Env, " ")
		if linux != strings.Contains(env, "GOOS=linux GOARCH=arm64") {
			t.Errorf("run %d environment %q: linux target = %v", i, env, linux)
		}
		for _, required := range []string{"GOMODCACHE=" + o.ModuleCache, "GOTOOLCHAIN=local", "GOWORK=off", "GOFLAGS=-mod=readonly", "CGO_ENABLED=0"} {
			if !strings.Contains(env, required) {
				t.Errorf("run %d environment lacks %s", i, required)
			}
		}
		if strings.Contains(env, "GOPROXY=off") {
			t.Errorf("run %d disabled the proxy without --verify-offline", i)
		}
	}
}

func TestStageGoDependenciesVerifyOfflineDisablesNetwork(t *testing.T) {
	shell := &fakeshell.Shell{Respond: goVersionAnswer("go1.27.3")}
	o := goOptions(t, goModules(t, nil), shell)
	o.VerifyOffline = true
	if err := StageGoDependencies(o); err != nil {
		t.Fatal(err)
	}
	for _, call := range shell.Calls {
		if env := strings.Join(call.Env, " "); !strings.Contains(env, "GOPROXY=off") || !strings.Contains(env, "GOSUMDB=off") {
			t.Fatalf("%s ran with network module access: %s", call.Command, env)
		}
	}
}

func TestStageGoDependenciesRefusals(t *testing.T) {
	tests := []struct {
		name      string
		versions  map[string]string
		toolchain string
		arch      string
		want      string
	}{
		{"toolchain of another version", nil, "go1.26.0", "arm64", "expected go1.27.3, got go1.26.0"},
		{"modules disagree", map[string]string{"core": "1.26.1"}, "go1.27.3", "arm64", "module Go versions differ: [1.26.1 1.27.3]"},
		{"unknown architecture", nil, "go1.27.3", "riscv64", `invalid linux-arch "riscv64"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			shell := &fakeshell.Shell{Respond: goVersionAnswer(test.toolchain)}
			o := goOptions(t, goModules(t, test.versions), shell)
			o.LinuxArch = test.arch
			err := StageGoDependencies(o)
			if err == nil || err.Error() != test.want {
				t.Fatalf("error %v, want %q", err, test.want)
			}
			if shell.Count("") > 1 {
				t.Errorf("enumerated dependencies despite the refusal: %v", shell.Commands())
			}
		})
	}
}

func TestStageGoDependenciesMissingToolchainAndVersion(t *testing.T) {
	o := goOptions(t, goModules(t, nil), &fakeshell.Shell{})
	o.Go = filepath.Join(t.TempDir(), "absent")
	if err := StageGoDependencies(o); err == nil {
		t.Fatal("a missing Go toolchain was accepted")
	}
	root := goModules(t, nil)
	os.WriteFile(filepath.Join(root, "core", "go.mod"), []byte("module m\n"), 0o644)
	if _, err := ModulesGoVersion(root, Modules); err == nil || err.Error() != "missing Go version in core/go.mod" {
		t.Fatalf("a go.mod without a version was accepted: %v", err)
	}
}
