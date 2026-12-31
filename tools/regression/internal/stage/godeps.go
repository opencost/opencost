package stage

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/opencost/opencost/tools/regression/internal/probe"
)

// Modules are the Go modules whose dependencies the deterministic gates need.
var Modules = []string{".", "core", "modules/prometheus-source", "modules/collector-source", "modules/pricing/basic", "modules/pricing/public"}

var goVersion = regexp.MustCompile(`(?m)^go (\S+)$`)

// GoOptions say which toolchain populates which module cache for which Linux architecture.
type GoOptions struct {
	RepoRoot      string
	Go            string
	ModuleCache   string
	LinuxArch     string
	VerifyOffline bool
	NewShell      probe.ShellFactory
	Stdout        io.Writer
}

// StageGoDependencies enumerates every module's dependencies, tests included, for the host and
// for linux/LinuxArch with the module cache set to ModuleCache and no toolchain download. With
// VerifyOffline the proxy and checksum database are off, so a missing module fails.
func StageGoDependencies(o GoOptions) error {
	if o.LinuxArch != "amd64" && o.LinuxArch != "arm64" {
		return fmt.Errorf("invalid linux-arch %q", o.LinuxArch)
	}
	goBinary, err := filepath.Abs(o.Go)
	if err != nil {
		return err
	}
	if _, err := os.Stat(goBinary); err != nil {
		return err
	}
	if err := os.MkdirAll(o.ModuleCache, 0o755); err != nil {
		return err
	}
	cache, err := filepath.Abs(o.ModuleCache)
	if err != nil {
		return err
	}
	temporary, err := os.MkdirTemp("", "opencost-regression-go-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(temporary)
	environment := []string{
		"PATH=" + os.Getenv("PATH"), "HOME=" + temporary, "GOCACHE=" + filepath.Join(temporary, "build-cache"),
		"GOMODCACHE=" + cache, "GOTOOLCHAIN=local", "GOWORK=off", "GOFLAGS=-mod=readonly", "CGO_ENABLED=0",
	}
	if o.VerifyOffline {
		environment = append(environment, "GOPROXY=off", "GOSUMDB=off")
	}
	expected, err := ModulesGoVersion(o.RepoRoot, Modules)
	if err != nil {
		return err
	}
	out, err := o.NewShell(environment, "").Run(goBinary, "env", "GOVERSION")
	if err != nil {
		return err
	}
	if actual := strings.TrimSpace(string(out)); actual != "go"+expected {
		return fmt.Errorf("expected go%s, got %s", expected, actual)
	}
	for _, target := range []string{"host", "linux/" + o.LinuxArch} {
		targetEnvironment := environment
		if target != "host" {
			targetEnvironment = append(append([]string{}, environment...), "GOOS=linux", "GOARCH="+o.LinuxArch)
		}
		for _, module := range Modules {
			fmt.Fprintf(o.Stdout, "Staging Go dependencies for %s (%s)\n", module, target)
			if _, err := o.NewShell(targetEnvironment, filepath.Join(o.RepoRoot, module)).Run(goBinary, "list", "-deps", "-test", "./..."); err != nil {
				return err
			}
		}
	}
	fmt.Fprintln(o.Stdout, "Go module dependency enumeration completed; use GOPROXY=off and GOSUMDB=off for offline execution")
	return nil
}

// ModulesGoVersion returns the one Go version every module's go.mod declares.
func ModulesGoVersion(root string, modules []string) (string, error) {
	versions := map[string]bool{}
	for _, module := range modules {
		data, err := os.ReadFile(filepath.Join(root, module, "go.mod"))
		if err != nil {
			return "", err
		}
		match := goVersion.FindSubmatch(data)
		if match == nil {
			return "", fmt.Errorf("missing Go version in %s/go.mod", module)
		}
		versions[string(match[1])] = true
	}
	if len(versions) != 1 {
		var all []string
		for version := range versions {
			all = append(all, version)
		}
		sort.Strings(all)
		return "", fmt.Errorf("module Go versions differ: %v", all)
	}
	for version := range versions {
		return version, nil
	}
	return "", errors.New("no modules")
}
