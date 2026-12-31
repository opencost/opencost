package offline

import (
	"bufio"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/opencost/opencost/tools/regression/internal/probe"
)

// UnitOptions name the inputs of the offline unit probe.
type UnitOptions struct {
	Root          string // tools/regression, which holds versions.json
	DockerHost    string
	SourceArchive string
	ModuleCache   string
	Output        string
	Shells        Shells
	Stdout        io.Writer
}

// UnitChecks are the checks the container must report, each exactly once.
func UnitChecks() []string {
	checks := []string{"network", "format", "build-agent", "build-native-replay-agent"}
	for _, tool := range []string{"collector-fixture", "bingen-export", "bingen-inspect", "probe-cluster", "validate-baseline", "validate-no-workload", "validate-time-windows", "validate-world"} {
		checks = append(checks, "build-"+tool)
	}
	for _, module := range []string{"root", "core", "prometheus", "collector", "pricing-basic", "pricing-public"} {
		checks = append(checks, "test-"+module, "vet-"+module)
	}
	sort.Strings(checks)
	return checks
}

type status struct {
	Name string
	Code int
}

type testSuite struct {
	XMLName  xml.Name   `xml:"testsuite"`
	Name     string     `xml:"name,attr"`
	Tests    int        `xml:"tests,attr"`
	Failures int        `xml:"failures,attr"`
	Cases    []testCase `xml:"testcase"`
}

type testCase struct {
	Name    string   `xml:"name,attr"`
	Failure *failure `xml:"failure"`
}

type failure struct {
	Message string `xml:"message,attr"`
}

// parseStatuses reads status.tsv and requires the reported names to be exactly UnitChecks.
func parseStatuses(tsv string) ([]status, error) {
	var statuses []status
	scanner := bufio.NewScanner(strings.NewReader(tsv))
	for scanner.Scan() {
		name, code, ok := strings.Cut(scanner.Text(), "\t")
		value, err := strconv.Atoi(code)
		if !ok || err != nil {
			return nil, fmt.Errorf("malformed status line %q", scanner.Text())
		}
		statuses = append(statuses, status{name, value})
	}
	reported := make([]string, len(statuses))
	for i, s := range statuses {
		reported[i] = s.Name
	}
	sort.Strings(reported)
	expected := UnitChecks()
	if len(reported) != len(expected) {
		return nil, errors.New("unit container did not report every required check exactly once")
	}
	for i := range expected {
		if reported[i] != expected[i] {
			return nil, errors.New("unit container did not report every required check exactly once")
		}
	}
	return statuses, nil
}

func junit(statuses []status) testSuite {
	suite := testSuite{Name: "offline-unit-probe", Tests: len(statuses)}
	for _, s := range statuses {
		c := testCase{Name: s.Name}
		if s.Code != 0 {
			suite.Failures++
			c.Failure = &failure{Message: s.Name + " failed; see its log"}
		}
		suite.Cases = append(suite.Cases, c)
	}
	return suite
}

func writeJUnit(path string, suite testSuite) error {
	data, err := xml.MarshalIndent(suite, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append([]byte(xml.Header), append(data, '\n')...), 0o644)
}

// UnitProbe runs formatting, tests, vet and the tool builds inside a container with no
// network, from the source archive and a staged module cache, and keeps its logs, coverage
// profiles and a JUnit report in Output.
func UnitProbe(o UnitOptions) (err error) {
	if !strings.HasPrefix(o.DockerHost, "unix://") {
		return errors.New("docker-host must be a Unix socket URI")
	}
	source, err := filepath.Abs(o.SourceArchive)
	if err == nil {
		var info os.FileInfo
		if info, err = os.Stat(source); err == nil && !info.Mode().IsRegular() {
			err = errors.New("source archive must exist")
		}
	}
	if err != nil {
		return err
	}
	cache, err := filepath.Abs(o.ModuleCache)
	if err == nil {
		var info os.FileInfo
		if info, err = os.Stat(cache); err == nil && !info.IsDir() {
			err = errors.New("module cache must exist")
		}
	}
	if err != nil {
		return err
	}
	output, err := newDirectory(o.Output)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil && !errors.Is(err, errChecksFailed) {
			suite := testSuite{Name: "offline-unit-probe", Tests: 1, Failures: 1,
				Cases: []testCase{{Name: "probe-error", Failure: &failure{Message: err.Error()}}}}
			err = errors.Join(err, writeJUnit(filepath.Join(output, "junit.xml"), suite))
		}
	}()
	versions, err := probe.LoadVersions(o.Root)
	if err != nil {
		return err
	}
	image := versions.Images["go"]
	suffix, err := token()
	if err != nil {
		return err
	}
	name := "opencost-unit-" + suffix
	home, err := os.MkdirTemp("", "opencost-unit-docker-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(home)
	env := dockerEnv(home, o.DockerHost)
	docker, cleanup := o.Shells.Run(env, ""), o.Shells.Cleanup(env, "")
	if _, err := docker.Run("docker", "image", "inspect", image); err != nil {
		return err
	}
	created := false
	defer func() {
		if created {
			if result := cleanup.Try("docker", "rm", "-f", name); result.Code != 0 {
				err = errors.Join(err, errors.New("failed to remove unit test container: "+strings.TrimSpace(string(result.Stderr))))
			}
		}
	}()
	if _, err := docker.Run("docker", "create", "--name", name, "--network", "none", "-e", "GOTOOLCHAIN=local",
		"-e", "GOPROXY=off", "-e", "GOSUMDB=off", "-e", "GOWORK=off", "-e", "GOFLAGS=-mod=readonly",
		"-e", "CGO_ENABLED=0", "-e", "GOMAXPROCS=1", "-e", "GOMEMLIMIT=2500MiB",
		"-e", "GOMODCACHE=/tmp/module-cache", image, "/bin/bash", "-c", unitScript); err != nil {
		return err
	}
	created = true
	if _, err := docker.Run("docker", "cp", source, name+":/tmp/source.tar"); err != nil {
		return err
	}
	if _, err := docker.Run("docker", "cp", cache, name+":/tmp/module-cache"); err != nil {
		return err
	}
	start := docker.Try("docker", "start", "-a", name)
	if err := os.WriteFile(filepath.Join(output, "container.log"), []byte(start.Output()), 0o644); err != nil {
		return err
	}
	if _, err := docker.Run("docker", "cp", name+":/results/.", output); err != nil {
		return err
	}
	tsv, err := os.ReadFile(filepath.Join(output, "status.tsv"))
	if err != nil {
		return err
	}
	statuses, err := parseStatuses(string(tsv))
	if err != nil {
		return err
	}
	suite := junit(statuses)
	if err := writeJUnit(filepath.Join(output, "junit.xml"), suite); err != nil {
		return err
	}
	if start.Code != 0 || suite.Failures > 0 {
		return fmt.Errorf("offline unit probe failed; see retained logs: %w", errChecksFailed)
	}
	fmt.Fprintln(o.Stdout, "All unit and vet checks passed inside a network-disabled container")
	return nil
}
