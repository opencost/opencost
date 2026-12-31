// Package runner runs the local regression suite: it captures the source tree, runs the
// offline unit probe, runs every cluster scenario in a network-disabled controller, and gates
// the run on the scenario matrix. Every check keeps its own log in the output directory, and
// checks.json, matrix-results.json and junit.xml summarize the run.
package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/opencost/opencost/tools/regression/internal/matrix"
	"github.com/opencost/opencost/tools/regression/internal/offline"
)

// Steps are the probes a run starts. Each writes what it reports to log.
type Steps struct {
	Snapshot func(ctx context.Context, log io.Writer, archive, manifest string) error
	Unit     func(ctx context.Context, log io.Writer, o offline.UnitOptions) error
	Cluster  func(ctx context.Context, log io.Writer, o offline.ClusterOptions) error
}

// Options name a run's inputs. Output must be new, inside Workspace and outside RepoRoot.
type Options struct {
	RepoRoot        string
	DockerHost      string
	DaemonSocket    string // the dedicated Docker daemon's own socket path
	StageDir        string
	ModuleCache     string
	Workspace       string // private directory the Docker daemon can see
	Output          string // new directory inside Workspace
	LinuxArch       string
	ImplementedOnly bool
	Steps           Steps
	Stdout          io.Writer
	Now             func() time.Time
}

// UsageError is a refusal of the options before anything ran.
type UsageError struct{ error }

func (e UsageError) Unwrap() error { return e.error }

// ErrFailed is returned when any check failed, the run was interrupted, or the gate found a
// required case missing.
var ErrFailed = errors.New("local regression failed or required scenarios remain unimplemented")

var errInterrupted = errors.New("interrupted")

const (
	runnerErrorLog  = "runner-error.log"
	crossedMidnight = "Scenario crossed UTC midnight; its replay anchor is no longer current.\n"
)

type run struct {
	o       Options
	tools   string
	output  string
	stage   string
	cache   string
	matrix  *matrix.Matrix
	started time.Time

	mu      sync.Mutex
	results []matrix.Check
}

// Run executes the whole suite. Cancelling ctx stops the checks in flight, which still remove
// what they created, and starts no more. Run returns a UsageError for refused options and
// ErrFailed when the run completed without passing.
func Run(ctx context.Context, o Options) error {
	if o.Now == nil {
		o.Now = time.Now
	}
	r, err := prepare(o)
	if err != nil {
		return err
	}
	if err := writeJSON(filepath.Join(r.output, "run.json"), map[string]any{
		"anchorPolicy": "per scenario; negative controls share the restored anchor", "linuxArch": o.LinuxArch, "completeMatrix": false,
	}); err != nil {
		return err
	}
	executeErr := r.execute(ctx)
	return errors.Join(executeErr, r.finish(ctx))
}

func prepare(o Options) (*run, error) {
	if !strings.HasPrefix(o.DockerHost, "unix://") {
		return nil, UsageError{errors.New("docker-host must be a Unix socket URI")}
	}
	if o.LinuxArch != "amd64" && o.LinuxArch != "arm64" {
		return nil, UsageError{fmt.Errorf("invalid --linux-arch %q", o.LinuxArch)}
	}
	workspace, err := filepath.Abs(o.Workspace)
	if err != nil {
		return nil, UsageError{err}
	}
	output, err := filepath.Abs(o.Output)
	if err != nil {
		return nil, UsageError{err}
	}
	notInWorkspace := UsageError{errors.New("output must be a new directory inside an existing Docker-visible workspace")}
	if info, err := os.Stat(workspace); err != nil || !info.IsDir() || output == workspace || !within(workspace, output) {
		return nil, notInWorkspace
	}
	realWorkspace, err := resolve(workspace)
	if err != nil {
		return nil, UsageError{err}
	}
	realOutput, err := resolve(output)
	if err != nil {
		return nil, UsageError{err}
	}
	if !within(realWorkspace, realOutput) {
		return nil, notInWorkspace
	}
	root, err := resolve(o.RepoRoot)
	if err != nil {
		return nil, UsageError{err}
	}
	if within(root, realOutput) {
		return nil, UsageError{errors.New("output must be outside the working tree")}
	}
	stage, err := filepath.Abs(o.StageDir)
	if err != nil {
		return nil, UsageError{err}
	}
	cache, err := filepath.Abs(o.ModuleCache)
	if err != nil {
		return nil, UsageError{err}
	}
	if !isDir(stage) || !isDir(cache) {
		return nil, UsageError{errors.New("stage-dir and module-cache must exist")}
	}
	tools := filepath.Join(o.RepoRoot, "tools", "regression")
	m, err := matrix.Load(filepath.Join(tools, "matrix.json"))
	if err != nil {
		return nil, UsageError{err}
	}
	if err := os.MkdirAll(filepath.Dir(output), 0o755); err != nil {
		return nil, err
	}
	if err := os.Mkdir(output, 0o755); err != nil {
		return nil, UsageError{fmt.Errorf("output must be a new directory: %w", err)}
	}
	return &run{o: o, tools: tools, output: output, stage: stage, cache: cache, matrix: m, started: time.Now()}, nil
}

// execute runs every check and records an interruption or a runner error as a failed check,
// so the reports written afterwards show why the run stopped.
func (r *run) execute(parent context.Context) error {
	ctx, terminate := context.WithCancelCause(parent)
	defer terminate(nil)
	var background background
	err := r.checks(ctx, &background)
	if err != nil && !errors.Is(err, errInterrupted) {
		terminate(err)
	}
	if backgroundErr := background.wait(); err == nil {
		err = backgroundErr
	}
	if err == nil {
		err = r.gate(ctx)
	}
	switch {
	case errors.Is(err, errInterrupted):
		r.add(matrix.Check{Name: "interrupted", ExitCode: 1, Log: context.Cause(parent).Error()})
	case err != nil:
		r.add(matrix.Check{Name: "runner-error", ExitCode: 1, Log: runnerErrorLog})
		return os.WriteFile(filepath.Join(r.output, runnerErrorLog), []byte(err.Error()+"\n"), 0o644)
	}
	return nil
}

// background runs the concurrent checks and keeps the first error one returned.
type background struct {
	sync.WaitGroup
	mu  sync.Mutex
	err error
}

func (b *background) start(f func() error) {
	b.Go(func() {
		if err := f(); err != nil {
			b.mu.Lock()
			defer b.mu.Unlock()
			if b.err == nil {
				b.err = err
			}
		}
	})
}

func (b *background) wait() error {
	b.Wait()
	return b.err
}

func (r *run) checks(ctx context.Context, background *background) error {
	archive := filepath.Join(r.output, "source.tar")
	manifest := filepath.Join(r.output, "source-manifest.json")
	captured, err := r.check(ctx, step{name: "snapshot", run: func(ctx context.Context, log io.Writer) error {
		return r.o.Steps.Snapshot(ctx, log, archive, manifest)
	}})
	if err != nil {
		return err
	}
	unit := filepath.Join(r.output, "unit")
	if captured {
		_, err := r.check(ctx, step{name: "offline-unit", run: func(ctx context.Context, log io.Writer) error {
			return r.o.Steps.Unit(ctx, log, offline.UnitOptions{
				Root: r.tools, DockerHost: r.o.DockerHost, SourceArchive: archive, ModuleCache: r.cache, Output: unit,
			})
		}})
		if err != nil {
			return err
		}
	}
	if !captured || !allFiles(unit, unitBinaries) {
		r.add(matrix.Check{Name: "cluster-binaries", ExitCode: 1, Log: "offline-unit.log"})
		return nil
	}
	for _, group := range clusterPlan() {
		anchor := r.anchor()
		for _, c := range group {
			s := r.clusterStep(c, anchor, archive, unit)
			if c.concurrent {
				background.start(func() error {
					_, err := r.check(ctx, s)
					return err
				})
				continue
			}
			if _, err := r.check(ctx, s); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *run) clusterStep(c clusterCheck, anchor, archive, unit string) step {
	optional := func(set bool, name string) string {
		if !set {
			return ""
		}
		return filepath.Join(unit, name)
	}
	o := offline.ClusterOptions{
		Root: r.tools, DockerHost: r.o.DockerHost, DaemonSocket: r.o.DaemonSocket, SourceArchive: archive,
		StageDir: r.stage, Workspace: filepath.Join(r.output, c.name), LinuxArch: r.o.LinuxArch, Anchor: anchor,
		Source: c.source, Scenario: c.scenario,
		AgentBinary: filepath.Join(unit, "opencost"), CollectorFixture: filepath.Join(unit, "collector-fixture"),
		ProbeCluster:  filepath.Join(unit, "probe-cluster"),
		BingenExport:  optional(c.bingenExport, "bingen-export"),
		BingenInspect: optional(c.bingenInspect, "bingen-inspect"),
		NativeReplay:  optional(c.nativeReplay, "opencost-native-replay"),
		OmitCPUUsage:  c.omitCPUUsage, ZeroCollectorCPU: c.zeroCollectorCPU,
	}
	return step{name: c.name, anchor: anchor, nativeHour: c.nativeReplay, expectedError: c.expectedError,
		run: func(ctx context.Context, log io.Writer) error { return r.o.Steps.Cluster(ctx, log, o) }}
}

// gate derives one result per matrix case and source from the checks so far, and runs the
// matrix gate on them as the last check.
func (r *run) gate(ctx context.Context) error {
	report, err := matrix.Derive(r.matrix, r.snapshot())
	if err != nil {
		return fmt.Errorf("matrix result derivation failed: %w", err)
	}
	path := filepath.Join(r.output, "matrix-results.json")
	if err := writeJSON(path, report); err != nil {
		return fmt.Errorf("matrix result derivation failed: %w", err)
	}
	_, err = r.check(ctx, step{name: "required-matrix", run: func(_ context.Context, log io.Writer) error {
		written, err := matrix.ReadReport(path)
		if err != nil {
			return err
		}
		return matrix.Gate(log, r.matrix, written, r.o.ImplementedOnly)
	}})
	return err
}

type step struct {
	name, anchor, expectedError string
	// nativeHour checks wait for a native completed hour, which may close after UTC midnight,
	// so their anchor is not required to still be current when they end.
	nativeHour bool
	run        func(ctx context.Context, log io.Writer) error
}

// check runs one step and records it. A step passes when it returns nil, or, for a negative
// control, when it fails with the expected error while the restored request and cost still
// held. It fails when its anchor is no longer today's, or when the known defects or Bingen
// results it left are malformed. check returns errInterrupted when ctx was cancelled.
func (r *run) check(ctx context.Context, s step) (bool, error) {
	if ctx.Err() != nil {
		return false, errInterrupted
	}
	start := time.Now()
	logPath := filepath.Join(r.output, s.name+".log")
	log, err := os.Create(logPath)
	if err != nil {
		return false, err
	}
	raw := 0
	if err := s.run(ctx, log); err != nil {
		fmt.Fprintf(log, "%s: %v\n", s.name, err)
		raw = 1
	}
	if err := log.Close(); err != nil {
		return false, err
	}
	result := matrix.Check{Name: s.name, RawExitCode: raw, Anchor: s.anchor, Log: filepath.Base(logPath)}
	code := raw
	resultDir := filepath.Join(r.output, s.name, "result")
	if s.expectedError != "" {
		result.ExpectedError = &s.expectedError
		code = 1
		if text, err := os.ReadFile(logPath); err == nil && raw != 0 && strings.Contains(string(text), s.expectedError) &&
			!strings.Contains(string(text), "cleanup failed") && controlHeld(resultDir) {
			code = 0
		}
	}
	if s.anchor != "" && !s.nativeHour && s.anchor != r.anchor() {
		if err := appendText(logPath, crossedMidnight); err != nil {
			return false, err
		}
		code = 1
	}
	if failures, err := readExpectedFailures(filepath.Join(resultDir, "expected-failures.jsonl")); err != nil {
		code = 1
	} else {
		result.ExpectedFailures = failures
	}
	if bingen, err := readBingenResults(filepath.Join(resultDir, "bingen-results.json")); err != nil {
		code = 1
	} else {
		result.BingenResults = bingen
	}
	result.ExitCode = code
	result.ElapsedSeconds = seconds(time.Since(start))
	r.add(result)
	r.mu.Lock()
	fmt.Fprintf(r.o.Stdout, "%s: %s\n", s.name, map[bool]string{true: "passed", false: "failed"}[code == 0])
	r.mu.Unlock()
	if ctx.Err() != nil {
		return code == 0, errInterrupted
	}
	return code == 0, nil
}

// anchor is the current UTC midnight, the day a cluster check replays.
func (r *run) anchor() string {
	now := r.o.Now().UTC()
	return time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC).Format("2006-01-02T15:04:05Z")
}

func (r *run) add(c matrix.Check) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.results = append(r.results, c)
}

func (r *run) snapshot() []matrix.Check {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]matrix.Check(nil), r.results...)
}

// finish writes checks.json and junit.xml, whatever happened before.
func (r *run) finish(ctx context.Context) error {
	checks := r.snapshot()
	var errs []error
	errs = append(errs, writeJSON(filepath.Join(r.output, "checks.json"), matrix.ChecksFile{
		ElapsedSeconds: seconds(time.Since(r.started)), Checks: checks,
	}))
	junit, err := os.Create(filepath.Join(r.output, "junit.xml"))
	if err == nil {
		uncovered, mandatory, unsupported := r.matrix.Gaps()
		err = errors.Join(matrix.WriteJUnit(junit, checks, uncovered, mandatory, unsupported), junit.Close())
	}
	errs = append(errs, err)
	failed := ctx.Err() != nil
	for _, c := range checks {
		failed = failed || c.ExitCode != 0
	}
	if failed {
		errs = append(errs, ErrFailed)
	}
	return errors.Join(errs...)
}

func seconds(d time.Duration) float64 { return math.Round(d.Seconds()*1000) / 1000 }

func writeJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

func appendText(path, text string) error {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	_, err = f.WriteString(text)
	return errors.Join(err, f.Close())
}

func isDir(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

func allFiles(dir string, names []string) bool {
	for _, name := range names {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil || !info.Mode().IsRegular() {
			return false
		}
	}
	return true
}

// within reports whether path is parent or lies below it, comparing names only.
func within(parent, path string) bool {
	rel, err := filepath.Rel(parent, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// resolve follows the symbolic links of the longest part of path that exists, so a directory
// still to be created is placed where it will really be.
func resolve(path string) (string, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	rest := ""
	for {
		real, err := filepath.EvalSymlinks(path)
		if err == nil {
			return filepath.Join(real, rest), nil
		}
		if !errors.Is(err, os.ErrNotExist) || filepath.Dir(path) == path {
			return "", err
		}
		rest = filepath.Join(filepath.Base(path), rest)
		path = filepath.Dir(path)
	}
}
