// regression-local runs the whole local regression suite against a dedicated Docker daemon:
// it captures the source tree, runs the offline unit probe, runs every cluster scenario in a
// network-disabled controller, and gates the run on matrix.json.
//
//	regression-local --docker-host unix:///var/run/docker.sock --stage-dir STAGE \
//	    --module-cache CACHE --workspace WORKSPACE --output WORKSPACE/NEWDIR \
//	    --linux-arch amd64 [--implemented-only]
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/opencost/opencost/tools/regression/internal/repo"
	"github.com/opencost/opencost/tools/regression/internal/runner"
)

func main() {
	ctx, cancel := context.WithCancelCause(context.Background())
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	go func() {
		// Later signals are drained and ignored so the run can still remove its containers
		// and write its reports.
		cancel(fmt.Errorf("received signal %v", <-signals))
		for range signals {
		}
	}()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("regression-local", flag.ContinueOnError)
	flags.SetOutput(stderr)
	o := runner.Options{Stdout: stdout}
	flags.StringVar(&o.DockerHost, "docker-host", "", "dedicated Docker daemon Unix socket URI (required)")
	flags.StringVar(&o.DaemonSocket, "daemon-socket", "/var/run/docker.sock", "daemon-side Docker socket path")
	flags.StringVar(&o.StageDir, "stage-dir", "", "staged images and verified binaries (required)")
	flags.StringVar(&o.ModuleCache, "module-cache", "", "staged Go module cache (required)")
	flags.StringVar(&o.Workspace, "workspace", "", "private directory visible to the Docker daemon (required)")
	flags.StringVar(&o.Output, "output", "", "new directory inside the workspace (required)")
	flags.StringVar(&o.LinuxArch, "linux-arch", "", "amd64 or arm64 (required)")
	flags.BoolVar(&o.ImplementedOnly, "implemented-only", false, "report uncovered cases without treating them as passed")
	flags.StringVar(&o.RepoRoot, "repo-root", "", "OpenCost checkout; found from the working directory when omitted")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	for _, required := range []struct{ name, value string }{
		{"docker-host", o.DockerHost}, {"stage-dir", o.StageDir}, {"module-cache", o.ModuleCache},
		{"workspace", o.Workspace}, {"output", o.Output}, {"linux-arch", o.LinuxArch},
	} {
		if required.value == "" {
			fmt.Fprintf(stderr, "regression-local: --%s is required\n", required.name)
			return 2
		}
	}
	var err error
	if o.RepoRoot, err = repo.Resolve(o.RepoRoot); err != nil {
		fmt.Fprintln(stderr, "regression-local:", err)
		return 2
	}
	o.Steps = runner.DefaultSteps(o.RepoRoot)
	err = runner.Run(ctx, o)
	if err == nil {
		return 0
	}
	fmt.Fprintln(stderr, "regression-local:", err)
	var usage runner.UsageError
	if errors.As(err, &usage) {
		return 2
	}
	return 1
}
