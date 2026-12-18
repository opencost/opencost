// stage-go-dependencies populates an isolated Go module cache for the deterministic gates.
//
//	stage-go-dependencies --go GO --module-cache DIR --linux-arch amd64 [--verify-offline]
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/opencost/opencost/tools/regression/internal/probe"
	"github.com/opencost/opencost/tools/regression/internal/repo"
	"github.com/opencost/opencost/tools/regression/internal/stage"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("stage-go-dependencies", flag.ContinueOnError)
	flags.SetOutput(stderr)
	o := stage.GoOptions{Stdout: stdout}
	flags.StringVar(&o.Go, "go", "", "path to the already-staged Go toolchain binary (required)")
	flags.StringVar(&o.ModuleCache, "module-cache", "", "module cache directory (required)")
	flags.StringVar(&o.LinuxArch, "linux-arch", "", "architecture of the Linux agent container, amd64 or arm64 (required)")
	flags.StringVar(&o.RepoRoot, "repo-root", "", "OpenCost checkout; found from the working directory when omitted")
	flags.BoolVar(&o.VerifyOffline, "verify-offline", false, "check an existing cache without network module access")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if o.Go == "" || o.ModuleCache == "" || o.LinuxArch == "" {
		fmt.Fprintln(stderr, "stage-go-dependencies: --go, --module-cache and --linux-arch are required")
		return 2
	}
	var err error
	if o.RepoRoot, err = repo.Resolve(o.RepoRoot); err != nil {
		fmt.Fprintln(stderr, "stage-go-dependencies:", err)
		return 2
	}
	o.NewShell = probe.ShellFor(ctx, stderr)
	if err := stage.StageGoDependencies(o); err != nil {
		fmt.Fprintln(stderr, "stage-go-dependencies:", err)
		return 1
	}
	return 0
}
