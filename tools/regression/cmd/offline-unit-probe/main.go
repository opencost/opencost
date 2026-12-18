// offline-unit-probe runs formatting, unit tests, vet and the tool builds inside a Docker
// container with no network, from a captured source archive and a staged module cache.
//
//	offline-unit-probe --docker-host unix:///var/run/docker.sock --source-archive source.tar \
//	    --module-cache CACHE --output NEWDIR
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/opencost/opencost/tools/regression/internal/offline"
	"github.com/opencost/opencost/tools/regression/internal/probe"
	"github.com/opencost/opencost/tools/regression/internal/repo"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("offline-unit-probe", flag.ContinueOnError)
	flags.SetOutput(stderr)
	o := offline.UnitOptions{Stdout: stdout}
	var repoRoot string
	flags.StringVar(&o.DockerHost, "docker-host", "", "dedicated Docker daemon Unix socket (required)")
	flags.StringVar(&o.SourceArchive, "source-archive", "", "tar archive of the intended source tree (required)")
	flags.StringVar(&o.ModuleCache, "module-cache", "", "staged Go module cache (required)")
	flags.StringVar(&o.Output, "output", "", "new artifact directory (required)")
	flags.StringVar(&repoRoot, "repo-root", "", "OpenCost checkout; found from the working directory when omitted")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if o.DockerHost == "" || o.SourceArchive == "" || o.ModuleCache == "" || o.Output == "" {
		fmt.Fprintln(stderr, "offline-unit-probe: --docker-host, --source-archive, --module-cache and --output are required")
		return 2
	}
	var err error
	if repoRoot, err = repo.Resolve(repoRoot); err != nil {
		fmt.Fprintln(stderr, "offline-unit-probe:", err)
		return 2
	}
	o.Root = filepath.Join(repoRoot, "tools", "regression")
	o.Shells = offline.Shells{Run: probe.ShellFor(ctx, stderr), Cleanup: probe.ShellFor(context.Background(), stderr)}
	if err := offline.UnitProbe(o); err != nil {
		fmt.Fprintln(stderr, "offline-unit-probe:", err)
		return 1
	}
	return 0
}
