// stage-images downloads checksum-verified kwokctl and kubectl binaries and pulls the pinned
// images, using an empty Docker credential configuration.
//
//	stage-images --docker-host unix:///var/run/docker.sock --output STAGE [--linux-arch amd64]
//
// Use only a dedicated local Docker daemon.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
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
	flags := flag.NewFlagSet("stage-images", flag.ContinueOnError)
	flags.SetOutput(stderr)
	o := stage.ImageOptions{HostOS: runtime.GOOS, HostArch: runtime.GOARCH, Stdout: stdout}
	var repoRoot string
	flags.StringVar(&o.DockerHost, "docker-host", "", "dedicated Docker daemon socket URI (required)")
	flags.StringVar(&o.Output, "output", "", "directory for the verified client binaries (required)")
	flags.StringVar(&o.LinuxArch, "linux-arch", "", "amd64 or arm64; the host architecture when omitted")
	flags.StringVar(&repoRoot, "repo-root", "", "OpenCost checkout; found from the working directory when omitted")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if o.DockerHost == "" || o.Output == "" {
		fmt.Fprintln(stderr, "stage-images: --docker-host and --output are required")
		return 2
	}
	var err error
	if repoRoot, err = repo.Resolve(repoRoot); err != nil {
		fmt.Fprintln(stderr, "stage-images:", err)
		return 2
	}
	o.Root = filepath.Join(repoRoot, "tools", "regression")
	o.NewShell = probe.ShellFor(ctx, stderr)
	if err := stage.StageImages(ctx, o); err != nil {
		fmt.Fprintln(stderr, "stage-images:", err)
		return 1
	}
	return 0
}
