// offline-cluster-probe runs probe-cluster in a controller container with no network. The
// controller reaches only the dedicated Docker daemon, through its mounted socket.
//
//	offline-cluster-probe --docker-host unix:///var/run/docker.sock --source-archive source.tar \
//	    --agent-binary AGENT --collector-fixture FIXTURE --probe-cluster PROBE --stage-dir STAGE \
//	    --workspace NEWDIR --linux-arch amd64 --anchor 2026-12-16T00:00:00Z --source prometheus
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
	flags := flag.NewFlagSet("offline-cluster-probe", flag.ContinueOnError)
	flags.SetOutput(stderr)
	o := offline.ClusterOptions{Stdout: stdout}
	var repoRoot string
	flags.StringVar(&o.DockerHost, "docker-host", "", "dedicated Docker daemon Unix socket URI (required)")
	flags.StringVar(&o.DaemonSocket, "daemon-socket", "/var/run/docker.sock", "Docker daemon's Unix socket path on its own host")
	flags.StringVar(&o.SourceArchive, "source-archive", "", "tar archive of the intended source tree (required)")
	flags.StringVar(&o.AgentBinary, "agent-binary", "", "Linux agent binary (required)")
	flags.StringVar(&o.CollectorFixture, "collector-fixture", "", "Linux Collector fixture binary (required)")
	flags.StringVar(&o.ProbeCluster, "probe-cluster", "", "Linux probe-cluster binary (required)")
	flags.StringVar(&o.BingenExport, "bingen-export", "", "Linux binary for completed-window production exports")
	flags.StringVar(&o.BingenInspect, "bingen-inspect", "", "Linux typed Bingen decoder")
	flags.StringVar(&o.NativeReplay, "native-replay-agent", "", "Linux agent with live Collector scraping disabled for native replay")
	flags.StringVar(&o.StageDir, "stage-dir", "", "staged binaries directory (required)")
	flags.StringVar(&o.Workspace, "workspace", "", "new, Docker-visible directory (required)")
	flags.StringVar(&o.LinuxArch, "linux-arch", "", "amd64 or arm64 (required)")
	flags.StringVar(&o.Anchor, "anchor", "", "captured UTC midnight for the baseline (required)")
	flags.StringVar(&o.Source, "source", "", "prometheus or collector (required)")
	flags.StringVar(&o.Scenario, "scenario", "baseline", "scenario to run")
	flags.BoolVar(&o.OmitCPUUsage, "omit-cpu-usage", false, "negative control: remove raw CPU usage from replay")
	flags.BoolVar(&o.ZeroCollectorCPU, "zero-collector-cpu", false, "negative control: change the Collector CPU counter")
	flags.StringVar(&repoRoot, "repo-root", "", "OpenCost checkout; found from the working directory when omitted")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	for _, required := range []struct{ name, value string }{
		{"docker-host", o.DockerHost}, {"source-archive", o.SourceArchive}, {"agent-binary", o.AgentBinary},
		{"collector-fixture", o.CollectorFixture}, {"probe-cluster", o.ProbeCluster}, {"stage-dir", o.StageDir},
		{"workspace", o.Workspace}, {"linux-arch", o.LinuxArch}, {"anchor", o.Anchor}, {"source", o.Source},
	} {
		if required.value == "" {
			fmt.Fprintf(stderr, "offline-cluster-probe: --%s is required\n", required.name)
			return 2
		}
	}
	if err := o.Validate(); err != nil {
		fmt.Fprintln(stderr, "offline-cluster-probe:", err)
		return 2
	}
	var err error
	if repoRoot, err = repo.Resolve(repoRoot); err != nil {
		fmt.Fprintln(stderr, "offline-cluster-probe:", err)
		return 2
	}
	o.Root = filepath.Join(repoRoot, "tools", "regression")
	o.Shells = offline.Shells{Run: probe.ShellFor(ctx, stderr), Cleanup: probe.ShellFor(context.Background(), stderr)}
	if err := offline.ClusterProbe(o); err != nil {
		fmt.Fprintln(stderr, "offline-cluster-probe:", err)
		return 1
	}
	return 0
}
