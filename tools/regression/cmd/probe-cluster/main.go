// probe-cluster runs a regression scenario on a disposable internal-only KWOK cluster.
//
//	probe-cluster --docker-host unix:///var/run/docker.sock --stage-dir STAGE --linux-arch amd64 \
//	    --workspace DIR --output NEWDIR [--agent-binary BIN --anchor 2026-12-16T00:00:00Z --scenario baseline]
//
// It needs a dedicated Docker daemon and a workspace both the client and the daemon can see.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/opencost/opencost/tools/regression/internal/probe"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("probe-cluster", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var cfg probe.Config
	o := &cfg.Scenario
	flags.StringVar(&cfg.DockerHost, "docker-host", "", "dedicated Docker daemon Unix socket URI (required)")
	flags.StringVar(&cfg.StageDir, "stage-dir", "", "directory of staged kwokctl, kubectl and kubectl-linux (required)")
	flags.StringVar(&cfg.LinuxArch, "linux-arch", "", "amd64 or arm64 (required)")
	flags.StringVar(&cfg.Output, "output", "", "new directory for probe results (required)")
	flags.StringVar(&cfg.Workspace, "workspace", "", "dedicated directory visible to both the client and Docker daemon (required)")
	flags.StringVar(&cfg.RunID, "run-id", "", "eight lowercase hexadecimal characters for cleanup ownership")
	flags.StringVar(&cfg.RepoRoot, "repo-root", "", "OpenCost checkout; found from the working directory when omitted")
	flags.StringVar(&o.AgentBinary, "agent-binary", "", "checked-out Linux agent binary for the optional baseline")
	flags.StringVar(&o.Anchor, "anchor", "", "captured UTC midnight for the optional baseline")
	flags.StringVar(&o.Source, "source", "prometheus", "prometheus or collector")
	flags.StringVar(&o.Scenario, "scenario", "baseline", "scenario to run")
	flags.StringVar(&o.CollectorFixture, "collector-fixture", "", "Linux binary that generates the Collector WAL in an isolated container")
	flags.StringVar(&o.BingenExport, "bingen-export", "", "Linux binary for completed-window production exports")
	flags.StringVar(&o.BingenInspect, "bingen-inspect", "", "typed Bingen decoder")
	flags.StringVar(&o.NativeReplayAgent, "native-replay-agent", "", "Linux replay-only agent for native KubeModel validation")
	flags.BoolVar(&o.OmitCPUUsage, "omit-cpu-usage", false, "negative control: remove raw CPU usage from replay")
	flags.BoolVar(&o.ZeroCollectorCPU, "zero-collector-cpu", false, "negative control: change the Collector CPU counter")
	flags.BoolVar(&o.CSVLabels, "csv-labels", false, "check all-label JSON and selected label columns")
	flags.BoolVar(&o.RestartCheck, "restart-check", false, "check native CSV idempotence after agent restart")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	for _, required := range []struct{ name, value string }{
		{"docker-host", cfg.DockerHost}, {"stage-dir", cfg.StageDir}, {"linux-arch", cfg.LinuxArch}, {"output", cfg.Output}, {"workspace", cfg.Workspace},
	} {
		if required.value == "" {
			fmt.Fprintf(stderr, "probe-cluster: --%s is required\n", required.name)
			return 2
		}
	}
	if err := cfg.Validate(); err != nil {
		fmt.Fprintln(stderr, "probe-cluster:", err)
		return 2
	}
	if err := locate(&cfg); err != nil {
		fmt.Fprintln(stderr, "probe-cluster:", err)
		return 2
	}
	for _, path := range []*string{&o.AgentBinary, &o.CollectorFixture, &o.BingenExport, &o.BingenInspect, &o.NativeReplayAgent} {
		if *path == "" {
			continue
		}
		resolved, err := filepath.Abs(*path)
		if err == nil {
			_, err = os.Stat(resolved)
		}
		if err != nil {
			fmt.Fprintln(stderr, "probe-cluster:", err)
			return 2
		}
		*path = resolved
	}
	output, err := filepath.Abs(cfg.Output)
	if err != nil {
		fmt.Fprintln(stderr, "probe-cluster:", err)
		return 2
	}
	cfg.Output = output
	if err := probe.Run(ctx, cfg, stdout); err != nil {
		fmt.Fprintln(stderr, "probe-cluster:", err)
		return 1
	}
	return 0
}

// locate finds the checkout that holds the fixtures, the default pricing and versions.json.
func locate(cfg *probe.Config) error {
	if cfg.RepoRoot == "" {
		dir, err := os.Getwd()
		if err != nil {
			return err
		}
		for ; ; dir = filepath.Dir(dir) {
			if _, err := os.Stat(filepath.Join(dir, "tools", "regression", "versions.json")); err == nil {
				cfg.RepoRoot = dir
				break
			}
			if filepath.Dir(dir) == dir {
				return errors.New("run from the OpenCost checkout or pass --repo-root")
			}
		}
	}
	cfg.Root = filepath.Join(cfg.RepoRoot, "tools", "regression")
	return nil
}
