package runner

import (
	"context"
	"fmt"
	"io"
	"os"

	"github.com/opencost/opencost/tools/regression/internal/offline"
	"github.com/opencost/opencost/tools/regression/internal/probe"
	"github.com/opencost/opencost/tools/regression/internal/snapshot"
)

// DefaultSteps runs the real probes on the checkout at repoRoot. Their commands stop when ctx
// is cancelled; the containers they created are still removed.
func DefaultSteps(repoRoot string) Steps {
	shells := func(ctx context.Context, log io.Writer) offline.Shells {
		return offline.Shells{Run: probe.ShellFor(ctx, log), Cleanup: probe.ShellFor(context.Background(), log)}
	}
	return Steps{
		Snapshot: func(ctx context.Context, log io.Writer, archive, manifest string) error {
			git := probe.ShellFor(ctx, log)(os.Environ(), repoRoot)
			captured, err := snapshot.Capture(repoRoot, archive, manifest, git)
			if err != nil {
				return err
			}
			fmt.Fprintf(log, "Captured %d source files at %s\n", len(captured.Files), captured.Head)
			return nil
		},
		Unit: func(ctx context.Context, log io.Writer, o offline.UnitOptions) error {
			o.Shells, o.Stdout = shells(ctx, log), log
			return offline.UnitProbe(o)
		},
		Cluster: func(ctx context.Context, log io.Writer, o offline.ClusterOptions) error {
			o.Shells, o.Stdout = shells(ctx, log), log
			return offline.ClusterProbe(o)
		},
	}
}
