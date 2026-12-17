// snapshot-source captures a reproducible archive of the checked-out source tree and a
// manifest of file hashes. Both outputs must be new files outside the tree.
//
//	snapshot-source --archive source.tar --manifest source.json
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
	"github.com/opencost/opencost/tools/regression/internal/snapshot"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("snapshot-source", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var archive, manifest, root string
	flags.StringVar(&archive, "archive", "", "new tar archive to write (required)")
	flags.StringVar(&manifest, "manifest", "", "new JSON manifest to write (required)")
	flags.StringVar(&root, "repo-root", "", "OpenCost checkout; found from the working directory when omitted")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if archive == "" || manifest == "" {
		fmt.Fprintln(stderr, "snapshot-source: --archive and --manifest are required")
		return 2
	}
	var err error
	if root, err = repo.Resolve(root); err != nil {
		fmt.Fprintln(stderr, "snapshot-source:", err)
		return 2
	}
	git := probe.ShellFor(ctx, stderr)(os.Environ(), root)
	captured, err := snapshot.Capture(root, archive, manifest, git)
	if err != nil {
		fmt.Fprintln(stderr, "snapshot-source:", err)
		return 1
	}
	fmt.Fprintf(stdout, "Captured %d source files at %s\n", len(captured.Files), captured.Head)
	return 0
}
