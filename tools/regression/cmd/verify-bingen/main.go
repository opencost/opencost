// verify-bingen validates persisted compute exports against independent expectations
// and rejects truncated and wrongly valued copies of each.
//
//	verify-bingen --output DIR --decoder bingen-inspect
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/opencost/opencost/tools/regression/internal/bingen"
)

func main() {
	output := flag.String("output", "", "scenario result directory")
	decoder := flag.String("decoder", "", "bingen-inspect binary")
	flag.Parse()
	if *output == "" || *decoder == "" {
		fmt.Fprintln(os.Stderr, "verify-bingen: --output and --decoder are required")
		os.Exit(2)
	}
	if err := bingen.Verify(*output, *decoder); err != nil {
		fmt.Fprintln(os.Stderr, "verify-bingen:", err)
		os.Exit(1)
	}
}
