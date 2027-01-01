package main

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/opencost/opencost/core/pkg/pricing"
	"github.com/opencost/opencost/modules/pricing/public/cny"
	"github.com/opencost/opencost/modules/pricing/public/eur"
	"github.com/opencost/opencost/modules/pricing/public/gbp"
	"github.com/opencost/opencost/modules/pricing/public/jpy"
	"github.com/opencost/opencost/modules/pricing/public/usd"
)

// TestPricingData checks that each currency directory holds only gzipped JSONL, that the
// generator reads back what it writes, and that the files on disk and the module's embedded
// copy decode to the same pricing.
func TestPricingData(t *testing.T) {
	newModules := map[string]func() (pricing.PricingModule, error){
		"usd": func() (pricing.PricingModule, error) { return usd.NewPricingModule() },
		"eur": func() (pricing.PricingModule, error) { return eur.NewPricingModule() },
		"gbp": func() (pricing.PricingModule, error) { return gbp.NewPricingModule() },
		"jpy": func() (pricing.PricingModule, error) { return jpy.NewPricingModule() },
		"cny": func() (pricing.PricingModule, error) { return cny.NewPricingModule() },
	}
	for dir, newModule := range newModules {
		t.Run(dir, func(t *testing.T) {
			dir := "../" + dir
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range entries {
				// A plain .jsonl would put ~40 MB back into every binary if the embed pattern is widened.
				if e.Name() != "module.go" && !strings.HasSuffix(e.Name(), ".jsonl.gz") {
					t.Errorf("%s/%s: want only module.go and *.jsonl.gz", dir, e.Name())
				}
			}

			onDisk, err := readPricingJSONL(dir)
			if err != nil {
				t.Fatal(err)
			}
			if len(onDisk.NodePricing) == 0 {
				t.Fatalf("%s: no node pricing", dir)
			}
			wantSum, err := onDisk.Checksum()
			if err != nil {
				t.Fatal(err)
			}

			// The generator must read back exactly what it writes.
			tmp := t.TempDir()
			if err := writePricingJSONL(tmp, onDisk); err != nil {
				t.Fatal(err)
			}
			rewritten, err := readPricingJSONL(tmp)
			if err != nil {
				t.Fatal(err)
			}
			if sum, _ := rewritten.Checksum(); sum != wantSum {
				t.Errorf("%s: rewritten checksum %s, on-disk checksum %s", dir, sum, wantSum)
			}

			pm, err := newModule()
			if err != nil {
				t.Fatal(err)
			}
			gotSum, err := pm.Checksum(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if gotSum != wantSum {
				t.Errorf("%s: embedded checksum %s, on-disk checksum %s", dir, gotSum, wantSum)
			}
		})
	}
}
