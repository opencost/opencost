package gbp

import (
	"compress/gzip"
	"context"
	"embed"
	"fmt"
	"io"

	"github.com/opencost/opencost/core/pkg/pricing"
	"github.com/opencost/opencost/core/pkg/reader"
	"github.com/opencost/opencost/core/pkg/unit"
)

// PricingModule must satisfy the pricing.PricingModule interface
var _ pricing.PricingModule = (*PricingModule)(nil)

//go:embed *.jsonl.gz
var embeddedFS embed.FS

// openEmbedded opens a gzipped JSONL file from embeddedFS. The files are gzipped
// because raw, the five currency modules added ~165 MB to every binary that imports
// them; gzipped they add ~8 MB.
func openEmbedded(name string) (*gzip.Reader, error) {
	f, err := embeddedFS.Open(name)
	if err != nil {
		return nil, fmt.Errorf("opening embedded %s: %w", name, err)
	}
	gz, err := gzip.NewReader(f)
	if err != nil {
		return nil, fmt.Errorf("decompressing embedded %s: %w", name, err)
	}
	return gz, nil
}

type PricingModule struct{}

// NewPricingModule creates a new GBP pricing module backed by embedded, gzipped JSONL files.
func NewPricingModule() (*PricingModule, error) {
	return &PricingModule{}, nil
}

func (pm *PricingModule) newClusterReader() (reader.Reader[*pricing.ClusterPricing], error) {
	f, err := openEmbedded("clusters.jsonl.gz")
	if err != nil {
		return nil, err
	}
	return reader.NewJSONLinesReader[*pricing.ClusterPricing](f), nil
}

func (pm *PricingModule) newNodeReader() (reader.Reader[*pricing.NodePricing], error) {
	f, err := openEmbedded("nodes.jsonl.gz")
	if err != nil {
		return nil, err
	}
	return reader.NewJSONLinesReader[*pricing.NodePricing](f), nil
}

func (pm *PricingModule) newPVReader() (reader.Reader[*pricing.PersistentVolumePricing], error) {
	f, err := openEmbedded("persistentvolumes.jsonl.gz")
	if err != nil {
		return nil, err
	}
	return reader.NewJSONLinesReader[*pricing.PersistentVolumePricing](f), nil
}

func (pm *PricingModule) newServiceReader() (reader.Reader[*pricing.ServicePricing], error) {
	f, err := openEmbedded("services.jsonl.gz")
	if err != nil {
		return nil, err
	}
	return reader.NewJSONLinesReader[*pricing.ServicePricing](f), nil
}

func (pm *PricingModule) NewNodePricingReader(ctx context.Context) (reader.Reader[*pricing.NodePricing], error) {
	return pm.newNodeReader()
}

func (pm *PricingModule) NewPersistentVolumePricingReader(ctx context.Context) (reader.Reader[*pricing.PersistentVolumePricing], error) {
	return pm.newPVReader()
}

func (pm *PricingModule) NewClusterPricingReader(ctx context.Context) (reader.Reader[*pricing.ClusterPricing], error) {
	return pm.newClusterReader()
}

func (pm *PricingModule) NewNetworkPricingReader(ctx context.Context) (reader.Reader[*pricing.NetworkPricing], error) {
	return nil, fmt.Errorf("network pricing not provided by public pricing module")
}

func (pm *PricingModule) NewServicePricingReader(ctx context.Context) (reader.Reader[*pricing.ServicePricing], error) {
	return pm.newServiceReader()
}

func (pm *PricingModule) GetPricingSet(ctx context.Context) (*pricing.PricingSet, error) {
	ps := &pricing.PricingSet{}

	clusterReader, err := pm.newClusterReader()
	if err != nil {
		return nil, err
	}
	defer clusterReader.Close()
	clusterDst := make([]*pricing.ClusterPricing, 64)
	for {
		n, err := clusterReader.Read(ctx, clusterDst)
		ps.ClusterPricing = append(ps.ClusterPricing, clusterDst[:n]...)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
	}

	nodeReader, err := pm.newNodeReader()
	if err != nil {
		return nil, err
	}
	defer nodeReader.Close()
	dst := make([]*pricing.NodePricing, 64)
	for {
		n, err := nodeReader.Read(ctx, dst)
		ps.NodePricing = append(ps.NodePricing, dst[:n]...)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
	}

	pvReader, err := pm.newPVReader()
	if err != nil {
		return nil, err
	}
	defer pvReader.Close()
	pvDst := make([]*pricing.PersistentVolumePricing, 64)
	for {
		n, err := pvReader.Read(ctx, pvDst)
		ps.PersistentVolumePricing = append(ps.PersistentVolumePricing, pvDst[:n]...)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
	}

	svcReader, err := pm.newServiceReader()
	if err != nil {
		return nil, err
	}
	defer svcReader.Close()
	svcDst := make([]*pricing.ServicePricing, 64)
	for {
		n, err := svcReader.Read(ctx, svcDst)
		ps.ServicePricing = append(ps.ServicePricing, svcDst[:n]...)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
	}

	return ps, nil
}

func (pm *PricingModule) SourceKind() string {
	return "public"
}

func (pm *PricingModule) SourceName() string {
	return "public-gbp"
}

func (pm *PricingModule) Checksum(ctx context.Context) (string, error) {
	ps, err := pm.GetPricingSet(ctx)
	if err != nil {
		return "", err
	}
	return ps.Checksum()
}

// Currency returns GBP
func Currency() unit.Currency {
	return unit.GBP
}
