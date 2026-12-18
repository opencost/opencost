package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/opencost/opencost/core/pkg/model/kubemodel"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

func main() {
	kind := flag.String("type", "", "allocation, asset, network-insight, kubemodel, or collector-wal")
	input := flag.String("input", "", "persisted Bingen file")
	mutation := flag.String("mutate-output", "", "write a deliberately invalid re-encoded copy")
	flag.Parse()
	if err := inspect(*kind, *input, *mutation); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

type rawAllocation opencost.Allocation
type rawNode opencost.Node
type rawDisk opencost.Disk

func inspect(kind, input, mutation string) error {
	info, err := os.Lstat(input)
	if err != nil {
		return fmt.Errorf("inspect input: %w", err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("input must be a regular file: %s", input)
	}
	data, err := os.ReadFile(input)
	if err != nil {
		return fmt.Errorf("read input: %w", err)
	}
	if mutation != "" {
		return writeMutation(kind, data, mutation)
	}
	var value any
	switch kind {
	case "allocation":
		set := new(opencost.AllocationSet)
		if err := set.UnmarshalBinary(data); err != nil {
			return fmt.Errorf("decode allocation: %w", err)
		}
		raw := make(map[string]*rawAllocation, len(set.Allocations))
		for name, allocation := range set.Allocations {
			raw[name] = (*rawAllocation)(allocation)
		}
		value = struct {
			Window      opencost.Window                 `json:"window"`
			Allocations map[string]*opencost.Allocation `json:"allocations"`
			Raw         map[string]*rawAllocation       `json:"raw"`
			Warnings    []string                        `json:"warnings"`
			Errors      []string                        `json:"errors"`
		}{set.Window, set.Allocations, raw, set.Warnings, set.Errors}
	case "asset":
		set := new(opencost.AssetSet)
		if err := set.UnmarshalBinary(data); err != nil {
			return fmt.Errorf("decode asset: %w", err)
		}
		raw := make(map[string]any, len(set.Assets))
		for name, asset := range set.Assets {
			switch typed := asset.(type) {
			case *opencost.Node:
				raw[name] = (*rawNode)(typed)
			case *opencost.Disk:
				raw[name] = (*rawDisk)(typed)
			default:
				return fmt.Errorf("unsupported asset type %T for %q", asset, name)
			}
		}
		value = struct {
			Window   opencost.Window           `json:"window"`
			Assets   map[string]opencost.Asset `json:"assets"`
			Raw      map[string]any            `json:"raw"`
			Warnings []string                  `json:"warnings"`
			Errors   []string                  `json:"errors"`
		}{set.Window, set.Assets, raw, set.Warnings, set.Errors}
	case "network-insight":
		set := new(opencost.NetworkInsightSet)
		if err := set.UnmarshalBinary(data); err != nil {
			return fmt.Errorf("decode network insight: %w", err)
		}
		value = set
	case "kubemodel":
		set := new(kubemodel.KubeModelSet)
		if err := set.UnmarshalBinary(data); err != nil {
			return fmt.Errorf("decode KubeModel: %w", err)
		}
		value = set
	case "collector-wal":
		set := new(metric.UpdateSet)
		if err := set.UnmarshalBinary(data); err != nil {
			return fmt.Errorf("decode Collector WAL: %w", err)
		}
		value = set
	default:
		return fmt.Errorf("unsupported Bingen output type %q", kind)
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(value); err != nil {
		return fmt.Errorf("encode decoded output: %w", err)
	}
	return nil
}

func writeMutation(kind string, data []byte, output string) error {
	var marshaler interface{ MarshalBinary() ([]byte, error) }
	switch kind {
	case "allocation":
		set := new(opencost.AllocationSet)
		if err := set.UnmarshalBinary(data); err != nil {
			return fmt.Errorf("decode allocation: %w", err)
		}
		if len(set.Allocations) != 1 {
			return fmt.Errorf("allocation mutation requires one allocation, got %d", len(set.Allocations))
		}
		for _, allocation := range set.Allocations {
			if allocation == nil {
				return fmt.Errorf("allocation mutation found nil allocation")
			}
			allocation.CPUCost++
		}
		marshaler = set
	case "asset":
		set := new(opencost.AssetSet)
		if err := set.UnmarshalBinary(data); err != nil {
			return fmt.Errorf("decode asset: %w", err)
		}
		if len(set.Assets) != 1 {
			return fmt.Errorf("asset mutation requires one node, got %d assets", len(set.Assets))
		}
		for _, asset := range set.Assets {
			node, ok := asset.(*opencost.Node)
			if !ok || node == nil {
				return fmt.Errorf("asset mutation requires a non-nil node")
			}
			node.CPUCost++
		}
		marshaler = set
	case "network-insight":
		set := new(opencost.NetworkInsightSet)
		if err := set.UnmarshalBinary(data); err != nil {
			return fmt.Errorf("decode network insight: %w", err)
		}
		if len(set.NetworkInsights) != 1 {
			return fmt.Errorf("network mutation requires one workload, got %d", len(set.NetworkInsights))
		}
		for _, insight := range set.NetworkInsights {
			if insight == nil {
				return fmt.Errorf("network mutation found nil workload")
			}
			insight.Namespace += "-incorrect"
		}
		marshaler = set
	case "kubemodel":
		set := new(kubemodel.KubeModelSet)
		if err := set.UnmarshalBinary(data); err != nil {
			return fmt.Errorf("decode KubeModel: %w", err)
		}
		if set.Cluster == nil {
			return fmt.Errorf("KubeModel mutation requires a cluster")
		}
		set.Cluster.UID += "-incorrect"
		marshaler = set
	case "collector-wal":
		set := new(metric.UpdateSet)
		if err := set.UnmarshalBinary(data); err != nil {
			return fmt.Errorf("decode Collector WAL: %w", err)
		}
		if len(set.Updates) == 0 {
			return fmt.Errorf("Collector WAL mutation requires an update")
		}
		set.Updates[0].Value++
		marshaler = set
	default:
		return fmt.Errorf("unsupported Bingen output type %q", kind)
	}
	encoded, err := marshaler.MarshalBinary()
	if err != nil {
		return fmt.Errorf("encode mutated %s: %w", kind, err)
	}
	file, err := os.OpenFile(output, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("create mutation output: %w", err)
	}
	if _, err := file.Write(encoded); err != nil {
		file.Close()
		return fmt.Errorf("write mutation: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close mutation: %w", err)
	}
	return nil
}
