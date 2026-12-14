package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/julienschmidt/httprouter"
	"github.com/opencost/opencost/core/pkg/kubeconfig"
	"github.com/opencost/opencost/core/pkg/model/kubemodel"
	"github.com/opencost/opencost/core/pkg/opencost"
	ocexporter "github.com/opencost/opencost/core/pkg/opencost/exporter"
	"github.com/opencost/opencost/core/pkg/storage"
	"github.com/opencost/opencost/pkg/costmodel"
)

func main() {
	anchorArg := flag.String("anchor", "", "end of the completed UTC day in RFC3339")
	output := flag.String("output", "", "new isolated export directory")
	clusterName := flag.String("cluster-name", "", "cluster name used by legacy exporter paths")
	flag.Parse()
	if err := exportDay(*anchorArg, *output, *clusterName); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func exportDay(anchorArg, output, clusterName string) error {
	end, err := time.Parse(time.RFC3339, anchorArg)
	if err != nil || end.Location() != time.UTC || !end.Equal(end.Truncate(24*time.Hour)) || end.After(time.Now().UTC()) {
		return fmt.Errorf("anchor must be the end of a completed UTC day")
	}
	if output == "" || clusterName == "" {
		return fmt.Errorf("isolated output directory and cluster name are required")
	}
	if err := os.Mkdir(output, 0o700); err != nil {
		return fmt.Errorf("create isolated output directory: %w", err)
	}
	access := costmodel.Initialize(httprouter.New())
	if access.KubeModelPipeline != nil {
		defer access.KubeModelPipeline.Stop()
	}
	clusterUID, err := kubeconfig.GetClusterUID(access.KubeClientSet)
	if err != nil {
		return fmt.Errorf("get cluster UID: %w", err)
	}
	start := end.Add(-24 * time.Hour)
	window := opencost.NewClosedWindow(start, end)
	store := storage.NewFileStorage(output)
	config := ocexporter.ComputeExporterConfig{AppName: "Opencost", ClusterUID: clusterUID, ClusterName: clusterName, Resolution: 24 * time.Hour}

	allocations, err := access.Model.ComputeAllocation(start, end)
	if err != nil {
		return fmt.Errorf("compute allocations: %w", err)
	}
	allocationWriter, err := ocexporter.NewComputePipelineExporter[opencost.AllocationSet](config, store)
	if err != nil {
		return fmt.Errorf("create allocation exporter: %w", err)
	}
	if err := allocationWriter.Export(window, allocations); err != nil {
		return fmt.Errorf("export allocations: %w", err)
	}

	assets, err := access.Model.ComputeAssets(start, end)
	if err != nil {
		return fmt.Errorf("compute assets: %w", err)
	}
	assetWriter, err := ocexporter.NewComputePipelineExporter[opencost.AssetSet](config, store)
	if err != nil {
		return fmt.Errorf("create asset exporter: %w", err)
	}
	if err := assetWriter.Export(window, assets); err != nil {
		return fmt.Errorf("export assets: %w", err)
	}

	network, err := access.Model.ComputeNetworkInsights(start, end)
	if err != nil {
		return fmt.Errorf("compute network insights: %w", err)
	}
	networkWriter, err := ocexporter.NewComputePipelineExporter[opencost.NetworkInsightSet](config, store)
	if err != nil {
		return fmt.Errorf("create network insight exporter: %w", err)
	}
	if err := networkWriter.Export(window, network); err != nil {
		return fmt.Errorf("export network insights: %w", err)
	}

	model, err := access.Model.ComputeKubeModelSet(start, end)
	if err != nil {
		return fmt.Errorf("compute KubeModel: %w", err)
	}
	modelWriter, err := ocexporter.NewComputePipelineExporter[kubemodel.KubeModelSet](config, store)
	if err != nil {
		return fmt.Errorf("create KubeModel exporter: %w", err)
	}
	if err := modelWriter.Export(window, model); err != nil {
		return fmt.Errorf("export KubeModel: %w", err)
	}
	return nil
}
