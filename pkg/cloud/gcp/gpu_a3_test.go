package gcp

import (
	"os"
	"strings"
	"testing"

	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The labels are the ones GKE puts on A3 nodes: https://cloud.google.com/kubernetes-engine/docs/how-to/gpus
// The SKU descriptions are the ones on https://cloud.google.com/skus/sku-groups
func TestNormalizeGPULabel_A3(t *testing.T) {
	for desc, want := range map[string]string{
		// A3 High
		"Nvidia H100 80GB GPU running in Americas":                                  "nvidia-h100-80gb",
		"Nvidia H100 80GB GPU attached to Spot Preemptible VMs running in Americas": "nvidia-h100-80gb",
		// A3 Mega
		"Nvidia H100 80GB Plus GPU running in Americas": "nvidia-h100-mega-80gb",
		"Nvidia H100 80GB Mega GPU running in Virginia": "nvidia-h100-mega-80gb",
		// A3 Ultra
		"H200 141GB GPU running in Americas":                                  "nvidia-h200-141gb",
		"H200 141GB GPU attached to Spot Preemptible VMs running in Americas": "nvidia-h200-141gb",
		// Flex-start and calendar mode have prices of their own and must not match an A3 node's label.
		"Nvidia H100 80GB GPU attached to DWS Defined Duration VMs running in Americas": "nvidia-h100",
		"Reserved Nvidia H100 80GB GPU in Americas in Calendar Mode":                    "nvidia-h100",
		"H200 141GB GPU attached to DWS Defined Duration VMs running in Americas":       "",
	} {
		assert.Equal(t, want, NormalizeGPULabel(desc), desc)
	}
}

// The on-demand and spot prices in a3_skus.json are catalog prices for us-central1, the flex-start prices are made up.
func TestParsePage_A3GPUPrices(t *testing.T) {
	key := func(instanceType, gpu string, spot bool) models.Key {
		labels := map[string]string{
			"node.kubernetes.io/instance-type": instanceType,
			"topology.kubernetes.io/region":    "us-central1",
			GKE_GPU_TAG:                        gpu,
		}
		if spot {
			labels[GKESpotLabel] = "true"
		}
		return &gcpKey{Labels: labels}
	}
	want := map[string]struct {
		key     models.Key
		gpuCost string
	}{
		"us-central1,a3highgpu,ondemand,gpu":    {key("a3-highgpu-8g", "nvidia-h100-80gb", false), "9.796550569"},
		"us-central1,a3highgpu,preemptible,gpu": {key("a3-highgpu-8g", "nvidia-h100-80gb", true), "5.8339"},
		"us-central1,a3megagpu,ondemand,gpu":    {key("a3-megagpu-8g", "nvidia-h100-mega-80gb", false), "10.344275712"},
		"us-central1,a3ultragpu,ondemand,gpu":   {key("a3-ultragpu-8g", "nvidia-h200-141gb", false), "9.31174"},
	}
	inputKeys := map[string]models.Key{}
	for features, w := range want {
		require.Equal(t, features, w.key.Features())
		inputKeys[features] = w.key
	}

	f, err := os.Open("./test/a3_skus.json")
	require.NoError(t, err)
	defer f.Close()

	prices, _, err := (&GCP{}).parsePage(f, inputKeys, nil)
	require.NoError(t, err)
	for features, w := range want {
		if assert.Contains(t, prices, features) {
			assert.Equal(t, w.gpuCost, prices[features].Node.GPUCost, features)
			assert.Equal(t, strings.Contains(features, "preemptible"), prices[features].Node.IsSpot(), features)
		}
	}
}
