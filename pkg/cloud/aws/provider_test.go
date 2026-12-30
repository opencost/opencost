package aws

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	ec2Types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/opencost/opencost/pkg/config"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
)

func Test_awsKey_getUsageType(t *testing.T) {
	type fields struct {
		Labels     map[string]string
		ProviderID string
	}
	type args struct {
		labels map[string]string
	}
	tests := []struct {
		name   string
		fields fields
		args   args
		want   string
	}{
		{
			// test with no labels should return false
			name: "Label does not have the capacityType label associated with it",
			args: args{
				labels: map[string]string{},
			},
			want: "",
		},
		{
			name: "EKS label with a capacityType set to empty string should return empty string",
			args: args{
				labels: map[string]string{
					EKSCapacityTypeLabel: "",
				},
			},
			want: "",
		},
		{
			name: "EKS label with capacityType set to a random value should return empty string",
			args: args{
				labels: map[string]string{
					EKSCapacityTypeLabel: "TEST_ME",
				},
			},
			want: "",
		},
		{
			name: "EKS label with capacityType set to spot should return spot",
			args: args{
				labels: map[string]string{
					EKSCapacityTypeLabel: EKSCapacitySpotTypeValue,
				},
			},
			want: PreemptibleType,
		},
		{
			name: "Karpenter label with a capacityType set to empty string should return empty string",
			args: args{
				labels: map[string]string{
					models.KarpenterCapacityTypeLabel: "",
				},
			},
			want: "",
		},
		{
			name: "Karpenter label with capacityType set to a random value should return empty string",
			args: args{
				labels: map[string]string{
					models.KarpenterCapacityTypeLabel: "TEST_ME",
				},
			},
			want: "",
		},
		{
			name: "Karpenter label with capacityType set to spot should return spot",
			args: args{
				labels: map[string]string{
					models.KarpenterCapacityTypeLabel: models.KarpenterCapacitySpotTypeValue,
				},
			},
			want: PreemptibleType,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			k := &awsKey{
				Labels:     tt.fields.Labels,
				ProviderID: tt.fields.ProviderID,
			}
			if got := k.getUsageType(tt.args.labels); got != tt.want {
				t.Errorf("getUsageType() = %v, want %v", got, tt.want)
			}
		})
	}
}

// Test_PricingData_Regression
//
// Objective: To test the pricing data download and validate the schema is still
// as expected
//
// These tests may take a long time to complete. It is downloading AWS Pricing
// data files (~500MB) for each region.
func Test_PricingData_Regression(t *testing.T) {
	if os.Getenv("INTEGRATION") == "" {
		t.Skip("skipping integration tests, set environment variable INTEGRATION")
	}

	awsRegions := []string{"us-east-1", "eu-west-1"}

	// Check pricing data produced for each region
	for _, region := range awsRegions {

		awsTest := AWS{}
		res, _, err := awsTest.getRegionPricing([]*clustercache.Node{
			{
				Labels: map[string]string{"topology.kubernetes.io/region": region},
			}})
		if err != nil {
			t.Errorf("Failed to download pricing data for region %s: %v", region, err)
		}

		// Unmarshal pricing data into AWSPricing
		var pricingData AWSPricing
		body, err := io.ReadAll(res.Body)
		if err != nil {
			t.Errorf("Failed to read pricing data for region %s: %v", region, err)
		}
		err = json.Unmarshal(body, &pricingData)
		if err != nil {
			t.Errorf("Failed to unmarshal pricing data for region %s: %v", region, err)
		}

		// ASSERTION. We only anticipate "OnDemand" or "CapacityBlock" in the
		// pricing data.
		//
		// Failing this test does not necessarily mean we have regressed. Just
		// that we need to revisit this code to ensure OnDemand pricing is still
		// functioning as expected.
		for _, product := range pricingData.Products {
			if product.Attributes.MarketOption != "OnDemand" && product.Attributes.MarketOption != "CapacityBlock" && product.Attributes.MarketOption != "" {
				t.Errorf("Invalid marketOption for product %s: %s", product.Sku, product.Attributes.MarketOption)
			}
		}
	}
}

// Test_populate_pricing
//
// Objective: To test core pricing population logic for AWS
//
// Case 0: US endpoints
// Take a portion of json returned from ondemand terms in us endpoints load the
// request into the http response and give it to the function inspect the
// resulting aws object after the function returns and validate fields
//
// Case 1: Ensure marketOption=OnDemand
// AWS introduced the field marketOption. We need to further filter for
// marketOption=OnDemand to ensure we are not getting pricing from a line item
// such as marketOption=CapacityBlock
//
// Case 2: Chinese endpoints
// Same as above US test case, except using CN PV offer codes. Validate
// populated fields in AWS object
func Test_populate_pricing(t *testing.T) {
	awsTest := AWS{
		ValidPricingKeys: map[string]bool{},
		ClusterRegion:    "us-east-2",
	}
	inputkeys := map[string]bool{
		"us-east-2,m5.large,linux": true,
	}

	fixture, err := os.Open("testdata/pricing-us-east-2.json")
	if err != nil {
		t.Fatalf("failed to load pricing fixture: %s", err)
	}

	testResponse := http.Response{
		Body: io.NopCloser(fixture),
		Request: &http.Request{
			URL: &url.URL{
				Scheme: "https",
				Host:   "test-aws-http-endpoint:443",
			},
		},
	}

	awsTest.populatePricing(&testResponse, inputkeys)

	expectedProdTermsDisk := &AWSProductTerms{
		Sku:     "M6UGCCQ3CDJQAA37",
		Memory:  "",
		Storage: "",
		VCpu:    "",
		GPU:     "",
		OnDemand: &AWSOfferTerm{
			Sku:           "M6UGCCQ3CDJQAA37",
			OfferTermCode: "JRTCKXETXF",
			PriceDimensions: map[string]*AWSRateCode{
				"M6UGCCQ3CDJQAA37.JRTCKXETXF.6YS6EN2CT7": {
					Unit: "GB-Mo",
					PricePerUnit: AWSCurrencyCode{
						USD: "0.0800000000",
						CNY: "",
					},
				},
			},
		},
		PV: &models.PV{
			Cost:       "0.00010958904109589041",
			CostPerIO:  "",
			Class:      "gp3",
			Size:       "",
			Region:     "us-east-2",
			ProviderID: "",
		},
	}

	expectedProdTermsInstanceOndemand := &AWSProductTerms{
		Sku:     "8D49XP354UEYTHGM",
		Memory:  "8 GiB",
		Storage: "EBS only",
		VCpu:    "2",
		GPU:     "",
		OnDemand: &AWSOfferTerm{
			Sku:           "8D49XP354UEYTHGM",
			OfferTermCode: "MZU6U2429S",
			PriceDimensions: map[string]*AWSRateCode{
				"8D49XP354UEYTHGM.MZU6U2429S.2TG2D8R56U": {
					Unit: "Quantity",
					PricePerUnit: AWSCurrencyCode{
						USD: "1161",
						CNY: "",
					},
				},
			},
		},
	}

	expectedProdTermsInstanceSpot := &AWSProductTerms{
		Sku:     "8D49XP354UEYTHGM",
		Memory:  "8 GiB",
		Storage: "EBS only",
		VCpu:    "2",
		GPU:     "",
		OnDemand: &AWSOfferTerm{
			Sku:           "8D49XP354UEYTHGM",
			OfferTermCode: "MZU6U2429S",
			PriceDimensions: map[string]*AWSRateCode{
				"8D49XP354UEYTHGM.MZU6U2429S.2TG2D8R56U": {
					Unit: "Quantity",
					PricePerUnit: AWSCurrencyCode{
						USD: "1161",
						CNY: "",
					},
				},
			},
		},
	}

	expectedProdTermsLoadbalancer := &AWSProductTerms{
		Sku: "Y9RYMSE644KDSV4S",
		OnDemand: &AWSOfferTerm{
			Sku:           "Y9RYMSE644KDSV4S",
			OfferTermCode: "JRTCKXETXF",
			PriceDimensions: map[string]*AWSRateCode{
				"Y9RYMSE644KDSV4S.JRTCKXETXF.6YS6EN2CT7": {
					Unit: "Hrs",
					PricePerUnit: AWSCurrencyCode{
						USD: "0.0225000000",
						CNY: "",
					},
				},
			},
		},
		LoadBalancer: &models.LoadBalancer{
			Cost: 0.0225,
		},
	}

	expectedPricing := map[string]*AWSProductTerms{
		"us-east-2,EBS:VolumeUsage.gp3":             expectedProdTermsDisk,
		"us-east-2,EBS:VolumeUsage.gp3,preemptible": expectedProdTermsDisk,
		"us-east-2,m5.large,linux":                  expectedProdTermsInstanceOndemand,
		"us-east-2,m5.large,linux,preemptible":      expectedProdTermsInstanceSpot,
		"us-east-2,LoadBalancerUsage":               expectedProdTermsLoadbalancer,
	}

	if !reflect.DeepEqual(expectedPricing, awsTest.Pricing) {
		t.Fatalf("expected parsed pricing did not match actual parsed result (us-east-2)")
	}

	lbPricing, _ := awsTest.LoadBalancerPricing()
	if lbPricing.Cost != 0.0225 {
		t.Fatalf("expected loadbalancer pricing of 0.0225 but got %f (us-east-2)", lbPricing.Cost)
	}

	// Case 1 - Only accept `"marketoption":"OnDemand"`
	inputkeysCase1 := map[string]bool{
		"us-east-1,p4d.24xlarge,linux": true,
	}

	fixture, err = os.Open("testdata/pricing-us-east-1.json")
	if err != nil {
		t.Fatalf("failed to load pricing fixture: %s", err)
	}

	testResponseCase1 := http.Response{
		Body: io.NopCloser(fixture),
		Request: &http.Request{
			URL: &url.URL{
				Scheme: "https",
				Host:   "test-aws-http-endpoint:443",
			},
		},
	}

	awsTest.populatePricing(&testResponseCase1, inputkeysCase1)

	expectedProdTermsInstanceOndemandCase1 := &AWSProductTerms{
		Sku:     "H7NGEAC6UEHNTKSJ",
		Memory:  "1152 GiB",
		Storage: "8 x 1000 SSD",
		VCpu:    "96",
		GPU:     "8",
		OnDemand: &AWSOfferTerm{
			Sku:           "H7NGEAC6UEHNTKSJ",
			OfferTermCode: "JRTCKXETXF",
			PriceDimensions: map[string]*AWSRateCode{
				"H7NGEAC6UEHNTKSJ.JRTCKXETXF.6YS6EN2CT7": {
					Unit: "Hrs",
					PricePerUnit: AWSCurrencyCode{
						USD: "32.7726000000",
					},
				},
			},
		},
	}

	expectedPricingCase1 := map[string]*AWSProductTerms{
		"us-east-1,p4d.24xlarge,linux":             expectedProdTermsInstanceOndemandCase1,
		"us-east-1,p4d.24xlarge,linux,preemptible": expectedProdTermsInstanceOndemandCase1,
	}

	if !reflect.DeepEqual(expectedPricingCase1, awsTest.Pricing) {
		expectedJsonString, _ := json.MarshalIndent(expectedPricingCase1, "", "  ")
		resultJsonString, _ := json.MarshalIndent(awsTest.Pricing, "", "  ")
		t.Logf("Expected: %s", string(expectedJsonString))
		t.Logf("Result: %s", string(resultJsonString))
		t.Fatalf("expected parsed pricing did not match actual parsed result (us-east-1)")
	}

	// Case 2
	awsTest = AWS{
		ValidPricingKeys: map[string]bool{},
	}

	fixture, err = os.Open("testdata/pricing-cn-northwest-1.json")
	if err != nil {
		t.Fatalf("failed to load pricing fixture: %s", err)
	}

	testResponse = http.Response{
		Body: io.NopCloser(fixture),
		Request: &http.Request{
			URL: &url.URL{
				Scheme: "https",
				Host:   "test-aws-http-endpoint:443",
			},
		},
	}

	awsTest.populatePricing(&testResponse, inputkeys)

	expectedProdTermsDisk = &AWSProductTerms{
		Sku:     "R83VXG9NAPDASEGN",
		Memory:  "",
		Storage: "",
		VCpu:    "",
		GPU:     "",
		OnDemand: &AWSOfferTerm{
			Sku:           "R83VXG9NAPDASEGN",
			OfferTermCode: "5Y9WH78GDR",
			PriceDimensions: map[string]*AWSRateCode{
				"R83VXG9NAPDASEGN.5Y9WH78GDR.Q7UJUT2CE6": {
					Unit: "GB-Mo",
					PricePerUnit: AWSCurrencyCode{
						USD: "",
						CNY: "0.5312000000",
					},
				},
			},
		},
		PV: &models.PV{
			Cost:       "0.0007276712328767123",
			CostPerIO:  "",
			Class:      "gp3",
			Size:       "",
			Region:     "cn-northwest-1",
			ProviderID: "",
		},
	}

	expectedPricing = map[string]*AWSProductTerms{
		"cn-northwest-1,EBS:VolumeUsage.gp3":             expectedProdTermsDisk,
		"cn-northwest-1,EBS:VolumeUsage.gp3,preemptible": expectedProdTermsDisk,
	}

	if !reflect.DeepEqual(expectedPricing, awsTest.Pricing) {
		t.Fatalf("expected parsed pricing did not match actual parsed result (cn)")
	}
}

func TestFeatures(t *testing.T) {
	testCases := map[string]struct {
		aws      awsKey
		expected string
	}{
		"Spot from custom labels": {
			aws: awsKey{
				SpotLabelName:  "node-type",
				SpotLabelValue: "node-spot",
				Labels: map[string]string{
					"node-type":                "node-spot",
					v1.LabelOSStable:           "linux",
					v1.LabelHostname:           "my-hostname",
					v1.LabelTopologyRegion:     "us-west-2",
					v1.LabelTopologyZone:       "us-west-2b",
					v1.LabelInstanceTypeStable: "m5.large",
				},
			},
			expected: "us-west-2,m5.large,linux,preemptible",
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			features := tc.aws.Features()
			if features != tc.expected {
				t.Errorf("expected %s, got %s", tc.expected, features)
			}
		})
	}
}

func Test_getStorageClassTypeFrom(t *testing.T) {
	tests := []struct {
		name        string
		provisioner string
		want        string
	}{
		{
			name:        "empty-provisioner",
			provisioner: "",
			want:        "",
		},
		{
			name:        "ebs-default-provisioner",
			provisioner: "kubernetes.io/aws-ebs",
			want:        "gp2",
		},
		{
			name:        "ebs-csi-provisioner",
			provisioner: "ebs.csi.aws.com",
			want:        "gp3",
		},
		{
			name:        "unknown-provisioner",
			provisioner: "unknown",
			want:        "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := getStorageClassTypeFrom(tt.provisioner); got != tt.want {
				t.Errorf("getStorageClassTypeFrom() = %v, want %v", got, tt.want)
			}
		})
	}
}

func Test_awsKey_isFargateNode(t *testing.T) {
	tests := []struct {
		name   string
		labels map[string]string
		want   bool
	}{
		{
			name: "fargate node with correct label",
			labels: map[string]string{
				eksComputeTypeLabel: "fargate",
			},
			want: true,
		},
		{
			name: "ec2 node with different compute type",
			labels: map[string]string{
				eksComputeTypeLabel: "ec2",
			},
			want: false,
		},
		{
			name: "node without compute type label",
			labels: map[string]string{
				"some.other.label": "value",
			},
			want: false,
		},
		{
			name:   "node with empty labels",
			labels: map[string]string{},
			want:   false,
		},
		{
			name:   "node with nil labels",
			labels: nil,
			want:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			k := &awsKey{
				Labels: tt.labels,
			}
			if got := k.isFargateNode(); got != tt.want {
				t.Errorf("awsKey.isFargateNode() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestGetPricingListURL(t *testing.T) {
	tests := []struct {
		name        string
		serviceCode string
		nodeList    []*clustercache.Node
		expected    string
	}{
		{
			name:        "AmazonEC2 service with us-east-1 region",
			serviceCode: "AmazonEC2",
			nodeList: []*clustercache.Node{
				{
					Name: "test-node",
					Labels: map[string]string{
						"topology.kubernetes.io/region": "us-east-1",
					},
				},
			},
			expected: "https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonEC2/current/us-east-1/index.json",
		},
		{
			name:        "AmazonECS service with us-west-2 region",
			serviceCode: "AmazonECS",
			nodeList: []*clustercache.Node{
				{
					Name: "test-node",
					Labels: map[string]string{
						"topology.kubernetes.io/region": "us-west-2",
					},
				},
			},
			expected: "https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonECS/current/us-west-2/index.json",
		},
		{
			name:        "Chinese region cn-north-1",
			serviceCode: "AmazonEC2",
			nodeList: []*clustercache.Node{
				{
					Name: "test-node",
					Labels: map[string]string{
						"topology.kubernetes.io/region": "cn-north-1",
					},
				},
			},
			expected: "https://pricing.cn-north-1.amazonaws.com.cn/offers/v1.0/cn/AmazonEC2/current/cn-north-1/index.json",
		},
		{
			name:        "Chinese region cn-northwest-1",
			serviceCode: "AmazonECS",
			nodeList: []*clustercache.Node{
				{
					Name: "test-node",
					Labels: map[string]string{
						"topology.kubernetes.io/region": "cn-northwest-1",
					},
				},
			},
			expected: "https://pricing.cn-north-1.amazonaws.com.cn/offers/v1.0/cn/AmazonECS/current/cn-northwest-1/index.json",
		},
		{
			name:        "empty node list - multiregion",
			serviceCode: "AmazonEC2",
			nodeList:    []*clustercache.Node{},
			expected:    "https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonEC2/current/index.json",
		},
		{
			name:        "multiple regions - multiregion",
			serviceCode: "AmazonECS",
			nodeList: []*clustercache.Node{
				{
					Name: "test-node-1",
					Labels: map[string]string{
						"topology.kubernetes.io/region": "us-east-1",
					},
				},
				{
					Name: "test-node-2",
					Labels: map[string]string{
						"topology.kubernetes.io/region": "us-west-2",
					},
				},
			},
			expected: "https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonECS/current/index.json",
		},
		{
			name:        "node without region label",
			serviceCode: "AmazonEC2",
			nodeList: []*clustercache.Node{
				{
					Name: "test-node",
					Labels: map[string]string{
						"some.other.label": "value",
					},
				},
			},
			expected: "https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonEC2/current/index.json",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := getPricingListURL(tt.serviceCode, tt.nodeList)
			if result != tt.expected {
				t.Errorf("getPricingListURL() = %v, expected %v", result, tt.expected)
			}
		})
	}
}

func Test_configUpdaterWithReaderAndType_forSpotValues(t *testing.T) {
	fixture, err := os.Open("testdata/aws-config.json")
	if err != nil {
		t.Fatalf("failed to load aws config fixture: %s", err)
	}
	defer fixture.Close()
	c := &models.CustomPricing{}
	callback := configUpdaterWithReaderAndType(fixture, "otherupdatetype")
	err = callback(c)
	if err != nil {
		t.Fatalf("failed to load aws config: %s", err)
	}
	if c.AwsSpotDataBucket != "mybucket" {
		t.Fatalf("Expected %s but got %s", "mybucket", c.AwsSpotDataBucket)
	}
	if c.AwsSpotDataPrefix != "myprefix" {
		t.Fatalf("Expected %s but got %s", "myprefix", c.AwsSpotDataPrefix)
	}
	if c.AwsSpotDataRegion != "us-east-1" {
		t.Fatalf("Expected %s but got %s", "us-east-1", c.AwsSpotDataRegion)
	}

	fixture2, err := os.Open("testdata/aws-config-empty.json")
	if err != nil {
		t.Fatalf("failed to load aws config fixture: %s", err)
	}
	defer fixture2.Close()
	c = &models.CustomPricing{}
	callback = configUpdaterWithReaderAndType(fixture2, "otherupdatetype")
	err = callback(c)
	if err != nil {
		t.Fatalf("failed to load aws config: %s", err)
	}
	if c.AwsSpotDataBucket != "" {
		t.Fatalf("Expected empty string but got %s", c.AwsSpotDataBucket)
	}
	if c.AwsSpotDataPrefix != "" {
		t.Fatalf("Expected empty string but got %s", c.AwsSpotDataPrefix)
	}
	if c.AwsSpotDataRegion != "" {
		t.Fatalf("Expected empty string but got %s", c.AwsSpotDataRegion)
	}
}

func TestAWS_getFargatePod(t *testing.T) {
	tests := []struct {
		name     string
		pods     []*clustercache.Pod
		awsKey   *awsKey
		wantPod  *clustercache.Pod
		wantBool bool
	}{
		{
			name: "pod found for node",
			pods: []*clustercache.Pod{
				{
					Name: "test-pod",
					Spec: clustercache.PodSpec{
						NodeName: "fargate-node-1",
					},
				},
			},
			awsKey: &awsKey{
				Name: "fargate-node-1",
			},
			wantPod: &clustercache.Pod{
				Name: "test-pod",
				Spec: clustercache.PodSpec{
					NodeName: "fargate-node-1",
				},
			},
			wantBool: true,
		},
		{
			name: "pod not found for node",
			pods: []*clustercache.Pod{
				{
					Name: "test-pod",
					Spec: clustercache.PodSpec{
						NodeName: "different-node",
					},
				},
			},
			awsKey: &awsKey{
				Name: "fargate-node-1",
			},
			wantPod:  nil,
			wantBool: false,
		},
		{
			name: "no pods in cluster",
			pods: []*clustercache.Pod{},
			awsKey: &awsKey{
				Name: "fargate-node-1",
			},
			wantPod:  nil,
			wantBool: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			aws := &AWS{
				Clientset: &clustercache.MockClusterCache{Pods: tt.pods},
			}

			gotPod, gotBool := aws.getFargatePod(tt.awsKey)

			if gotBool != tt.wantBool {
				t.Errorf("AWS.getFargatePod() gotBool = %v, want %v", gotBool, tt.wantBool)
			}

			if tt.wantPod == nil && gotPod != nil {
				t.Errorf("AWS.getFargatePod() gotPod = %v, want nil", gotPod)
			} else if tt.wantPod != nil && gotPod == nil {
				t.Errorf("AWS.getFargatePod() gotPod = nil, want %v", tt.wantPod)
			} else if tt.wantPod != nil && gotPod != nil {
				if gotPod.Name != tt.wantPod.Name || gotPod.Spec.NodeName != tt.wantPod.Spec.NodeName {
					t.Errorf("AWS.getFargatePod() gotPod = %v, want %v", gotPod, tt.wantPod)
				}
			}
		})
	}
}

// awsMockConfig implements models.ProviderConfig for testing RefreshCustomPricing.
type awsMockConfig struct {
	customPricing *models.CustomPricing
}

func (m *awsMockConfig) GetCustomPricingData() (*models.CustomPricing, error) {
	return m.customPricing, nil
}

func (m *awsMockConfig) Update(_ func(*models.CustomPricing) error) (*models.CustomPricing, error) {
	return nil, nil
}

func (m *awsMockConfig) UpdateFromMap(_ map[string]string) (*models.CustomPricing, error) {
	return nil, nil
}

func (m *awsMockConfig) ConfigFileManager() *config.ConfigFileManager {
	return nil
}

func TestValidateAthenaQueryNames(t *testing.T) {
	for _, tc := range []struct {
		name            string
		database, table string
		wantErr         string
	}{
		{"valid", "athenacurcfn_my-report", "my_table", ""},
		{"empty values are left to the completeness checks", "", "", ""},
		{"table breakout", "db", `t" UNION SELECT 1 --`, "invalid Athena table"},
		{"table with a semicolon", "db", "t; DROP TABLE x", "invalid Athena table"},
		{"database literal breakout", "x' OR '1'='1", "t", "invalid Athena database"},
		{"database with a space", "my db", "t", "invalid Athena database"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateAthenaQueryNames(tc.database, tc.table)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
			require.NotContains(t, err.Error(), "DROP", "the error must not echo the untrusted value")
		})
	}
}

func TestAWSRefreshCustomPricing(t *testing.T) {
	cp := &models.CustomPricing{
		CPU:            "0.02",
		RAM:            "0.003",
		GPU:            "0.5",
		SpotCPU:        "0.01",
		SpotRAM:        "0.002",
		SpotGPU:        "0.25",
		SpotLabel:      "eks.amazonaws.com/capacityType",
		SpotLabelValue: "SPOT",
	}
	a := &AWS{Config: &awsMockConfig{customPricing: cp}}
	if err := a.RefreshCustomPricing(); err != nil {
		t.Fatalf("RefreshCustomPricing() unexpected error: %v", err)
	}
	if a.BaseCPUPrice != cp.CPU {
		t.Errorf("BaseCPUPrice = %q, want %q", a.BaseCPUPrice, cp.CPU)
	}
	if a.BaseRAMPrice != cp.RAM {
		t.Errorf("BaseRAMPrice = %q, want %q", a.BaseRAMPrice, cp.RAM)
	}
	if a.BaseGPUPrice != cp.GPU {
		t.Errorf("BaseGPUPrice = %q, want %q", a.BaseGPUPrice, cp.GPU)
	}
	if a.BaseSpotCPUPrice != cp.SpotCPU {
		t.Errorf("BaseSpotCPUPrice = %q, want %q", a.BaseSpotCPUPrice, cp.SpotCPU)
	}
	if a.BaseSpotRAMPrice != cp.SpotRAM {
		t.Errorf("BaseSpotRAMPrice = %q, want %q", a.BaseSpotRAMPrice, cp.SpotRAM)
	}
	if a.BaseSpotGPUPrice != cp.SpotGPU {
		t.Errorf("BaseSpotGPUPrice = %q, want %q", a.BaseSpotGPUPrice, cp.SpotGPU)
	}
	if a.SpotLabelName != cp.SpotLabel {
		t.Errorf("SpotLabelName = %q, want %q", a.SpotLabelName, cp.SpotLabel)
	}
	if a.SpotLabelValue != cp.SpotLabelValue {
		t.Errorf("SpotLabelValue = %q, want %q", a.SpotLabelValue, cp.SpotLabelValue)
	}
}

// fakeProviderConfig implements models.ProviderConfig for testing
type fakeProviderConfig struct {
	customPricing *models.CustomPricing
}

func (f *fakeProviderConfig) GetCustomPricingData() (*models.CustomPricing, error) {
	if f.customPricing != nil {
		return f.customPricing, nil
	}
	return &models.CustomPricing{}, nil
}

func (f *fakeProviderConfig) Update(func(*models.CustomPricing) error) (*models.CustomPricing, error) {
	return f.customPricing, nil
}

func (f *fakeProviderConfig) UpdateFromMap(map[string]string) (*models.CustomPricing, error) {
	return f.customPricing, nil
}

func (f *fakeProviderConfig) ConfigFileManager() *config.ConfigFileManager {
	return nil
}

func TestAWS_SpotFeedRefreshEnabled(t *testing.T) {
	tests := []struct {
		name                string
		spotDataBucket      string
		spotDataRegion      string
		projectID           string
		spotDataFeedEnabled string
		want                bool
	}{
		{
			name:                "disabled via config - with bucket",
			spotDataBucket:      "my-bucket",
			spotDataRegion:      "us-east-1",
			projectID:           "123456789",
			spotDataFeedEnabled: "false",
			want:                false,
		},
		{
			name:                "disabled via config - with projectID only",
			projectID:           "123456789",
			spotDataFeedEnabled: "false",
			want:                false,
		},
		{
			name:                "enabled by default - with bucket",
			spotDataBucket:      "my-bucket",
			spotDataRegion:      "us-east-1",
			projectID:           "123456789",
			spotDataFeedEnabled: "",
			want:                true,
		},
		{
			name:                "enabled explicitly - with bucket",
			spotDataBucket:      "my-bucket",
			spotDataRegion:      "us-east-1",
			projectID:           "123456789",
			spotDataFeedEnabled: "true",
			want:                true,
		},
		{
			name:                "no spot config - disabled",
			spotDataBucket:      "",
			spotDataRegion:      "",
			projectID:           "",
			spotDataFeedEnabled: "",
			want:                false,
		},
		{
			name:                "no spot config - but explicitly enabled",
			spotDataBucket:      "",
			spotDataRegion:      "",
			projectID:           "",
			spotDataFeedEnabled: "true",
			want:                false,
		},
		{
			name:                "only projectID set - enabled by default",
			projectID:           "123456789",
			spotDataFeedEnabled: "",
			want:                true,
		},
		{
			name:                "only bucket set - enabled by default",
			spotDataBucket:      "my-bucket",
			spotDataFeedEnabled: "",
			want:                true,
		},
		{
			name:                "only region set - enabled by default",
			spotDataRegion:      "us-east-1",
			spotDataFeedEnabled: "",
			want:                true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			aws := &AWS{
				SpotDataBucket: tt.spotDataBucket,
				SpotDataRegion: tt.spotDataRegion,
				ProjectID:      tt.projectID,
				Config: &fakeProviderConfig{
					customPricing: &models.CustomPricing{
						SpotDataFeedEnabled: tt.spotDataFeedEnabled,
					},
				},
			}

			got := aws.SpotFeedRefreshEnabled()
			if got != tt.want {
				t.Errorf("AWS.SpotFeedRefreshEnabled() = %v, want %v", got, tt.want)
			}
		})
	}

	// Test nil Config scenario to ensure no panic
	t.Run("nil config - falls back to field check", func(t *testing.T) {
		aws := &AWS{
			SpotDataBucket: "my-bucket",
			SpotDataRegion: "us-east-1",
			ProjectID:      "123456789",
			Config:         nil, // nil Config should not cause panic
		}

		got := aws.SpotFeedRefreshEnabled()
		want := true // Should fall back to field-based check
		if got != want {
			t.Errorf("AWS.SpotFeedRefreshEnabled() with nil Config = %v, want %v", got, want)
		}
	})

	t.Run("nil config - no spot fields", func(t *testing.T) {
		aws := &AWS{
			SpotDataBucket: "",
			SpotDataRegion: "",
			ProjectID:      "",
			Config:         nil, // nil Config should not cause panic
		}

		got := aws.SpotFeedRefreshEnabled()
		want := false // No fields set, should return false
		if got != want {
			t.Errorf("AWS.SpotFeedRefreshEnabled() with nil Config and no fields = %v, want %v", got, want)
		}
	})
}

func TestAWS_spotPricingFromHistory(t *testing.T) {
	t.Run("nil cache returns false", func(t *testing.T) {
		aws := &AWS{}
		key := &awsKey{
			ProviderID: "aws:///us-east-1a/i-0123456789abcdef0",
			Labels: map[string]string{
				"topology.kubernetes.io/region":    "us-east-1",
				"topology.kubernetes.io/zone":      "us-east-1a",
				"node.kubernetes.io/instance-type": "m5.large",
				"kubernetes.io/os":                 "linux",
				"eks.amazonaws.com/capacityType":   "SPOT",
			},
		}
		_, ok := aws.spotPricingFromHistory(key)
		if ok {
			t.Error("Expected false when cache is nil")
		}
	})

	t.Run("missing region label returns false", func(t *testing.T) {
		mockFetcher := &mockSpotPriceHistoryFetcher{}
		aws := &AWS{
			SpotPriceHistoryCache: NewSpotPriceHistoryCache(mockFetcher),
		}
		key := &awsKey{
			ProviderID: "aws:///us-east-1a/i-0123456789abcdef0",
			Labels: map[string]string{
				"topology.kubernetes.io/zone":      "us-east-1a",
				"node.kubernetes.io/instance-type": "m5.large",
			},
		}
		_, ok := aws.spotPricingFromHistory(key)
		if ok {
			t.Error("Expected false when region label is missing")
		}
	})

	t.Run("missing instance type label returns false", func(t *testing.T) {
		mockFetcher := &mockSpotPriceHistoryFetcher{}
		aws := &AWS{
			SpotPriceHistoryCache: NewSpotPriceHistoryCache(mockFetcher),
		}
		key := &awsKey{
			ProviderID: "aws:///us-east-1a/i-0123456789abcdef0",
			Labels: map[string]string{
				"topology.kubernetes.io/region": "us-east-1",
				"topology.kubernetes.io/zone":   "us-east-1a",
			},
		}
		_, ok := aws.spotPricingFromHistory(key)
		if ok {
			t.Error("Expected false when instance type label is missing")
		}
	})

	t.Run("missing zone label returns false", func(t *testing.T) {
		mockFetcher := &mockSpotPriceHistoryFetcher{}
		aws := &AWS{
			SpotPriceHistoryCache: NewSpotPriceHistoryCache(mockFetcher),
		}
		key := &awsKey{
			ProviderID: "aws:///us-east-1a/i-0123456789abcdef0",
			Labels: map[string]string{
				"topology.kubernetes.io/region":    "us-east-1",
				"node.kubernetes.io/instance-type": "m5.large",
			},
		}
		_, ok := aws.spotPricingFromHistory(key)
		if ok {
			t.Error("Expected false when zone label is missing")
		}
	})

	t.Run("fetcher error returns false", func(t *testing.T) {
		mockFetcher := &mockSpotPriceHistoryFetcher{
			fetchFunc: func(key SpotPriceHistoryKey) (*SpotPriceHistoryEntry, error) {
				return nil, errors.New("api error")
			},
		}
		aws := &AWS{
			SpotPriceHistoryCache: NewSpotPriceHistoryCache(mockFetcher),
		}
		key := &awsKey{
			ProviderID: "aws:///us-east-1a/i-0123456789abcdef0",
			Labels: map[string]string{
				"topology.kubernetes.io/region":    "us-east-1",
				"topology.kubernetes.io/zone":      "us-east-1a",
				"node.kubernetes.io/instance-type": "m5.large",
			},
		}
		_, ok := aws.spotPricingFromHistory(key)
		if ok {
			t.Error("Expected false when fetcher returns error")
		}
	})

	t.Run("successful lookup returns entry", func(t *testing.T) {
		mockFetcher := &mockSpotPriceHistoryFetcher{
			fetchFunc: func(key SpotPriceHistoryKey) (*SpotPriceHistoryEntry, error) {
				if key.Region != "us-east-1" || key.InstanceType != "m5.large" || key.AvailabilityZone != "us-east-1a" {
					t.Errorf("Unexpected key: %v", key)
				}
				return &SpotPriceHistoryEntry{
					SpotPrice:   0.042,
					Timestamp:   time.Now(),
					RetrievedAt: time.Now(),
				}, nil
			},
		}
		aws := &AWS{
			SpotPriceHistoryCache: NewSpotPriceHistoryCache(mockFetcher),
		}
		key := &awsKey{
			ProviderID: "aws:///us-east-1a/i-0123456789abcdef0",
			Labels: map[string]string{
				"topology.kubernetes.io/region":    "us-east-1",
				"topology.kubernetes.io/zone":      "us-east-1a",
				"node.kubernetes.io/instance-type": "m5.large",
			},
		}
		entry, ok := aws.spotPricingFromHistory(key)
		if !ok {
			t.Fatal("Expected true for successful lookup")
		}
		if entry.SpotPrice != 0.042 {
			t.Errorf("Expected spot price 0.042, got %f", entry.SpotPrice)
		}
	})
}

func TestAWS_createNode_spotHistoryFallback(t *testing.T) {
	// Helper to build AWSProductTerms with on-demand pricing
	makeTerms := func(sku, offerTermCode, cost string) *AWSProductTerms {
		priceKey := sku + "." + offerTermCode + "." + HourlyRateCode
		return &AWSProductTerms{
			Sku: sku,
			OnDemand: &AWSOfferTerm{
				Sku:           sku,
				OfferTermCode: offerTermCode,
				PriceDimensions: map[string]*AWSRateCode{
					priceKey: {
						Unit:         "Hrs",
						PricePerUnit: AWSCurrencyCode{USD: cost},
					},
				},
			},
			VCpu:   "4",
			Memory: "16",
		}
	}

	t.Run("preemptible node uses spot history when available", func(t *testing.T) {
		mockFetcher := &mockSpotPriceHistoryFetcher{
			fetchFunc: func(key SpotPriceHistoryKey) (*SpotPriceHistoryEntry, error) {
				return &SpotPriceHistoryEntry{
					SpotPrice:   0.035,
					Timestamp:   time.Now(),
					RetrievedAt: time.Now(),
				}, nil
			},
		}
		aws := &AWS{
			SpotPriceHistoryCache: NewSpotPriceHistoryCache(mockFetcher),
			BaseCPUPrice:          "0.04",
			BaseRAMPrice:          "0.01",
			BaseGPUPrice:          "0.95",
		}
		terms := makeTerms("SKU123", "JRTCKXETXF", "0.096")
		// Key with PreemptibleType suffix to trigger isPreemptible
		key := &awsKey{
			ProviderID:     "aws:///us-east-1a/i-0123456789abcdef0",
			SpotLabelName:  "eks.amazonaws.com/capacityType",
			SpotLabelValue: "SPOT",
			Labels: map[string]string{
				"topology.kubernetes.io/region":    "us-east-1",
				"topology.kubernetes.io/zone":      "us-east-1a",
				"node.kubernetes.io/instance-type": "m5.large",
				"kubernetes.io/os":                 "linux",
				"eks.amazonaws.com/capacityType":   "SPOT",
			},
		}

		node, meta, err := aws.createNode(terms, PreemptibleType, key)
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		if node.Cost != "0.035000" {
			t.Errorf("Expected spot history cost 0.035000, got %s", node.Cost)
		}
		if node.UsageType != PreemptibleType {
			t.Errorf("Expected usage type %s, got %s", PreemptibleType, node.UsageType)
		}
		if meta.Source != SpotPriceHistorySource {
			t.Errorf("Expected source %s, got %s", SpotPriceHistorySource, meta.Source)
		}
	})

	t.Run("preemptible node falls back to on-demand when history unavailable", func(t *testing.T) {
		mockFetcher := &mockSpotPriceHistoryFetcher{
			fetchFunc: func(key SpotPriceHistoryKey) (*SpotPriceHistoryEntry, error) {
				return nil, errors.New("no data")
			},
		}
		aws := &AWS{
			SpotPriceHistoryCache: NewSpotPriceHistoryCache(mockFetcher),
			BaseCPUPrice:          "0.04",
			BaseRAMPrice:          "0.01",
			BaseGPUPrice:          "0.95",
		}
		terms := makeTerms("SKU123", "JRTCKXETXF", "0.096")
		key := &awsKey{
			ProviderID:     "aws:///us-east-1a/i-0123456789abcdef0",
			SpotLabelName:  "eks.amazonaws.com/capacityType",
			SpotLabelValue: "SPOT",
			Labels: map[string]string{
				"topology.kubernetes.io/region":    "us-east-1",
				"topology.kubernetes.io/zone":      "us-east-1a",
				"node.kubernetes.io/instance-type": "m5.large",
				"kubernetes.io/os":                 "linux",
				"eks.amazonaws.com/capacityType":   "SPOT",
			},
		}

		node, _, err := aws.createNode(terms, PreemptibleType, key)
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		if node.Cost != "0.096" {
			t.Errorf("Expected on-demand cost 0.096, got %s", node.Cost)
		}
		if node.UsageType != PreemptibleType {
			t.Errorf("Expected usage type %s, got %s", PreemptibleType, node.UsageType)
		}
	})

	t.Run("preemptible node with nil cache falls back to on-demand", func(t *testing.T) {
		aws := &AWS{
			BaseCPUPrice: "0.04",
			BaseRAMPrice: "0.01",
			BaseGPUPrice: "0.95",
		}
		terms := makeTerms("SKU123", "JRTCKXETXF", "0.096")
		key := &awsKey{
			ProviderID:     "aws:///us-east-1a/i-0123456789abcdef0",
			SpotLabelName:  "eks.amazonaws.com/capacityType",
			SpotLabelValue: "SPOT",
			Labels: map[string]string{
				"topology.kubernetes.io/region":    "us-east-1",
				"topology.kubernetes.io/zone":      "us-east-1a",
				"node.kubernetes.io/instance-type": "m5.large",
				"kubernetes.io/os":                 "linux",
				"eks.amazonaws.com/capacityType":   "SPOT",
			},
		}

		node, _, err := aws.createNode(terms, PreemptibleType, key)
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		if node.Cost != "0.096" {
			t.Errorf("Expected on-demand cost 0.096, got %s", node.Cost)
		}
	})

	t.Run("preemptible node uses base spot prices when no public pricing", func(t *testing.T) {
		mockFetcher := &mockSpotPriceHistoryFetcher{
			fetchFunc: func(key SpotPriceHistoryKey) (*SpotPriceHistoryEntry, error) {
				return nil, errors.New("no data")
			},
		}
		aws := &AWS{
			SpotPriceHistoryCache: NewSpotPriceHistoryCache(mockFetcher),
			BaseCPUPrice:          "0.04",
			BaseRAMPrice:          "0.01",
			BaseGPUPrice:          "0.95",
			BaseSpotCPUPrice:      "0.02",
			BaseSpotRAMPrice:      "0.005",
		}
		// Terms without valid pricing dimensions
		terms := &AWSProductTerms{
			Sku: "SKU123",
			OnDemand: &AWSOfferTerm{
				Sku:             "SKU123",
				OfferTermCode:   "JRTCKXETXF",
				PriceDimensions: map[string]*AWSRateCode{},
			},
			VCpu:   "4",
			Memory: "16",
		}
		key := &awsKey{
			ProviderID:     "aws:///us-east-1a/i-0123456789abcdef0",
			SpotLabelName:  "eks.amazonaws.com/capacityType",
			SpotLabelValue: "SPOT",
			Labels: map[string]string{
				"topology.kubernetes.io/region":    "us-east-1",
				"topology.kubernetes.io/zone":      "us-east-1a",
				"node.kubernetes.io/instance-type": "m5.large",
				"kubernetes.io/os":                 "linux",
				"eks.amazonaws.com/capacityType":   "SPOT",
			},
		}

		node, _, err := aws.createNode(terms, PreemptibleType, key)
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		if node.VCPUCost != "0.02" {
			t.Errorf("Expected base spot CPU price 0.02, got %s", node.VCPUCost)
		}
		if node.RAMCost != "0.005" {
			t.Errorf("Expected base spot RAM price 0.005, got %s", node.RAMCost)
		}
	})
}

func TestAWS_PricingSourceStatus_spotPriceHistory(t *testing.T) {
	t.Run("not yet initialized", func(t *testing.T) {
		aws := &AWS{
			Config: &fakeProviderConfig{
				customPricing: &models.CustomPricing{},
			},
		}
		sources := aws.PricingSourceStatus()
		sphs, ok := sources[SpotPriceHistorySource]
		if !ok {
			t.Fatal("Expected SpotPriceHistorySource in sources")
		}
		if sphs.Available {
			t.Error("Expected Available=false when cache not initialized")
		}
		if sphs.Error != "Not yet initialized" {
			t.Errorf("Expected 'Not yet initialized' error, got %q", sphs.Error)
		}
	})

	t.Run("initialization error", func(t *testing.T) {
		aws := &AWS{
			SpotPriceHistoryError: errors.New("no cluster region configured"),
			Config: &fakeProviderConfig{
				customPricing: &models.CustomPricing{},
			},
		}
		sources := aws.PricingSourceStatus()
		sphs := sources[SpotPriceHistorySource]
		if sphs.Available {
			t.Error("Expected Available=false on error")
		}
		if sphs.Error != "no cluster region configured" {
			t.Errorf("Expected error message, got %q", sphs.Error)
		}
	})

	t.Run("successfully initialized", func(t *testing.T) {
		mockFetcher := &mockSpotPriceHistoryFetcher{}
		aws := &AWS{
			SpotPriceHistoryCache: NewSpotPriceHistoryCache(mockFetcher),
			Config: &fakeProviderConfig{
				customPricing: &models.CustomPricing{},
			},
		}
		sources := aws.PricingSourceStatus()
		sphs := sources[SpotPriceHistorySource]
		if !sphs.Available {
			t.Error("Expected Available=true when cache initialized")
		}
	})
}

func TestAWS_findCostForDisk(t *testing.T) {
	aws := &AWS{
		ClusterRegion: "us-east-1",
		Pricing: map[string]*AWSProductTerms{
			"us-east-1,EBS:VolumeUsage.gp2": {
				PV: &models.PV{
					Cost: "0.10",
				},
			},
			"us-west-2,EBS:VolumeUsage.gp2": {
				PV: &models.PV{
					Cost: "0.12",
				},
			},
			"us-gov-west-1,EBS:VolumeUsage.gp2": {
				PV: &models.PV{
					Cost: "0.15",
				},
			},
		},
	}

	size1 := int32(100)
	expectedCost1 := 0.10 * 730.0 * 100.0
	expectedCost2 := 0.12 * 730.0 * 100.0
	expectedCostGov := 0.15 * 730.0 * 100.0

	checkCost := func(t *testing.T, disk *ec2Types.Volume, expectedCost float64) {
		cost, err := aws.findCostForDisk(disk)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cost == nil {
			t.Fatalf("expected cost %v, got nil", expectedCost)
		}
		diff := *cost - expectedCost
		if diff < 0 {
			diff = -diff
		}
		if diff > 1e-9 {
			t.Fatalf("expected cost %f, got %f", expectedCost, *cost)
		}
	}

	// Case 1: Disk has AvailabilityZone matching ClusterRegion (e.g. us-east-1a)
	t.Run("AZ matching ClusterRegion", func(t *testing.T) {
		zone1 := "us-east-1a"
		disk1 := &ec2Types.Volume{
			AvailabilityZone: &zone1,
			VolumeType:       ec2Types.VolumeTypeGp2,
			Size:             &size1,
		}
		checkCost(t, disk1, expectedCost1)
	})

	// Case 2: Disk has AvailabilityZone from a different region (e.g. us-west-2b)
	t.Run("AZ from different region", func(t *testing.T) {
		zone2 := "us-west-2b"
		disk2 := &ec2Types.Volume{
			AvailabilityZone: &zone2,
			VolumeType:       ec2Types.VolumeTypeGp2,
			Size:             &size1,
		}
		checkCost(t, disk2, expectedCost2)
	})

	// Case 3: GovCloud region prefix match (e.g. us-gov-west-1a)
	t.Run("GovCloud region prefix match", func(t *testing.T) {
		zoneGov := "us-gov-west-1a"
		diskGov := &ec2Types.Volume{
			AvailabilityZone: &zoneGov,
			VolumeType:       ec2Types.VolumeTypeGp2,
			Size:             &size1,
		}
		checkCost(t, diskGov, expectedCostGov)
	})

	// Case 4: Invalid/unknown region format, should fall back to ClusterRegion
	t.Run("Invalid AZ fallback", func(t *testing.T) {
		zoneUnknown := "unknown-zone"
		diskUnknown := &ec2Types.Volume{
			AvailabilityZone: &zoneUnknown,
			VolumeType:       ec2Types.VolumeTypeGp2,
			Size:             &size1,
		}
		checkCost(t, diskUnknown, expectedCost1)
	})

	// Case 5: Valid region but pricing not loaded, should fall back to ClusterRegion
	t.Run("No pricing loaded fallback", func(t *testing.T) {
		zoneNoPrice := "eu-west-1b"
		diskNoPrice := &ec2Types.Volume{
			AvailabilityZone: &zoneNoPrice,
			VolumeType:       ec2Types.VolumeTypeGp2,
			Size:             &size1,
		}
		checkCost(t, diskNoPrice, expectedCost1)
	})

	// Case 6: Region-specific pricing key is present but value is nil.
	// It should return an error, NOT fall back.
	t.Run("Region pricing key present but value is nil", func(t *testing.T) {
		awsCustom := &AWS{
			ClusterRegion: "us-east-1",
			Pricing: map[string]*AWSProductTerms{
				"us-east-1,EBS:VolumeUsage.gp2": {
					PV: &models.PV{
						Cost: "0.10",
					},
				},
				"us-west-2,EBS:VolumeUsage.gp2": nil,
			},
		}
		zone := "us-west-2b"
		disk := &ec2Types.Volume{
			AvailabilityZone: &zone,
			VolumeType:       ec2Types.VolumeTypeGp2,
			Size:             &size1,
		}
		_, err := awsCustom.findCostForDisk(disk)
		if err == nil {
			t.Fatal("expected error because us-west-2 pricing is nil, but got nil error")
		}
		expectedErr := "nil pricing data for key 'us-west-2,EBS:VolumeUsage.gp2'"
		if err.Error() != expectedErr {
			t.Fatalf("expected error message %q, got %q", expectedErr, err.Error())
		}
	})

	// Case 7: Region-specific pricing key is present but pricing.PV is nil.
	// It should return an error, NOT fall back.
	t.Run("Region pricing key present but PV is nil", func(t *testing.T) {
		awsCustom := &AWS{
			ClusterRegion: "us-east-1",
			Pricing: map[string]*AWSProductTerms{
				"us-east-1,EBS:VolumeUsage.gp2": {
					PV: &models.PV{
						Cost: "0.10",
					},
				},
				"us-west-2,EBS:VolumeUsage.gp2": {
					PV: nil,
				},
			},
		}
		zone := "us-west-2b"
		disk := &ec2Types.Volume{
			AvailabilityZone: &zone,
			VolumeType:       ec2Types.VolumeTypeGp2,
			Size:             &size1,
		}
		_, err := awsCustom.findCostForDisk(disk)
		if err == nil {
			t.Fatal("expected error because us-west-2 pricing PV is nil, but got nil error")
		}
		expectedErr := "pricing for key 'us-west-2,EBS:VolumeUsage.gp2' has nil PV"
		if err.Error() != expectedErr {
			t.Fatalf("expected error message %q, got %q", expectedErr, err.Error())
		}
	})

	// Case 8: Region-specific pricing key is present but pricing.PV.Cost is unparsable.
	// It should return an error, NOT fall back.
	t.Run("Region pricing key present but Cost is unparsable", func(t *testing.T) {
		awsCustom := &AWS{
			ClusterRegion: "us-east-1",
			Pricing: map[string]*AWSProductTerms{
				"us-east-1,EBS:VolumeUsage.gp2": {
					PV: &models.PV{
						Cost: "0.10",
					},
				},
				"us-west-2,EBS:VolumeUsage.gp2": {
					PV: &models.PV{
						Cost: "not-a-float",
					},
				},
			},
		}
		zone := "us-west-2b"
		disk := &ec2Types.Volume{
			AvailabilityZone: &zone,
			VolumeType:       ec2Types.VolumeTypeGp2,
			Size:             &size1,
		}
		_, err := awsCustom.findCostForDisk(disk)
		if err == nil {
			t.Fatal("expected error because us-west-2 pricing cost is unparsable, but got nil error")
		}
		if !strings.Contains(err.Error(), "parsing \"not-a-float\"") {
			t.Fatalf("expected parsing float error, got %q", err.Error())
		}
	})
}

// TestPricingListURLRegionScoping pins which node sets produce the all-region index. That
// file is around twenty times the size of a regional one, so it is never cached; getting
// this flag wrong would put roughly 9 GB on disk instead.
func TestPricingListURLRegionScoping(t *testing.T) {
	node := func(region string) *clustercache.Node {
		return &clustercache.Node{Name: "n", Labels: map[string]string{"topology.kubernetes.io/region": region}}
	}

	tests := []struct {
		name       string
		nodeList   []*clustercache.Node
		wantScoped bool
		wantSuffix string
	}{
		{
			name:       "single region",
			nodeList:   []*clustercache.Node{node("eu-west-1")},
			wantScoped: true,
			wantSuffix: "/current/eu-west-1/index.json",
		},
		{
			name:       "empty node list, the startup case",
			nodeList:   nil,
			wantScoped: false,
			wantSuffix: "/current/index.json",
		},
		{
			name:       "nodes in more than one region",
			nodeList:   []*clustercache.Node{node("us-east-1"), node("us-west-2")},
			wantScoped: false,
			wantSuffix: "/current/index.json",
		},
		{
			name:       "node missing its region label",
			nodeList:   []*clustercache.Node{{Name: "n", Labels: map[string]string{"other": "value"}}},
			wantScoped: false,
			wantSuffix: "/current/index.json",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url, scoped := pricingListURL("AmazonEC2", tt.nodeList)
			if scoped != tt.wantScoped {
				t.Errorf("regionScoped = %v, want %v (url %q)", scoped, tt.wantScoped, url)
			}
			if !strings.HasSuffix(url, tt.wantSuffix) {
				t.Errorf("url = %q, want suffix %q", url, tt.wantSuffix)
			}
		})
	}
}

// TestPricingOfferFileCache covers caching the AWS offer file on disk and revalidating it
// with a conditional request. The file is hundreds of MB and changes about weekly, but is
// re-fetched on every pricing refresh, so without this the same bytes move repeatedly.
func TestPricingOfferFileCache(t *testing.T) {
	const bodyV1 = `{"products":{},"terms":{}}`
	const bodyV2 = `{"products":{},"terms":{"OnDemand":{}}}`

	type serverState struct {
		etag      string
		body      string
		fullGets  int
		revalid   int
		notModify int
	}

	newServer := func(st *serverState) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if inm := r.Header.Get("If-None-Match"); inm != "" {
				st.revalid++
				if inm == st.etag {
					st.notModify++
					w.Header().Set("ETag", st.etag)
					w.WriteHeader(http.StatusNotModified)
					return
				}
			}
			st.fullGets++
			w.Header().Set("ETag", st.etag)
			w.Write([]byte(st.body))
		}))
	}

	// Isolate the cache directory and reset the process-wide latch, both on the way in and
	// on the way out, so a subtest that deliberately latches the cache off cannot affect
	// anything that runs after it.
	prepare := func(t *testing.T) string {
		t.Helper()
		dir := t.TempDir()
		t.Setenv("AWS_PRICING_CACHE_ENABLED", "true")
		t.Setenv("AWS_PRICING_CACHE_DIR", dir)
		pricingCacheUnusable.reset()
		t.Cleanup(pricingCacheUnusable.reset)
		return dir
	}

	read := func(t *testing.T, resp *http.Response) string {
		t.Helper()
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("reading pricing body: %v", err)
		}
		return string(b)
	}

	t.Run("caching is off unless enabled", func(t *testing.T) {
		dir := prepare(t)
		t.Setenv("AWS_PRICING_CACHE_ENABLED", "false")
		st := &serverState{etag: `"v1"`, body: bodyV1}
		srv := newServer(st)
		defer srv.Close()
		t.Setenv("AWS_PRICING_URL", srv.URL)

		awsTest := AWS{}
		for i := 0; i < 2; i++ {
			resp, _, err := awsTest.getRegionPricing(nil)
			if err != nil {
				t.Fatalf("fetch %d: %v", i, err)
			}
			if got := read(t, resp); got != bodyV1 {
				t.Fatalf("fetch %d body = %q, want %q", i, got, bodyV1)
			}
		}

		if st.fullGets != 2 {
			t.Errorf("full downloads = %d, want 2 (caching should be off)", st.fullGets)
		}
		if st.revalid != 0 {
			t.Errorf("conditional requests = %d, want 0", st.revalid)
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("reading cache dir: %v", err)
		}
		if len(entries) != 0 {
			t.Errorf("cache dir holds %d entries, want none written while disabled", len(entries))
		}
	})

	t.Run("second refresh revalidates instead of downloading", func(t *testing.T) {
		prepare(t)
		st := &serverState{etag: `"v1"`, body: bodyV1}
		srv := newServer(st)
		defer srv.Close()
		t.Setenv("AWS_PRICING_URL", srv.URL)

		awsTest := AWS{}
		resp, _, err := awsTest.getRegionPricing(nil)
		if err != nil {
			t.Fatalf("first fetch: %v", err)
		}
		if got := read(t, resp); got != bodyV1 {
			t.Fatalf("first fetch body = %q, want %q", got, bodyV1)
		}

		resp, _, err = awsTest.getRegionPricing(nil)
		if err != nil {
			t.Fatalf("second fetch: %v", err)
		}
		if got := read(t, resp); got != bodyV1 {
			t.Errorf("second fetch body = %q, want the cached %q", got, bodyV1)
		}

		if st.fullGets != 1 {
			t.Errorf("full downloads = %d, want 1 (the second refresh should revalidate)", st.fullGets)
		}
		if st.notModify != 1 {
			t.Errorf("304 responses = %d, want 1", st.notModify)
		}
	})

	t.Run("a changed offer file is downloaded again", func(t *testing.T) {
		prepare(t)
		st := &serverState{etag: `"v1"`, body: bodyV1}
		srv := newServer(st)
		defer srv.Close()
		t.Setenv("AWS_PRICING_URL", srv.URL)

		awsTest := AWS{}
		resp, _, err := awsTest.getRegionPricing(nil)
		if err != nil {
			t.Fatalf("first fetch: %v", err)
		}
		read(t, resp)

		st.etag, st.body = `"v2"`, bodyV2
		resp, _, err = awsTest.getRegionPricing(nil)
		if err != nil {
			t.Fatalf("fetch after change: %v", err)
		}
		if got := read(t, resp); got != bodyV2 {
			t.Errorf("body after change = %q, want %q", got, bodyV2)
		}
		if st.fullGets != 2 {
			t.Errorf("full downloads = %d, want 2", st.fullGets)
		}
	})

	t.Run("a missing cached body falls back to a full download", func(t *testing.T) {
		dir := prepare(t)
		st := &serverState{etag: `"v1"`, body: bodyV1}
		srv := newServer(st)
		defer srv.Close()
		t.Setenv("AWS_PRICING_URL", srv.URL)

		awsTest := AWS{}
		resp, _, err := awsTest.getRegionPricing(nil)
		if err != nil {
			t.Fatalf("first fetch: %v", err)
		}
		read(t, resp)

		// Delete the body but leave the validator, the state a partially-cleaned
		// cache directory would leave behind.
		bodyPath, _ := pricingCachePaths(dir, srv.URL)
		if err := os.Remove(bodyPath); err != nil {
			t.Fatalf("removing cached body: %v", err)
		}

		resp, _, err = awsTest.getRegionPricing(nil)
		if err != nil {
			t.Fatalf("fetch after cache loss: %v", err)
		}
		if got := read(t, resp); got != bodyV1 {
			t.Errorf("body after cache loss = %q, want %q", got, bodyV1)
		}
	})

	// A validator that net/http will not send is the one failure that does not heal on its
	// own: the transport rejects an invalid header value before it dials, so leaving the
	// file in place would fail this refresh and every refresh after it.
	t.Run("a malformed validator is discarded rather than wedging pricing", func(t *testing.T) {
		for _, bad := range []string{"not an etag", "\"unterminated", "\"with\nnewline\"", "\"with\x01control\"", strings.Repeat("x", maxCachedETagBytes+1)} {
			t.Run(fmt.Sprintf("%.20q", bad), func(t *testing.T) {
				dir := prepare(t)
				st := &serverState{etag: `"v1"`, body: bodyV1}
				srv := newServer(st)
				defer srv.Close()
				t.Setenv("AWS_PRICING_URL", srv.URL)

				bodyPath, etagPath := pricingCachePaths(dir, srv.URL)
				if err := os.MkdirAll(dir, 0o700); err != nil {
					t.Fatalf("creating cache dir: %v", err)
				}
				if err := os.WriteFile(bodyPath, []byte(bodyV2), 0o600); err != nil {
					t.Fatalf("planting cached body: %v", err)
				}
				// The size is right, so only the validator itself can be rejected.
				planted := fmt.Sprintf("%s\n%d", bad, len(bodyV2))
				if err := os.WriteFile(etagPath, []byte(planted), 0o600); err != nil {
					t.Fatalf("planting validator: %v", err)
				}

				awsTest := AWS{}
				resp, _, err := awsTest.getRegionPricing(nil)
				if err != nil {
					t.Fatalf("fetch with a malformed validator: %v", err)
				}
				if got := read(t, resp); got != bodyV1 {
					t.Errorf("body = %q, want a full download of %q", got, bodyV1)
				}
				if st.revalid != 0 {
					t.Errorf("conditional requests = %d, want 0; the bad validator must not be sent", st.revalid)
				}
				if _, err := os.Stat(etagPath); err == nil {
					if b, _ := os.ReadFile(etagPath); string(b) == planted {
						t.Error("the malformed validator is still on disk; the next refresh would fail the same way")
					}
				}

				// And the next refresh recovers rather than repeating the failure.
				resp, _, err = awsTest.getRegionPricing(nil)
				if err != nil {
					t.Fatalf("fetch after recovery: %v", err)
				}
				read(t, resp)
				if st.notModify != 1 {
					t.Errorf("304 responses = %d, want 1; the cache should have healed", st.notModify)
				}
			})
		}
	})

	t.Run("a read-only cache directory still serves pricing", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root ignores directory permissions")
		}
		dir := prepare(t)
		st := &serverState{etag: `"v1"`, body: bodyV1}
		srv := newServer(st)
		defer srv.Close()
		t.Setenv("AWS_PRICING_URL", srv.URL)

		// The directory exists and is readable but cannot be written, which is what a
		// readOnlyRootFilesystem pod or a full volume looks like.
		if err := os.Chmod(dir, 0o500); err != nil {
			t.Fatalf("making the cache dir read-only: %v", err)
		}
		t.Cleanup(func() { os.Chmod(dir, 0o700) })

		awsTest := AWS{}
		resp, _, err := awsTest.getRegionPricing(nil)
		if err != nil {
			t.Fatalf("fetch with a read-only cache: %v", err)
		}
		if got := read(t, resp); got != bodyV1 {
			t.Errorf("body = %q, want %q", got, bodyV1)
		}
		if !pricingCacheUnusable.engaged() {
			t.Error("expected the cache to latch off when its directory cannot be written")
		}
	})

	t.Run("a missing cache directory still serves pricing", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root ignores directory permissions")
		}
		parent := prepare(t)
		st := &serverState{etag: `"v1"`, body: bodyV1}
		srv := newServer(st)
		defer srv.Close()
		t.Setenv("AWS_PRICING_URL", srv.URL)

		// A cache directory that cannot even be created.
		if err := os.Chmod(parent, 0o500); err != nil {
			t.Fatalf("making the parent read-only: %v", err)
		}
		t.Cleanup(func() { os.Chmod(parent, 0o700) })
		t.Setenv("AWS_PRICING_CACHE_DIR", filepath.Join(parent, "cannot-be-created"))

		awsTest := AWS{}
		resp, _, err := awsTest.getRegionPricing(nil)
		if err != nil {
			t.Fatalf("fetch with an uncreatable cache dir: %v", err)
		}
		if got := read(t, resp); got != bodyV1 {
			t.Errorf("body = %q, want %q", got, bodyV1)
		}
		if !pricingCacheUnusable.engaged() {
			t.Error("expected the cache to latch off when its directory cannot be created")
		}
	})

	t.Run("a symlink planted at the validator path is replaced, not followed", func(t *testing.T) {
		dir := prepare(t)
		st := &serverState{etag: `"v1"`, body: bodyV1}
		srv := newServer(st)
		defer srv.Close()
		t.Setenv("AWS_PRICING_URL", srv.URL)

		victim := filepath.Join(t.TempDir(), "victim")
		if err := os.WriteFile(victim, []byte("untouched"), 0o600); err != nil {
			t.Fatalf("writing victim: %v", err)
		}
		_, etagPath := pricingCachePaths(dir, srv.URL)
		if err := os.Symlink(victim, etagPath); err != nil {
			t.Skipf("cannot create symlinks here: %v", err)
		}

		awsTest := AWS{}
		resp, _, err := awsTest.getRegionPricing(nil)
		if err != nil {
			t.Fatalf("fetch with a planted symlink: %v", err)
		}
		read(t, resp)

		if b, err := os.ReadFile(victim); err != nil || string(b) != "untouched" {
			t.Errorf("symlink target = %q (err %v), want it untouched", b, err)
		}
		fi, err := os.Lstat(etagPath)
		if err != nil {
			t.Fatalf("validator was not stored: %v", err)
		}
		if !fi.Mode().IsRegular() {
			t.Errorf("validator mode = %v, want a regular file", fi.Mode())
		}
		if got := readCachedETag(etagPath, int64(len(bodyV1))); got != st.etag {
			t.Errorf("stored validator = %q, want %q", got, st.etag)
		}
	})

	t.Run("a damaged cached body is downloaded again", func(t *testing.T) {
		for name, size := range map[string]int64{"empty": 0, "truncated": int64(len(bodyV1) / 2)} {
			t.Run(name, func(t *testing.T) {
				dir := prepare(t)
				st := &serverState{etag: `"v1"`, body: bodyV1}
				srv := newServer(st)
				defer srv.Close()
				t.Setenv("AWS_PRICING_URL", srv.URL)

				awsTest := AWS{}
				fetch := func() string {
					t.Helper()
					resp, _, err := awsTest.getRegionPricing(nil)
					if err != nil {
						t.Fatalf("fetch: %v", err)
					}
					return read(t, resp)
				}
				fetch()

				bodyPath, _ := pricingCachePaths(dir, srv.URL)
				if err := os.Truncate(bodyPath, size); err != nil {
					t.Fatalf("damaging cached body: %v", err)
				}

				if got := fetch(); got != bodyV1 {
					t.Errorf("body after damage = %q, want a full download of %q", got, bodyV1)
				}
				if st.fullGets != 2 {
					t.Errorf("full downloads = %d, want 2", st.fullGets)
				}

				fetch()
				if st.fullGets != 2 || st.notModify != 1 {
					t.Errorf("full downloads = %d, 304s = %d; want 2 and 1, the cache should have healed", st.fullGets, st.notModify)
				}
			})
		}
	})

	t.Run("the unusable latch expires", func(t *testing.T) {
		prepare(t)
		pricingCacheUnusable.disable(-time.Second)
		if pricingCacheUnusable.engaged() {
			t.Error("an expired latch should not keep the cache off for the life of the process")
		}
		pricingCacheUnusable.disable(time.Hour)
		if !pricingCacheUnusable.engaged() {
			t.Error("a fresh latch should keep the cache off")
		}
	})
}

// TestStorePricingBodyValidatorOrdering checks that an older validator can never be left
// describing a newer body, whichever step fails.
func TestStorePricingBodyValidatorOrdering(t *testing.T) {
	store := func(t *testing.T, dir, bodyPath, etagPath string) error {
		t.Helper()
		tmp, err := os.CreateTemp(dir, filepath.Base(bodyPath)+pricingCachePartSuffix)
		if err != nil {
			t.Fatalf("creating temp file: %v", err)
		}
		resp := &http.Response{
			Header: http.Header{"Etag": []string{`"v2"`}},
			Body:   io.NopCloser(strings.NewReader("new body")),
		}
		cached, err := storePricingBody(nil, resp, tmp, bodyPath, etagPath)
		if err == nil {
			cached.Body.Close()
		}
		if _, statErr := os.Stat(tmp.Name()); !os.IsNotExist(statErr) {
			t.Errorf("partial download left behind, stat err = %v", statErr)
		}
		return err
	}
	// A non-empty directory can be neither removed nor renamed over, even by root.
	block := func(t *testing.T, path string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Join(path, "child"), 0o700); err != nil {
			t.Fatalf("blocking %s: %v", path, err)
		}
	}

	t.Run("the old validator is gone before the body is promoted", func(t *testing.T) {
		dir := t.TempDir()
		bodyPath, etagPath := pricingCachePaths(dir, "https://example.com")
		block(t, bodyPath)
		if err := os.WriteFile(etagPath, []byte(`"v1"`), 0o600); err != nil {
			t.Fatalf("writing old validator: %v", err)
		}

		if err := store(t, dir, bodyPath, etagPath); err == nil {
			t.Fatal("expected promotion to fail")
		}
		if _, err := os.Lstat(etagPath); !os.IsNotExist(err) {
			t.Errorf("old validator still present at promotion, lstat err = %v", err)
		}
	})

	t.Run("the body is not promoted if the old validator cannot be removed", func(t *testing.T) {
		dir := t.TempDir()
		bodyPath, etagPath := pricingCachePaths(dir, "https://example.com")
		block(t, etagPath)
		if err := os.WriteFile(bodyPath, []byte("old body"), 0o600); err != nil {
			t.Fatalf("writing old body: %v", err)
		}

		if err := store(t, dir, bodyPath, etagPath); err == nil {
			t.Error("expected an error when the old validator cannot be removed")
		}
		if b, err := os.ReadFile(bodyPath); err != nil || string(b) != "old body" {
			t.Errorf("body = %q (err %v), want the old body kept", b, err)
		}
	})
}

// TestSweepPricingCachePartials covers cleaning up partial downloads. Each is up to the
// full size of the offer file, and a crash or OOM-kill mid-copy leaves one behind.
func TestSweepPricingCachePartials(t *testing.T) {
	dir := t.TempDir()

	keep := []string{
		pricingCacheFilePrefix + "abcdef01.json",
		pricingCacheFilePrefix + "abcdef01.etag",
		"something-else.part-12345",
	}
	remove := []string{
		pricingCacheFilePrefix + "abcdef01.json.part-12345",
		pricingCacheFilePrefix + "beefbeef.json.part-98765",
	}
	for _, name := range append(append([]string{}, keep...), remove...) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o600); err != nil {
			t.Fatalf("writing %s: %v", name, err)
		}
	}

	sweepPricingCachePartials(dir)

	for _, name := range keep {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Errorf("%s should have been kept: %v", name, err)
		}
	}
	for _, name := range remove {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Errorf("%s should have been swept, stat err = %v", name, err)
		}
	}
}

// A product in the public price list can have no OnDemand term (for example, a newly launched instance type).
// createNode must not dereference the nil term: preemptible nodes fall back to the configured spot prices and
// on-demand nodes return an error, as when the price dimension is missing.
func TestAWS_createNode_nilOnDemandTerm(t *testing.T) {
	terms := &AWSProductTerms{
		Sku:      "SKUNOONDEMAND",
		OnDemand: nil,
		VCpu:     "4",
		Memory:   "32 GiB",
	}
	newKey := func(spot bool) *awsKey {
		labels := map[string]string{
			"topology.kubernetes.io/region":    "us-east-1",
			"topology.kubernetes.io/zone":      "us-east-1a",
			"node.kubernetes.io/instance-type": "r9g.xlarge",
			"kubernetes.io/os":                 "linux",
		}
		if spot {
			labels["karpenter.sh/capacity-type"] = "spot"
		}
		return &awsKey{
			ProviderID: "aws:///us-east-1a/i-0123456789abcdef0",
			Labels:     labels,
		}
	}

	t.Run("preemptible node falls back to default spot prices", func(t *testing.T) {
		aws := &AWS{
			BaseCPUPrice:     "0.04",
			BaseRAMPrice:     "0.01",
			BaseGPUPrice:     "0.95",
			BaseSpotCPUPrice: "0.01",
			BaseSpotRAMPrice: "0.002",
		}
		node, _, err := aws.createNode(terms, PreemptibleType, newKey(true))
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		if node.UsageType != PreemptibleType {
			t.Errorf("Expected usage type %s, got %s", PreemptibleType, node.UsageType)
		}
		if node.VCPUCost != "0.01" || node.RAMCost != "0.002" {
			t.Errorf("Expected default spot prices 0.01/0.002, got %s/%s", node.VCPUCost, node.RAMCost)
		}
	})

	t.Run("on-demand node returns an error instead of panicking", func(t *testing.T) {
		aws := &AWS{
			BaseCPUPrice: "0.04",
			BaseRAMPrice: "0.01",
			BaseGPUPrice: "0.95",
		}
		node, _, err := aws.createNode(terms, "ondemand", newKey(false))
		if err == nil {
			t.Fatalf("Expected an error for a product without OnDemand term, got node %+v", node)
		}
	})
}
