package aws

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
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

// TestPricingKeyMemory covers remembering instance types that have recently run in the
// cluster. populatePricing rebuilds aws.Pricing from scratch and fills it only for the keys
// it is handed, so without this a type that scales to zero loses its pricing.
func TestPricingKeyMemory(t *testing.T) {
	const (
		keyA = "us-east-2,m5.large,linux"
		keyB = "us-east-2,m5.xlarge,linux"
		keyC = "us-east-2,c5.large,linux"
	)

	awsTest := &AWS{}

	got := awsTest.pricingKeysToPopulate(map[string]bool{keyA: true})
	if !got[keyA] {
		t.Fatalf("a running instance type must be populated, got %v", got)
	}

	// keyA's nodes go away. Its pricing must keep being populated, otherwise the next node
	// of that type misses aws.Pricing, passes the ValidPricingKeys check in NodePricing,
	// and re-downloads the whole offer file.
	got = awsTest.pricingKeysToPopulate(map[string]bool{keyB: true})
	if !got[keyA] {
		t.Errorf("a recently-seen instance type must still be populated, got %v", got)
	}
	if !got[keyB] {
		t.Errorf("the currently-running instance type is missing, got %v", got)
	}

	// A key NodePricing asked about is populated by the download it triggers, even if the
	// cluster cache has not caught up with the node yet.
	awsTest.notePricingKey(keyC)
	got = awsTest.pricingKeysToPopulate(map[string]bool{keyB: true})
	if !got[keyC] {
		t.Errorf("a key noted by NodePricing must be populated, got %v", got)
	}

	// Memory is bounded: once a type has been gone longer than pricingKeyMemory it stops
	// being populated and stops occupying the map.
	awsTest.recentPricingKeysLock.Lock()
	awsTest.recentPricingKeys[keyA] = time.Now().Add(-pricingKeyMemory - time.Minute)
	awsTest.recentPricingKeys[keyC] = time.Now().Add(-pricingKeyMemory - time.Minute)
	awsTest.recentPricingKeysLock.Unlock()

	got = awsTest.pricingKeysToPopulate(map[string]bool{keyB: true})
	if got[keyA] || got[keyC] {
		t.Errorf("a long-gone instance type must be forgotten, got %v", got)
	}
	awsTest.recentPricingKeysLock.Lock()
	remaining := len(awsTest.recentPricingKeys)
	awsTest.recentPricingKeysLock.Unlock()
	if remaining != 1 {
		t.Errorf("expired keys should be dropped from the map, %d remain", remaining)
	}
}

// TestPricingSurvivesScaleToZero is the regression: an instance type whose nodes have gone
// away keeps its pricing across a refresh, so a returning node is a hit rather than the
// trigger for another several-hundred-MB download.
func TestPricingSurvivesScaleToZero(t *testing.T) {
	const key = "us-east-2,m5.large,linux"

	populate := func(t *testing.T, awsTest *AWS, inputkeys map[string]bool) {
		t.Helper()
		fixture, err := os.Open("testdata/pricing-us-east-2.json")
		if err != nil {
			t.Fatalf("failed to load pricing fixture: %s", err)
		}
		defer fixture.Close()
		resp := &http.Response{
			Body:    io.NopCloser(fixture),
			Request: &http.Request{URL: &url.URL{Scheme: "https", Host: "test-aws-http-endpoint:443"}},
		}
		if err := awsTest.populatePricing(resp, inputkeys); err != nil {
			t.Fatalf("populatePricing: %s", err)
		}
	}

	// Establish the behaviour being fixed: handed only the keys currently in the cluster,
	// populatePricing drops everything else.
	t.Run("pricing is dropped when the type is not in the input keys", func(t *testing.T) {
		awsTest := &AWS{ValidPricingKeys: map[string]bool{}, ClusterRegion: "us-east-2"}
		populate(t, awsTest, map[string]bool{key: true})
		if awsTest.Pricing[key] == nil {
			t.Fatalf("expected pricing for %q on the first refresh", key)
		}

		populate(t, awsTest, map[string]bool{})
		if awsTest.Pricing[key] != nil {
			t.Fatalf("fixture assumption is wrong: %q survived an empty input key set", key)
		}
		if !awsTest.ValidPricingKeys[key] {
			t.Fatalf("fixture assumption is wrong: %q should still be a valid pricing key", key)
		}
	})

	t.Run("pricing survives when the type has merely scaled to zero", func(t *testing.T) {
		awsTest := &AWS{ValidPricingKeys: map[string]bool{}, ClusterRegion: "us-east-2"}

		populate(t, awsTest, awsTest.pricingKeysToPopulate(map[string]bool{key: true}))
		if awsTest.Pricing[key] == nil {
			t.Fatalf("expected pricing for %q on the first refresh", key)
		}

		// Every node of that type is gone by the time the next refresh runs.
		populate(t, awsTest, awsTest.pricingKeysToPopulate(map[string]bool{}))
		if awsTest.Pricing[key] == nil {
			t.Errorf("pricing for %q was evicted after its nodes went away; a returning node would re-download the offer file", key)
		}
	})

	// The memory has to measure how long ago the type was last seen, not how long ago a
	// download happened. Those diverge exactly when this change works: downloads stop, so a
	// type that has been running throughout still ages out, and is then evicted the moment
	// it scales down — the original loop, reproduced after a quiet period.
	t.Run("pricing survives a type that ran longer than the memory before scaling to zero", func(t *testing.T) {
		// p3.8xlarge rather than m5.large: it is the only compute instance in the fixture
		// whose on-demand terms carry HourlyRateCode, so NodePricing returns a price instead
		// of an error and the sighting is a real one.
		const runningKey = "us-east-2,p3.8xlarge,windows"

		awsTest := &AWS{ValidPricingKeys: map[string]bool{}, ClusterRegion: "us-east-2"}

		populate(t, awsTest, awsTest.pricingKeysToPopulate(map[string]bool{runningKey: true}))
		if awsTest.Pricing[runningKey] == nil {
			t.Fatalf("expected pricing for %q on the first refresh", runningKey)
		}

		// Nodes of that type keep running, but nothing has triggered a download for longer
		// than pricingKeyMemory.
		awsTest.recentPricingKeysLock.Lock()
		awsTest.recentPricingKeys[runningKey] = time.Now().Add(-pricingKeyMemory - time.Minute)
		awsTest.recentPricingKeysLock.Unlock()

		// The cost model prices one of them, which is the sighting that must refresh it.
		node := &awsKey{
			Labels: map[string]string{
				v1.LabelTopologyRegion:     "us-east-2",
				v1.LabelInstanceTypeStable: "p3.8xlarge",
				v1.LabelOSStable:           "windows",
			},
			ProviderID: "aws:///us-east-2b/i-0123456789abcdef0",
		}
		if got := node.Features(); got != runningKey {
			t.Fatalf("test node has key %q, want %q", got, runningKey)
		}
		if _, _, err := awsTest.NodePricing(node); err != nil {
			t.Fatalf("NodePricing: %s", err)
		}

		// Only then does the type scale to zero.
		populate(t, awsTest, awsTest.pricingKeysToPopulate(map[string]bool{}))
		if awsTest.Pricing[runningKey] == nil {
			t.Errorf("pricing for %q was evicted after a quiet period; the memory is measuring time since the last download rather than time since the type was last seen", runningKey)
		}
	})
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
