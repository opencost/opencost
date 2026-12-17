package aws

import (
	"bytes"
	"encoding/csv"
	"io"
	"slices"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/athena/types"
	"github.com/opencost/opencost/core/pkg/opencost"
)

// The fuzz targets in this file are self-contained, so that tools which build them outside
// of "go test" do not need the package's other test files.

var (
	fuzzCURStart = time.Date(2024, time.August, 25, 0, 0, 0, 0, time.UTC)
	fuzzCUREnd   = time.Date(2024, time.September, 5, 0, 0, 0, 0, time.UTC)
)

// fuzzS3SelectColumns derives the selected columns from a CUR header the way
// S3SelectIntegration.GetCloudCost does.
func fuzzS3SelectColumns(header []string) (selectColumns, userLabelColumns, awsLabelColumns []string) {
	allColumns := map[string]struct{}{}
	for _, h := range header {
		allColumns[h] = struct{}{}
	}

	selectColumns = []string{
		S3SelectStartDate,
		S3SelectBillPayerAccountID,
		S3SelectAccountID,
		S3SelectResourceID,
		S3SelectItemType,
		S3SelectProductCode,
		S3SelectUsageType,
		S3SelectRegionCode,
		S3SelectAvailabilityZone,
		S3SelectListCost,
	}
	for _, optional := range []string{S3SelectNetCost, S3SelectRICost, S3SelectNetRICost, S3SelectSPCost, S3SelectNetSPCost} {
		if _, ok := allColumns[optional]; ok {
			selectColumns = append(selectColumns, optional)
		}
	}

	tagColumns, userLabelColumns, awsLabelColumns := s3SelectTagColumns("fuzz", allColumns)
	// Sort the map-ordered tag columns, so that an input always selects the same layout.
	slices.Sort(tagColumns)
	slices.Sort(userLabelColumns)
	slices.Sort(awsLabelColumns)
	selectColumns = append(selectColumns, tagColumns...)

	return selectColumns, userLabelColumns, awsLabelColumns
}

// FuzzS3SelectCURCSV reads a CUR header line followed by S3 Select result rows.
func FuzzS3SelectCURCSV(f *testing.F) {
	header := "identity/LineItemId,bill/PayerAccountId,lineItem/UsageAccountId,lineItem/LineItemType,lineItem/UsageStartDate,lineItem/ProductCode,lineItem/ResourceId,lineItem/UsageType,product/regionCode,lineItem/AvailabilityZone,lineItem/UnblendedCost,resourceTags/user:team,resourceTags/aws:eks:cluster-name\n"
	for _, rows := range []string{
		"",
		// Columns: start, payer, account, resource, type, product, usage type, region, zone, list cost, then the tag columns in sorted order.
		`2024-09-01T00:00:00Z,111111111111,222222222222,i-0123456789abcdef0,Usage,AmazonEC2,USE1-BoxUsage:m5.large,us-east-1,us-east-1a,0.096,my-cluster,platform` + "\n",
		`2024-09-02T00:00:00Z,111111111111,222222222222,arn:aws:elasticloadbalancing:us-east-1:222222222222:loadbalancer/app/my-lb/50dc6c495c0c9188,DiscountedUsage,AWSELB,USE1-LoadBalancerUsage,us-east-1,,0.0225,,` + "\n" +
			`2024-09-02T00:00:00Z,111111111111,222222222222,,EdpDiscount,AmazonEKS,USE1-AmazonEKS-Hours:perCluster,us-east-1,,-0.01,my-cluster,` + "\n",
		`not-a-date,111111111111,222222222222,vol-1,SavingsPlanCoveredUsage,AmazonFSx,USE1-EBS:VolumeUsage.gp3,us-east-1,us-east-1b,not-a-number,,` + "\n",
	} {
		f.Add([]byte(header + rows))
	}
	f.Add([]byte("lineItem/UsageStartDate,\"resourceTags/user:\"\"quoted\"\"\",resourceTags/user:équipe,resourceTags/aws:createdBy\n"))

	f.Fuzz(func(t *testing.T, data []byte) {
		reader := csv.NewReader(bytes.NewReader(data))
		header, err := reader.Read()
		if err != nil {
			return
		}
		selectColumns, userLabelColumns, awsLabelColumns := fuzzS3SelectColumns(header)
		columnIndexes := map[string]int{}
		for i, column := range selectColumns {
			columnIndexes[column] = i
		}

		ccsr, err := opencost.NewCloudCostSetRange(fuzzCURStart, fuzzCUREnd, opencost.AccumulateOptionDay, "fuzz")
		if err != nil {
			t.Fatalf("NewCloudCostSetRange: %v", err)
		}

		// S3 Select returns every selected column in every record, so the rows that follow
		// the header are read with that width.
		reader.FieldsPerRecord = len(selectColumns)
		for {
			row, err := reader.Read()
			if err == io.EOF {
				return
			}
			if err != nil {
				continue
			}
			cc, err := s3RowToCloudCost(row, columnIndexes, userLabelColumns, awsLabelColumns)
			if err != nil {
				continue
			}
			ccsr.LoadCloudCost(cc)
		}
	})
}

// fuzzAthenaIndexes matches a CUR 2.0 query, which reads resource tags as one JSON column.
var fuzzAthenaIndexes = AthenaQueryIndexes{
	ColumnIndexes: map[string]int{
		"ListCostColumn":                   0,
		"NetCostColumn":                    1,
		"AmortizedNetCostColumn":           2,
		"AmortizedCostColumn":              3,
		"IsK8sColumn":                      4,
		AthenaDateTruncColumn:              5,
		"line_item_resource_id":            6,
		"bill_payer_account_id":            7,
		"line_item_usage_account_id":       8,
		"line_item_product_code":           9,
		"line_item_usage_type":             10,
		"product_region_code":              11,
		"line_item_availability_zone":      12,
		AthenaResourceTagsCastToJsonColumn: 13,
	},
	TagColumns:             []string{},
	AWSTagColumns:          []string{},
	ListCostColumn:         "ListCostColumn",
	NetCostColumn:          "NetCostColumn",
	AmortizedNetCostColumn: "AmortizedNetCostColumn",
	AmortizedCostColumn:    "AmortizedCostColumn",
	IsK8sColumn:            "IsK8sColumn",
}

func FuzzAthenaRowResourceTags(f *testing.F) {
	for _, s := range []struct{ resourceID, productCode, usageType, resourceTags string }{
		{"i-0123456789abcdef0", "AmazonEC2", "USE1-BoxUsage:m5.large", `{"user_team":"platform","aws_eks_cluster_name":"my-cluster"}`},
		{"arn:aws:eks:us-east-1:222222222222:cluster/my-cluster", "AmazonEKS", "USE1-AmazonEKS-Hours:perCluster", `{"user_kubernetes_io_created_for_pvc_name":"data","user_":"","aws_createdBy":"x"}`},
		{"arn:aws:elasticloadbalancing:us-east-1:222222222222:loadbalancer/app/my-lb/50dc6c495c0c9188", "AWSELB", "USE1-LoadBalancerUsage", `{}`},
		{"fs-0123456789abcdef0", "AmazonFSx", "USE1-Storage", `null`},
		{"", "AmazonEKS", "USE1-AmazonEKS-vCPU-Hours:perCPU", `{"user_team":1,"user_x":{"y":"z"}}`},
		{"/", "", "", `{"unterminated":`},
	} {
		f.Add(s.resourceID, s.productCode, s.usageType, s.resourceTags)
	}

	f.Fuzz(func(t *testing.T, resourceID, productCode, usageType, resourceTags string) {
		values := []string{"1", "2", "3", "4", "true", "2024-09-01 00:00:00.000", resourceID, "111111111111", "222222222222", productCode, usageType, "us-east-1", "us-east-1a", resourceTags}
		data := make([]types.Datum, len(values))
		for i := range values {
			data[i] = types.Datum{VarCharValue: &values[i]}
		}

		_, _ = athenaRowToCloudCost(types.Row{Data: data}, fuzzAthenaIndexes)
	})
}
