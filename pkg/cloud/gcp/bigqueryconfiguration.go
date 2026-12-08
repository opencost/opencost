package gcp

import (
	"context"
	"fmt"
	"strings"

	"cloud.google.com/go/bigquery"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/util/json"
	"github.com/opencost/opencost/pkg/cloud"
)

type BigQueryConfiguration struct {
	ProjectID            string     `json:"projectID"`
	Dataset              string     `json:"dataset"`
	Table                string     `json:"table"`
	ExcludePartitionTime bool       `json:"excludePartitionTime"`
	Location             string     `json:"location"`
	QueryProjectID       string     `json:"queryProjectID"`
	Authorizer           Authorizer `json:"authorizer"`
}

func (bqc *BigQueryConfiguration) Validate() error {

	if bqc.Authorizer == nil {
		return fmt.Errorf("BigQueryConfig: missing configurer")
	}

	err := bqc.Authorizer.Validate()
	if err != nil {
		return fmt.Errorf("BigQueryConfig: issue with GCP Authorizer: %s", err.Error())
	}

	if bqc.ProjectID == "" {
		return fmt.Errorf("BigQueryConfig: missing ProjectID")
	}

	if bqc.Dataset == "" {
		return fmt.Errorf("BigQueryConfig: missing Dataset")
	}

	if bqc.Table == "" {
		return fmt.Errorf("BigQueryConfig: missing Table")
	}

	// Validate that names which end up in queries or client calls are well-formed
	if err := validateIdentifier("ProjectID", bqc.ProjectID, bigQueryProjectIDRx); err != nil {
		return fmt.Errorf("BigQueryConfig: %w", err)
	}

	if bqc.QueryProjectID != "" {
		if err := validateIdentifier("QueryProjectID", bqc.QueryProjectID, bigQueryProjectIDRx); err != nil {
			return fmt.Errorf("BigQueryConfig: %w", err)
		}
	}

	if bqc.Location != "" {
		if err := validateIdentifier("Location", bqc.Location, bigQueryLocationRx); err != nil {
			return fmt.Errorf("BigQueryConfig: %w", err)
		}
	}

	if _, err := bqc.QuotedBillingTable(); err != nil {
		return fmt.Errorf("BigQueryConfig: %w", err)
	}

	return nil
}

func (bqc *BigQueryConfiguration) Equals(config cloud.Config) bool {
	if config == nil {
		return false
	}
	thatConfig, ok := config.(*BigQueryConfiguration)
	if !ok {
		return false
	}

	if bqc.Authorizer != nil {
		if !bqc.Authorizer.Equals(thatConfig.Authorizer) {
			return false
		}
	} else {
		if thatConfig.Authorizer != nil {
			return false
		}
	}

	if bqc.ProjectID != thatConfig.ProjectID {
		return false
	}

	if bqc.Dataset != thatConfig.Dataset {
		return false
	}

	if bqc.Table != thatConfig.Table {
		return false
	}

	if bqc.Location != thatConfig.Location {
		return false
	}

	bqcEffective := bqc.QueryProjectID
	if bqcEffective == "" {
		bqcEffective = bqc.ProjectID
	}
	thatEffective := thatConfig.QueryProjectID
	if thatEffective == "" {
		thatEffective = thatConfig.ProjectID
	}
	if bqcEffective != thatEffective {
		return false
	}

	if bqc.ExcludePartitionTime != thatConfig.ExcludePartitionTime {
		return false
	}

	return true
}

func (bqc *BigQueryConfiguration) Sanitize() cloud.Config {
	return &BigQueryConfiguration{
		ProjectID:            bqc.ProjectID,
		Dataset:              bqc.Dataset,
		Table:                bqc.Table,
		Location:             bqc.Location,
		ExcludePartitionTime: bqc.ExcludePartitionTime,
		QueryProjectID:       bqc.QueryProjectID,
		Authorizer:           bqc.Authorizer.Sanitize().(Authorizer),
	}
}

// Key uses the Usage Project Id as the Provider Key for GCP
func (bqc *BigQueryConfiguration) Key() string {
	return fmt.Sprintf("%s/%s", bqc.ProjectID, bqc.GetBillingDataDataset())
}

func (bqc *BigQueryConfiguration) Provider() string {
	return opencost.GCPProvider
}

func (bqc *BigQueryConfiguration) GetBillingDataDataset() string {
	return fmt.Sprintf("%s.%s", bqc.Dataset, bqc.Table)
}

// QuotedBillingTable returns the billing table reference as a backtick-quoted BigQuery identifier, for use in a
// FROM clause. Dataset (optionally qualified by its project) and table are checked against the BigQuery naming
// rules first, so none of them can contain a backtick or any other character that would end the quoted identifier.
func (bqc *BigQueryConfiguration) QuotedBillingTable() (string, error) {
	if err := validateQualifiedDataset(bqc.Dataset); err != nil {
		return "", err
	}
	if err := validateIdentifier("Table", bqc.Table, bigQueryTableRx); err != nil {
		return "", err
	}
	return "`" + bqc.GetBillingDataDataset() + "`", nil
}

// redact removes the service account key, if the Authorizer holds one, from the message of err.
func (bqc *BigQueryConfiguration) redact(err error) error {
	if key, ok := bqc.Authorizer.(*ServiceAccountKey); ok {
		return cloud.RedactSecrets(err, key.secrets()...)
	}
	return err
}

func (bqc *BigQueryConfiguration) GetBigQueryClient(ctx context.Context) (*bigquery.Client, error) {
	clientOpts, err := bqc.Authorizer.CreateGCPClientOptions()
	if err != nil {
		return nil, bqc.redact(err)
	}

	queryProjectID := bqc.QueryProjectID
	if queryProjectID == "" {
		queryProjectID = bqc.ProjectID
	}

	client, err := bigquery.NewClient(ctx, queryProjectID, clientOpts...)
	if err != nil {
		return nil, bqc.redact(err)
	}

	client.Location = bqc.Location

	return client, nil
}

// UnmarshalJSON assumes data is save as an BigQueryConfigurationDTO
func (bqc *BigQueryConfiguration) UnmarshalJSON(b []byte) error {
	var f interface{}
	err := json.Unmarshal(b, &f)
	if err != nil {
		return cloud.RedactJSONError(err)
	}

	fmap := f.(map[string]interface{})

	projectID, err := cloud.GetInterfaceValue[string](fmap, "projectID")
	if err != nil {
		return fmt.Errorf("BigQueryConfiguration: FromInterface: %s", err.Error())
	}
	bqc.ProjectID = projectID

	dataset, err := cloud.GetInterfaceValue[string](fmap, "dataset")
	if err != nil {
		return fmt.Errorf("BigQueryConfiguration: FromInterface: %s", err.Error())
	}
	bqc.Dataset = dataset

	table, err := cloud.GetInterfaceValue[string](fmap, "table")
	if err != nil {
		return fmt.Errorf("BigQueryConfiguration: FromInterface: %s", err.Error())
	}
	bqc.Table = table

	if _, ok := fmap["location"]; ok {
		location, err := cloud.GetInterfaceValue[string](fmap, "location")
		if err != nil {
			return fmt.Errorf("BigQueryConfiguration: FromInterface: %s", err.Error())
		}
		bqc.Location = location
	}

	if _, ok := fmap["excludePartitionTime"]; ok {
		excludePartitionTime, err := cloud.GetInterfaceValue[bool](fmap, "excludePartitionTime")
		if err != nil {
			return fmt.Errorf("BigQueryConfiguration: FromInterface: %s", err.Error())
		}
		bqc.ExcludePartitionTime = excludePartitionTime
	}

	if _, ok := fmap["queryProjectID"]; ok {
		queryProjectID, err := cloud.GetInterfaceValue[string](fmap, "queryProjectID")
		if err != nil {
			return fmt.Errorf("BigQueryConfiguration: UnmarshalJSON: %w", err)
		}
		bqc.QueryProjectID = queryProjectID
	}

	authAny, ok := fmap["authorizer"]
	if !ok {
		return fmt.Errorf("StorageConfiguration: UnmarshalJSON: missing authorizer")
	}
	authorizer, err := cloud.AuthorizerFromInterface(authAny, SelectAuthorizerByType)
	if err != nil {
		return fmt.Errorf("StorageConfiguration: UnmarshalJSON: %s", err.Error())
	}
	bqc.Authorizer = authorizer
	return nil
}

func ConvertBigQueryConfigToConfig(bqc BigQueryConfig) cloud.KeyedConfig {
	if bqc.IsEmpty() {
		return nil
	}

	BillingDataDataset := strings.Split(bqc.BillingDataDataset, ".")
	dataset := BillingDataDataset[0]
	var table string
	if len(BillingDataDataset) > 1 {
		table = BillingDataDataset[1]
	}

	bigQueryConfiguration := &BigQueryConfiguration{
		ProjectID:            bqc.ProjectID,
		Dataset:              dataset,
		Table:                table,
		ExcludePartitionTime: bqc.ExcludePartitionTime,
		Authorizer:           &WorkloadIdentity{}, // Default to WorkloadIdentity
	}

	if len(bqc.Key) != 0 {
		bigQueryConfiguration.Authorizer = &ServiceAccountKey{
			Key: bqc.Key,
		}
	}

	return bigQueryConfiguration
}
