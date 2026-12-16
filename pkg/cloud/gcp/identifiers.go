package gcp

import (
	"regexp"
	"strings"

	"github.com/opencost/opencost/pkg/cloud"
)

// Allowlists for every config-derived name that is interpolated into a BigQuery query. Anything outside these sets
// is rejected, never escaped, so a name can not carry backticks, quotes, whitespace, comment markers, dots,
// semicolons or non-ASCII characters into a query. Values that only reach typed client parameters (the query
// project's location, for example) are not spliced into SQL and are not checked here.
var (
	// GCP project IDs: 6-30 characters, lower case letters, digits and hyphens, starting with a letter and not
	// ending with a hyphen. Domain-scoped projects are prefixed with "example.com:".
	bigQueryProjectIDRx = regexp.MustCompile(`^([a-z0-9.-]{1,253}:)?[a-z][a-z0-9-]{4,28}[a-z0-9]$`)
	// BigQuery dataset IDs: letters, digits and underscores, up to 1024 characters. Go regexps cap a single
	// repetition at 1000, so the length is split across two.
	bigQueryDatasetRx = regexp.MustCompile(`^[A-Za-z0-9_]{1,1000}[A-Za-z0-9_]{0,24}$`)
	// BigQuery table IDs: billing export tables use letters, digits, underscores (and hyphens are permitted), up to
	// 1024 characters.
	bigQueryTableRx = regexp.MustCompile(`^[A-Za-z0-9_-]{1,1000}[A-Za-z0-9_-]{0,24}$`)
)

// validateQualifiedDataset checks the Dataset field of a BigQuery configuration, which is either a plain
// dataset ID or a dataset qualified by the project that owns it ("billing-project.billing_export"), as is
// needed when the billing export lives in a different project than the one running the query. The project
// prefix and the dataset ID are validated separately, against their own naming rules; the split is at the
// last dot because domain-scoped project IDs ("example.com:project") contain dots themselves.
func validateQualifiedDataset(value string) error {
	project, dataset := "", value
	if i := strings.LastIndex(value, "."); i >= 0 {
		project, dataset = value[:i], value[i+1:]
		if err := cloud.ValidateIdentifier("Dataset project", project, bigQueryProjectIDRx); err != nil {
			return err
		}
	}
	return cloud.ValidateIdentifier("Dataset", dataset, bigQueryDatasetRx)
}
