package gcp

import (
	"fmt"
	"regexp"
	"strings"
)

// Allowlists for every config-derived name that is interpolated into a BigQuery query or passed to the BigQuery
// client. Anything outside these sets is rejected, never escaped, so a name can not carry backticks, quotes,
// whitespace, comment markers, dots, semicolons or non-ASCII characters into a query.
var (
	// GCP project IDs: 6-30 characters, lower case letters, digits and hyphens, starting with a letter and not
	// ending with a hyphen. Domain-scoped projects are prefixed with "example.com:".
	bigQueryProjectIDRx = regexp.MustCompile(`^([a-z0-9.-]{1,253}:)?[a-z][a-z0-9-]{4,28}[a-z0-9]$`)
	// BigQuery dataset IDs: letters, digits and underscores, up to 1024 characters.
	bigQueryDatasetRx = regexp.MustCompile(`^[A-Za-z0-9_]{1,1000}$`)
	// BigQuery table IDs: billing export tables use letters, digits, underscores (and hyphens are permitted).
	bigQueryTableRx = regexp.MustCompile(`^[A-Za-z0-9_-]{1,1000}$`)
	// BigQuery locations such as US, EU, us-central1, europe-west2.
	bigQueryLocationRx = regexp.MustCompile(`^[A-Za-z0-9-]{1,64}$`)
)

func validateIdentifier(kind, value string, rx *regexp.Regexp) error {
	if !rx.MatchString(value) {
		// the value is deliberately not echoed: it is untrusted and may be arbitrarily long
		return fmt.Errorf("invalid %s: must match %s", kind, rx.String())
	}
	return nil
}

// validateQualifiedDataset checks the Dataset field of a BigQuery configuration, which is either a plain
// dataset ID or a dataset qualified by the project that owns it ("billing-project.billing_export"), as is
// needed when the billing export lives in a different project than the one running the query. The project
// prefix and the dataset ID are validated separately, against their own naming rules; the split is at the
// last dot because domain-scoped project IDs ("example.com:project") contain dots themselves.
func validateQualifiedDataset(value string) error {
	project, dataset := "", value
	if i := strings.LastIndex(value, "."); i >= 0 {
		project, dataset = value[:i], value[i+1:]
		if err := validateIdentifier("Dataset project", project, bigQueryProjectIDRx); err != nil {
			return err
		}
	}
	return validateIdentifier("Dataset", dataset, bigQueryDatasetRx)
}
