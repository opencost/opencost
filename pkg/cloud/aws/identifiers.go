package aws

import (
	"regexp"

	"github.com/opencost/opencost/pkg/cloud"
)

// Allowlists for every config- or catalog-derived name that is interpolated into an Athena or S3 Select query.
// Anything outside these sets is rejected, never escaped, so a name can not carry quotes, whitespace, comment
// markers, semicolons or non-ASCII characters into a query. Values that only reach typed API parameters (the
// Athena catalog, workgroup and output location, the S3 bucket) are not spliced into SQL and are not checked here.
var (
	// Glue/Athena database and table names (1-255 chars). Hyphens are valid in Glue names and appear in
	// CUR-generated databases such as athenacurcfn_<report-name>.
	athenaNameRx = regexp.MustCompile(`^[A-Za-z0-9_-]{1,255}$`)
	// Athena table columns generated from CUR 1.0 (resource_tags_user_*, resource_tags_aws_*). The report normalizes
	// tag keys to lower case letters, digits and underscores when it builds these column names, so the Unicode
	// characters a tag key may hold never appear in them.
	athenaColumnRx = regexp.MustCompile(`^[A-Za-z0-9_]{1,255}$`)
	// S3 Select column headers for CUR tag columns (resourceTags/user:<key>). This is the AWS tag key grammar:
	// Unicode letters, numbers and separators (for example "équipe", or a no-break space) plus + - = . _ : / @.
	// Quotes, backticks, semicolons, backslashes and control characters are none of those, so none of them can
	// close the quoted identifier.
	s3SelectTagColumnRx = regexp.MustCompile(`^[\p{L}\p{N}\p{Z}_.:/=+@-]{1,300}$`)
)

// quoteAthenaIdentifier validates an Athena database, table or column name and returns it double-quoted.
func quoteAthenaIdentifier(kind, value string, rx *regexp.Regexp) (string, error) {
	if err := cloud.ValidateIdentifier(kind, value, rx); err != nil {
		return "", err
	}
	return `"` + value + `"`, nil
}

// quoteS3SelectColumn validates a CUR column header and returns it as a quoted S3 Select column reference.
func quoteS3SelectColumn(column string) (string, error) {
	if err := cloud.ValidateIdentifier("S3 Select column", column, s3SelectTagColumnRx); err != nil {
		return "", err
	}
	return `s."` + column + `"`, nil
}
