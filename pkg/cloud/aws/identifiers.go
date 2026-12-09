package aws

import (
	"fmt"
	"regexp"
)

// Allowlists for every config- or catalog-derived name that is interpolated into an Athena or S3 Select query,
// or passed to the Athena/S3 APIs. Anything outside these sets is rejected, never escaped, so a name can not
// carry quotes, whitespace, comment markers, semicolons or non-ASCII characters into a query.
var (
	// Glue/Athena database and table names (1-255 chars). Hyphens are valid in Glue names and appear in
	// CUR-generated databases such as athenacurcfn_<report-name>.
	athenaNameRx = regexp.MustCompile(`^[A-Za-z0-9_-]{1,255}$`)
	// Athena data catalog names: up to 127 alphanumeric, underscore, at sign or hyphen characters.
	athenaCatalogRx = regexp.MustCompile(`^[A-Za-z0-9_@-]{1,127}$`)
	// Athena workgroup names: 1-128 characters of letters, numbers, dot, underscore and hyphen.
	athenaWorkgroupRx = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)
	// Athena table columns generated from CUR 1.0 (resource_tags_user_*, resource_tags_aws_*).
	athenaColumnRx = regexp.MustCompile(`^[A-Za-z0-9_]{1,255}$`)
	// S3 bucket names: 3-63 characters (legacy buckets may be longer and use upper case or underscores).
	s3BucketNameRx = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{2,254}$`)
	// Athena output location: optional s3:// scheme, bucket name and optional key prefix.
	athenaOutputLocationRx = regexp.MustCompile(`^(s3://)?[A-Za-z0-9][A-Za-z0-9._-]{2,254}(/[A-Za-z0-9._=@+:,/-]{0,1000})?$`)
	// S3 Select column headers for CUR tag columns (resourceTags/user:<key>). AWS allows Unicode letters and
	// numbers in tag keys (for example "équipe"), plus spaces and + - = . _ : / @. Quotes, backticks,
	// semicolons, backslashes and control characters are not letters or numbers, so none of them can close
	// the quoted identifier.
	s3SelectTagColumnRx = regexp.MustCompile(`^[\p{L}\p{N} _.:/=+@-]{1,300}$`)
)

func validateIdentifier(kind, value string, rx *regexp.Regexp) error {
	if !rx.MatchString(value) {
		// the value is deliberately not echoed: it is untrusted and may be arbitrarily long
		return fmt.Errorf("invalid %s: must match %s", kind, rx.String())
	}
	return nil
}

// quoteAthenaIdentifier validates an Athena database, table or column name and returns it double-quoted.
func quoteAthenaIdentifier(kind, value string, rx *regexp.Regexp) (string, error) {
	if err := validateIdentifier(kind, value, rx); err != nil {
		return "", err
	}
	return `"` + value + `"`, nil
}

// quoteS3SelectColumn validates a CUR column header and returns it as a quoted S3 Select column reference.
func quoteS3SelectColumn(column string) (string, error) {
	if err := validateIdentifier("S3 Select column", column, s3SelectTagColumnRx); err != nil {
		return "", err
	}
	return `s."` + column + `"`, nil
}
