package aws

import (
	"regexp"
	"strings"
	"testing"

	"github.com/opencost/opencost/pkg/cloud"
)

// injectionPayloads are values that must never reach a query. Entries in commentOnly are made of characters that
// are individually allowed by some allowlists ("-", "/", "."), so only the quote-bearing payloads are asserted
// against every allowlist.
var injectionPayloads = map[string]string{
	"semicolon statement": "x; DROP TABLE y",
	"double quote":        `x"y`,
	"single quote":        "x'y",
	"quote breakout":      `x" OR "1"="1`,
	"literal breakout":    "x' OR '1'='1",
	"line comment":        "x -- y",
	"block comment":       "x/**/y",
	"backtick":            "x`y",
	"unicode letter":      "tablé",
	"unicode quote":       "x\u2019y",
	"null byte":           "x\x00y",
	"newline":             "x\ny",
	"space":               "x y",
	"parenthesis":         "x)",
	"empty":               "",
	"overlong":            strings.Repeat("a", 1200),
}

func TestValidateIdentifier(t *testing.T) {
	valid := map[*regexp.Regexp][]string{
		athenaNameRx:        {"database", "my_table", "athenacurcfn_my-report", "T1", strings.Repeat("a", 255)},
		athenaColumnRx:      {"resource_tags_user_team", "resource_tags_aws_eks_cluster_name"},
		s3SelectTagColumnRx: {"resourceTags/user:team", "resourceTags/user:kubernetes.io/name", "resourceTags/aws:eks:cluster-name", "resourceTags/user:a b", "resourceTags/user:\u00e9quipe", "resourceTags/user:a\u00a0b", "resourceTags/user:a\u3000b"},
	}
	for rx, values := range valid {
		for _, v := range values {
			if err := cloud.ValidateIdentifier("test", v, rx); err != nil {
				t.Errorf("%s: expected %q to be valid: %s", rx, v, err)
			}
		}
	}

	allowlists := []*regexp.Regexp{athenaNameRx, athenaColumnRx}
	for name, payload := range injectionPayloads {
		for _, rx := range allowlists {
			err := cloud.ValidateIdentifier("test", payload, rx)
			if err == nil {
				t.Errorf("%s: payload %q (%s) must be rejected", rx, name, name)
				continue
			}
			if payload != "" && strings.Contains(err.Error(), payload) {
				t.Errorf("error must not echo the untrusted value: %s", err)
			}
		}
		// S3 Select tag columns allow "/", " " and Unicode letters as part of AWS tag keys, but not quotes or the rest
		if name == "block comment" || name == "space" || name == "line comment" || name == "unicode letter" {
			continue
		}
		if err := cloud.ValidateIdentifier("test", payload, s3SelectTagColumnRx); err == nil {
			t.Errorf("s3 select column: payload %q (%s) must be rejected", name, name)
		}
	}

}

func TestQuoteAthenaIdentifier(t *testing.T) {
	got, err := quoteAthenaIdentifier("table", "my-table_1", athenaNameRx)
	if err != nil || got != `"my-table_1"` {
		t.Errorf("got %q, %v", got, err)
	}
	// Hyphens are valid in Glue names, so "--" passes the allowlist; quoting keeps it from starting a comment.
	if got, err := quoteAthenaIdentifier("table", "cur--x", athenaNameRx); err != nil || got != `"cur--x"` {
		t.Errorf("got %q, %v; want the name quoted", got, err)
	}
	for name, payload := range injectionPayloads {
		if got, err := quoteAthenaIdentifier("table", payload, athenaNameRx); err == nil {
			t.Errorf("%s: payload %q must be rejected, got %q", name, payload, got)
		}
	}
}

func TestQuoteS3SelectColumn(t *testing.T) {
	got, err := quoteS3SelectColumn("resourceTags/user:team")
	if err != nil || got != `s."resourceTags/user:team"` {
		t.Errorf("got %q, %v", got, err)
	}
	// AWS allows Unicode letters and digits in tag keys, which must keep working.
	for _, good := range []string{"resourceTags/user:a\u00a0b", "resourceTags/user:a\u2003b", "resourceTags/user:\u00e9quipe", "resourceTags/user:\u56e2\u961f", "resourceTags/user:\u041a\u043e\u043c\u0430\u043d\u0434\u0430", "resourceTags/user:team 2/\u00fcber"} {
		got, err := quoteS3SelectColumn(good)
		if err != nil || got != `s."`+good+`"` {
			t.Errorf("column %q must be accepted, got %q, %v", good, got, err)
		}
	}
	for _, bad := range []string{`resourceTags/user:x" OR s."a`, "resourceTags/user:x'", "resourceTags/user:x;", "", "resourceTags/user:x\u2019y", "resourceTags/user:x\u201dy", "resourceTags/user:x\\y", "resourceTags/user:x\ty", "resourceTags/user:" + strings.Repeat("a", 300)} {
		if got, err := quoteS3SelectColumn(bad); err == nil {
			t.Errorf("column %q must be rejected, got %q", bad, got)
		}
	}
}
