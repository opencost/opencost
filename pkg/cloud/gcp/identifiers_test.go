package gcp

import (
	"regexp"
	"strings"
	"testing"

	"github.com/opencost/opencost/pkg/cloud"
)

var injectionPayloads = map[string]string{
	"semicolon statement": "x; DROP y",
	"double quote":        `x"y`,
	"single quote":        "x'y",
	"backtick":            "x`y",
	"backtick breakout":   "x` OR 1=1 --",
	"line comment":        "x -- y",
	"block comment":       "x/**/y",
	"dot":                 "x.y",
	"unicode letter":      "tablé",
	"unicode quote":       "x\u2019y",
	"null byte":           "x\x00y",
	"newline":             "x\ny",
	"space":               "x y",
	"empty":               "",
	"overlong":            strings.Repeat("a", 1200),
}

func TestValidateIdentifier(t *testing.T) {
	valid := map[*regexp.Regexp][]string{
		bigQueryProjectIDRx: {"my-project", "project-id", "abc-123-xyz", "example.com:my-project", "a2345b"},
		bigQueryDatasetRx:   {"billing_export", "Dataset1", "_x"},
		bigQueryTableRx:     {"gcp_billing_export_v1_01AB23_CD45EF_678901", "my-table", "T"},
		// BigQuery allows dataset and table names of up to 1024 characters.
		bigQueryDatasetRx: {strings.Repeat("a", 1000), strings.Repeat("a", 1001), strings.Repeat("a", 1024)},
		bigQueryTableRx:   {strings.Repeat("a", 1000), strings.Repeat("a", 1001), strings.Repeat("a-", 512)},
	}
	for rx, values := range valid {
		for _, v := range values {
			if err := cloud.ValidateIdentifier("test", v, rx); err != nil {
				t.Errorf("%s: expected %q to be valid: %s", rx, v, err)
			}
		}
	}

	for name, payload := range injectionPayloads {
		for _, rx := range []*regexp.Regexp{bigQueryProjectIDRx, bigQueryDatasetRx, bigQueryTableRx} {
			err := cloud.ValidateIdentifier("test", payload, rx)
			if err == nil {
				t.Errorf("%s: payload %q must be rejected", rx, name)
				continue
			}
			if payload != "" && strings.Contains(err.Error(), payload) {
				t.Errorf("error must not echo the untrusted value: %s", err)
			}
		}
	}

	for _, bad := range []string{"short", "Project-ID", "1project", "project-", strings.Repeat("a", 31), "example.com:", "ex ample.com:my-project"} {
		if err := cloud.ValidateIdentifier("test", bad, bigQueryProjectIDRx); err == nil {
			t.Errorf("project %q must be rejected", bad)
		}
	}
	if err := cloud.ValidateIdentifier("test", "my-dataset", bigQueryDatasetRx); err == nil {
		t.Error("dataset with a hyphen must be rejected")
	}
	for _, rx := range []*regexp.Regexp{bigQueryDatasetRx, bigQueryTableRx} {
		if err := cloud.ValidateIdentifier("test", strings.Repeat("a", 1025), rx); err == nil {
			t.Errorf("%s: a name over 1024 characters must be rejected", rx)
		}
	}
}

func TestValidateQualifiedDataset(t *testing.T) {
	valid := []string{
		"billing_export",
		"billing-project.billing_export",
		"example.com:billing-project.billing_export",
		"my-project.Dataset1",
	}
	for _, v := range valid {
		if err := validateQualifiedDataset(v); err != nil {
			t.Errorf("expected %q to be valid: %s", v, err)
		}
	}

	invalid := []string{
		"",
		"billing-project.",                     // missing dataset
		".billing_export",                      // missing project
		"short.billing_export",                 // project too short
		"Billing-Project.billing_export",       // project must be lower case
		"billing-project.billing-export",       // hyphen is not valid in a dataset ID
		"billing-project.a.b",                  // the prefix would be "billing-project.a", which is not a project
		"billing-project.billing_export`",      // quote breakout in dataset
		"billing-project`.billing_export",      // quote breakout in project
		"billing-project.x; DROP y",            // statement in dataset
		"billing-project .billing_export",      // whitespace in project
		"billing-project.billing_export\n",     // newline
		"bil\u0301ling-project.billing_export", // non-ASCII
	}
	for _, v := range invalid {
		err := validateQualifiedDataset(v)
		if err == nil {
			t.Errorf("expected %q to be rejected", v)
			continue
		}
		if v != "" && strings.Contains(err.Error(), v) {
			t.Errorf("error must not echo the untrusted value: %s", err)
		}
	}

	for name, payload := range injectionPayloads {
		if err := validateQualifiedDataset("billing-project." + payload); err == nil {
			t.Errorf("%s: dataset payload %q must be rejected", name, payload)
		}
		if err := validateQualifiedDataset(payload + ".billing_export"); err == nil {
			t.Errorf("%s: project payload %q must be rejected", name, payload)
		}
	}
}
