package costmodel

import (
	"strings"
	"testing"

	"github.com/opencost/opencost/pkg/cloud"
)

func TestRedactSecrets(t *testing.T) {
	const pemBody = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7"

	tests := []struct {
		name string
		in   string
		// secret must not survive; keep must survive
		secret string
		keep   string
	}{
		{
			name:   "pem block with real newlines",
			in:     "auth failed: -----BEGIN PRIVATE KEY-----\n" + pemBody + "\n-----END PRIVATE KEY----- while loading",
			secret: pemBody,
			keep:   "while loading",
		},
		{
			name:   "rsa pem block",
			in:     "-----BEGIN RSA PRIVATE KEY-----\n" + pemBody + "\n-----END RSA PRIVATE KEY-----",
			secret: pemBody,
		},
		{
			name:   "truncated pem block without end marker",
			in:     "bad key -----BEGIN PRIVATE KEY-----\n" + pemBody,
			secret: pemBody,
			keep:   "bad key",
		},
		{
			name:   "service account json with escaped newlines",
			in:     `{"type":"service_account","private_key_id":"abcdef0123","private_key":"-----BEGIN PRIVATE KEY-----\n` + pemBody + `\n-----END PRIVATE KEY-----\n","client_email":"sa@p.iam.gserviceaccount.com"}`,
			secret: pemBody,
			keep:   "sa@p.iam.gserviceaccount.com",
		},
		{
			name:   "private_key_id",
			in:     `{"private_key_id":"abcdef0123456789"}`,
			secret: "abcdef0123456789",
		},
		{
			name:   "client_secret form value",
			in:     "oauth2: cannot fetch token: client_secret=s3cr3t-Value~1 grant_type=client_credentials",
			secret: "s3cr3t-Value~1",
			keep:   "grant_type=client_credentials",
		},
		{
			name:   "client secret in json",
			in:     `{"clientSecret": "s3cr3t-Value~1", "tenantId": "t-1"}`,
			secret: "s3cr3t-Value~1",
			keep:   "t-1",
		},
		{
			name:   "json escaped into a string",
			in:     `unmarshal {\"client_secret\": \"s3cr3t-Value~1\", \"tenant\": \"t-1\"}`,
			secret: "s3cr3t-Value~1",
			keep:   "t-1",
		},
		{
			name:   "azure storage connection string",
			in:     "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=Zm9vYmFyKzAxMi9hYmM=;EndpointSuffix=core.windows.net",
			secret: "Zm9vYmFyKzAxMi9hYmM=",
			keep:   "AccountName=acct",
		},
		{
			name:   "sas token in url",
			in:     "GET https://acct.blob.core.windows.net/c/b?sv=2021-06-08&se=2030-01-01&sig=AbCd%2BEfGh%3D&sp=r failed",
			secret: "AbCd%2BEfGh%3D",
			keep:   "failed",
		},
		{
			name:   "sas token parameter",
			in:     "invalid sas=sv=2021&sig=Zm9v",
			secret: "Zm9v",
		},
		{
			name:   "bearer token",
			in:     "401 from api: Authorization: Bearer abc.DEF-123_xyz~+/= rejected",
			secret: "abc.DEF-123_xyz",
			keep:   "rejected",
		},
		{
			name:   "bearer after a token key",
			in:     "token: Bearer abc123def",
			secret: "abc123def",
		},
		{
			name:   "aws access key id",
			in:     "InvalidClientTokenId for AKIAIOSFODNN7EXAMPLE in us-east-1",
			secret: "AKIAIOSFODNN7EXAMPLE",
			keep:   "us-east-1",
		},
		{
			name:   "aws secret access key",
			in:     "aws_secret_access_key=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY region=us-east-1",
			secret: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
			keep:   "region=us-east-1",
		},
		{
			name:   "google oauth access token",
			in:     "Get \"https://x\": token ya29.a0AfH6SMBxYz-123_abc invalid",
			secret: "ya29.a0AfH6SMBxYz-123_abc",
		},
		{
			name:   "jwt",
			in:     "bad jwt eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0In0.c2lnbmF0dXJl end",
			secret: "eyJhbGciOiJIUzI1NiJ9",
			keep:   "end",
		},
		{
			name:   "api key",
			in:     "request failed: api_key=AIzaSyD-9tSrke72PouQMnMX-a7eZSW0jkFMBWY&x=1",
			secret: "AIzaSyD-9tSrke72PouQMnMX-a7eZSW0jkFMBWY",
			keep:   "x=1",
		},
		{
			name:   "quoted value with a space is removed completely",
			in:     `{"password":"first second"}`,
			secret: "second",
		},
		{
			name:   "quoted value with a semicolon and ampersand",
			in:     `login failed: password="abc;def&ghi" host=db1`,
			secret: "ghi",
			keep:   "host=db1",
		},
		{
			name:   "quoted value with an escaped quote",
			in:     `{"client_secret":"abc\"def ghi","tenant":"t-1"}`,
			secret: "ghi",
			keep:   "t-1",
		},
		{
			name:   "single quoted value",
			in:     "secret='two words' next",
			secret: "words",
			keep:   "next",
		},
		{
			name:   "json escaped into a string, value with a space",
			in:     `unmarshal {\"password\": \"first second\", \"tenant\": \"t-1\"}`,
			secret: "second",
			keep:   "t-1",
		},
		{
			name:   "prefixed secret names",
			in:     "AZURE_CLIENT_SECRET=hunter2-value db.password=other-value",
			secret: "hunter2-value",
		},
		{
			name: "pagination token is not a credential",
			in:   "listing failed: next_page_token=abc123 after 5 pages",
			keep: "next_page_token=abc123 after 5 pages",
		},
		{
			name: "counters that merely contain the word token",
			in:   "rate limited: tokens: 5, max_tokens=100, token_count=7",
			keep: "rate limited: tokens: 5, max_tokens=100, token_count=7",
		},
		{
			name:   "a bare token key is still a credential",
			in:     `request failed token=abc123 retry=1`,
			secret: "abc123",
			keep:   "retry=1",
		},
		{
			name: "ordinary error is untouched",
			in:   "error downloading pricing data: Get \"https://pricing.example.com/aws\": context deadline exceeded (assigned design signal)",
			keep: "error downloading pricing data: Get \"https://pricing.example.com/aws\": context deadline exceeded (assigned design signal)",
		},
		{
			name: "empty",
			in:   "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := RedactSecrets(tt.in)
			if tt.secret != "" && strings.Contains(got, tt.secret) {
				t.Errorf("secret %q survived redaction: %q", tt.secret, got)
			}
			if tt.keep != "" && !strings.Contains(got, tt.keep) {
				t.Errorf("expected %q to survive redaction, got %q", tt.keep, got)
			}
			if tt.secret != "" && !strings.Contains(got, cloud.Redacted) {
				t.Errorf("expected a %s marker in %q", cloud.Redacted, got)
			}
			if again := RedactSecrets(got); again != got {
				t.Errorf("redaction is not idempotent: %q -> %q", got, again)
			}
		})
	}
}
