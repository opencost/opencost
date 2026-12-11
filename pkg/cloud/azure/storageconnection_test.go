package azure

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/stretchr/testify/require"

	"github.com/opencost/opencost/core/pkg/env"
	pkgenv "github.com/opencost/opencost/pkg/env"
)

func TestDeleteFilesOlderThanRetention(t *testing.T) {
	testCases := []struct {
		name     string
		pre      func()
		files    map[string]time.Duration
		deleted  int
		expected string
	}{
		{
			name: "Ensure the default value of '2' works",
			files: map[string]time.Duration{
				"today.gz":        1 * 24 * time.Hour,
				"yesterday.gz":    1.5 * 24 * time.Hour,
				"two_days_ago.gz": 3 * 24 * time.Hour,
			},
			deleted:  1,
			expected: "today.gz,yesterday.gz",
		},
		{
			name: "Ensure the a value of 7 works",
			pre: func() {
				env.Set(pkgenv.CloudCostPvRetentionEnvVar, "7")
			},
			files: map[string]time.Duration{
				"today.gz":        1 * 24 * time.Hour,
				"yesterday.gz":    1.5 * 24 * time.Hour,
				"two_days_ago.gz": 3 * 24 * time.Hour,
			},
			deleted:  0,
			expected: "today.gz,yesterday.gz,two_days_ago.gz",
		},
		{
			name: "Ensure the a value of 7 works",
			pre: func() {
				env.Set(pkgenv.CloudCostPvRetentionEnvVar, "7")
			},
			files: map[string]time.Duration{
				"today.gz":        1 * 24 * time.Hour,
				"yesterday.gz":    1.5 * 24 * time.Hour,
				"two_days_ago.gz": 3 * 24 * time.Hour,
				"old_file.gz":     8 * 24 * time.Hour,
			},
			deleted:  1,
			expected: "today.gz,yesterday.gz,two_days_ago.gz",
		},
	}
	for _, tt := range testCases {
		if tt.pre != nil {
			tt.pre()
		}
		tmpDir, err := os.MkdirTemp("", "test-delete-files")
		if err != nil {
			t.Errorf("Failed to make temp directory: %v", err)
		}
		defer os.RemoveAll(tmpDir)
		for name, days := range tt.files {
			confPath := filepath.Join(tmpDir, name)
			err = os.WriteFile(confPath, []byte(`{"status": "ok"}`), 0644)
			if err != nil {
				t.Errorf("Failed to write file inside temp directory: %v", err)
			}
			modTime := time.Now().Add(-days)
			err = os.Chtimes(confPath, modTime, modTime)
			if err != nil {
				t.Errorf("Failed to set modification time for file: %v", err)
			}
		}

		sc := &StorageConnection{}
		cleaned, err := sc.deleteFilesOlderThanRetention(tmpDir)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(cleaned) != tt.deleted {
			t.Errorf("deleteFilesOlderThanRetention() cleaned %d files, want %d", len(cleaned), tt.deleted)
		}
	}
}

func TestValidateBlobServiceURL(t *testing.T) {
	valid := []struct{ in, host string }{
		{"https://myaccount.blob.core.windows.net/", "myaccount.blob.core.windows.net"},
		{"https://myaccount.blob.core.windows.net", "myaccount.blob.core.windows.net"},
		{"https://myaccount.blob.core.windows.net/container/path/file.csv?sv=2020&sig=abc", "myaccount.blob.core.windows.net"},
		{"https://MyAccount.Blob.Core.Windows.NET/", "myaccount.blob.core.windows.net"},
		{"HTTPS://myaccount.blob.core.windows.net/", "myaccount.blob.core.windows.net"},
		{"https://gov1.blob.core.usgovcloudapi.net/", "gov1.blob.core.usgovcloudapi.net"},
		{"https://cn-acct.blob.core.chinacloudapi.cn/", "cn-acct.blob.core.chinacloudapi.cn"},
		{"https://x.blob.core.windows.net/", "x.blob.core.windows.net"},
	}
	for _, tc := range valid {
		u, err := validateBlobServiceURL(tc.in)
		require.NoError(t, err, tc.in)
		require.Equal(t, tc.host, u.Host, tc.in)
	}

	invalid := []string{
		"",
		"evil.com/.blob.core.windows.net",
		"https://evil.com/.blob.core.windows.net",
		"https://evil.com/x.blob.core.windows.net/",
		"https://evil.com/?x=.blob.core.windows.net",
		"https://evil.com#.blob.core.windows.net",
		"x.blob.core.windows.net.evil.com",
		"https://x.blob.core.windows.net.evil.com/",
		"https://x@evil.com",
		"https://x@evil.com/",
		"https://x.blob.core.windows.net@evil.com/",
		"https://user:pass@x.blob.core.windows.net/",
		"https://user@x.blob.core.windows.net/",
		"https://evil.com\\@x.blob.core.windows.net/",
		"https://x.blob.core.windows.net\\.evil.com/",
		"https://evil.com/\\x.blob.core.windows.net/",
		"https://x.blob.core.windows.net./",
		"https://x.blob.core.windows.net.",
		"https://X.BLOB.CORE.WINDOWS.NET.EVIL.COM/",
		"https://x.blob.core.windows.net:8443/",
		"https://x.blob.core.windows.net:443/",
		"https://x.blob.core.windows.net:/",
		"http://x.blob.core.windows.net/",
		"ftp://x.blob.core.windows.net/",
		"//x.blob.core.windows.net/",
		"x.blob.core.windows.net",
		"https://blob.core.windows.net/",
		"https://.blob.core.windows.net/",
		"https://a.b.blob.core.windows.net/",
		"https://evil.com.blob.core.windows.net/",
		"https://-x.blob.core.windows.net/",
		"https://x_y.blob.core.windows.net/",
		"https://xblob.core.windows.net/",
		"https://x.blob.core.windows.net.cn/",
		"https://x.dfs.core.windows.net/",
		"https://127.0.0.1/",
		"https://[::1]/",
		"https://x.blob.core.windows.net/\n",
		"https://x.blob.core.windows.net/ ",
		" https://x.blob.core.windows.net/",
		"https://x.blob.core.windows.net/\x00",
		"https://%78.blob.core.windows.net@evil.com/",
		"https://evil.com%2f.blob.core.windows.net/",
	}
	for _, in := range invalid {
		_, err := validateBlobServiceURL(in)
		require.Error(t, err, "%q must be rejected", in)
	}

	t.Run("error never echoes the URL", func(t *testing.T) {
		_, err := validateBlobServiceURL("https://evil.com/x?sig=SUPERSECRET")
		require.Error(t, err)
		require.NotContains(t, err.Error(), "SUPERSECRET")
	})
}

func TestGetBlobURLTemplateProducesAllowedHosts(t *testing.T) {
	for _, cloudName := range []string{"", "public", "AzureUSGovernmentCloud", "gov", "AzureChinaCloud", "china"} {
		sc := &StorageConnection{StorageConfiguration: StorageConfiguration{Cloud: cloudName}}
		_, err := validateBlobServiceURL(strings.Replace(sc.getBlobURLTemplate(), "%s", "acct", 2))
		require.NoError(t, err, cloudName)
	}
}

// blobDownloadTransport serves a 5 byte blob for HEAD and ranged GET requests.
func blobDownloadTransport(req *http.Request) (*http.Response, error) {
	h := http.Header{}
	h.Set("Content-Length", "5")
	h.Set("Content-Range", "bytes 0-4/5")
	h.Set("Content-Type", "application/octet-stream")
	h.Set("ETag", `"0x1"`)
	if req.Method == http.MethodHead {
		return &http.Response{StatusCode: http.StatusOK, Header: h, Body: http.NoBody, Request: req}, nil
	}
	return &http.Response{
		StatusCode: http.StatusPartialContent,
		Header:     h,
		Body:       io.NopCloser(strings.NewReader("hello")),
		Request:    req,
	}, nil
}

func TestDownloadBlobToFilePermissions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX file modes")
	}
	client, err := azblob.NewClientWithNoCredential("https://acct.blob.core.windows.net/", &azblob.ClientOptions{
		ClientOptions: azcore.ClientOptions{Transport: fakeTransport(blobDownloadTransport)},
	})
	require.NoError(t, err)

	name := "export/2024/part_0.csv"
	modified := time.Now()
	blob := container.BlobItem{Name: &name, Properties: &container.BlobProperties{LastModified: &modified}}
	sc := &StorageConnection{StorageConfiguration: StorageConfiguration{Container: "billing"}}

	path := filepath.Join(t.TempDir(), "nested", "dir", "part_0.csv")
	require.NoError(t, sc.DownloadBlobToFile(path, blob, client, context.Background()))

	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "hello", string(data))
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
}

// Billing CSVs written by earlier versions are world-readable. The open flag only applies to new
// files, so refreshing or keeping one must tighten its mode explicitly.
func TestDownloadBlobToFileTightensExistingFile(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX file modes")
	}
	client, err := azblob.NewClientWithNoCredential("https://acct.blob.core.windows.net/", &azblob.ClientOptions{
		ClientOptions: azcore.ClientOptions{Transport: fakeTransport(blobDownloadTransport)},
	})
	require.NoError(t, err)

	name := "export/2024/part_0.csv"
	sc := &StorageConnection{StorageConfiguration: StorageConfiguration{Container: "billing"}}

	writeLoose := func(t *testing.T) string {
		path := filepath.Join(t.TempDir(), "part_0.csv")
		require.NoError(t, os.WriteFile(path, []byte("old billing data"), 0o644))
		require.NoError(t, os.Chmod(path, 0o644)) // not subject to the umask
		return path
	}

	t.Run("stale file is replaced and ends up 0600", func(t *testing.T) {
		path := writeLoose(t)
		modified := time.Now().Add(time.Hour) // blob newer than the file
		blob := container.BlobItem{Name: &name, Properties: &container.BlobProperties{LastModified: &modified}}

		require.NoError(t, sc.DownloadBlobToFile(path, blob, client, context.Background()))

		data, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, "hello", string(data))
		info, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	})

	t.Run("up-to-date file is kept but still tightened", func(t *testing.T) {
		path := writeLoose(t)
		modified := time.Now().Add(-time.Hour) // blob older than the file
		blob := container.BlobItem{Name: &name, Properties: &container.BlobProperties{LastModified: &modified}}

		require.NoError(t, sc.DownloadBlobToFile(path, blob, client, context.Background()))

		data, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, "old billing data", string(data), "an up-to-date file must not be re-downloaded")
		info, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	})
}

// fakeTransport is an azcore policy.Transporter that serves canned responses so the
// blob client is tested without calling Azure.
type fakeTransport func(req *http.Request) (*http.Response, error)

func (f fakeTransport) Do(req *http.Request) (*http.Response, error) { return f(req) }
