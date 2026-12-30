package provider_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/storage"
	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/opencost/opencost/pkg/cloud/provider"
	"github.com/opencost/opencost/pkg/config"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

const (
	firstPriceRows = "2019-04-17 23:34:22 UTC,node-a,,node,metadata.name,,0.10,\n" +
		"2019-04-17 23:34:22 UTC,gpu-a,,gpu,nvidia.com/gpu_type,,0.75,\n" +
		"2019-04-17 23:34:22 UTC,pv-a,,pv,metadata.name,,0.05,\n"

	updatedPriceRows = "2019-04-17 23:34:22 UTC,node-a,,node,metadata.name,,0.20,\n" +
		"2019-04-17 23:34:22 UTC,gpu-a,,gpu,nvidia.com/gpu_type,,1.00,\n" +
		"2019-04-17 23:34:22 UTC,pv-a,,pv,metadata.name,,0.06,\n"

	// Every row here differs from firstPriceRows in a price or in a field that
	// controls how nodes and volumes are matched.
	interruptedPriceRows = "2019-04-17 23:34:22 UTC,node-a,regionone,node,spec.providerID,,0.99,\n" +
		"2019-04-17 23:34:22 UTC,gpu-b,,gpu,example.com/gpu,,9.00,\n" +
		"2019-04-17 23:34:22 UTC,pv-a,,pv,metadata.labels.id,,9.00,\n" +
		"2019-04-17 23:34:22 UTC,node-b,,no"

	keptWarning     = "the previous prices are still in use"
	noPricesWarning = "no prices are loaded yet"
)

// loadedPrices is what the rest of OpenCost can observe of a loaded CSV.
type loadedPrices struct {
	NodeCost     string
	PriceSource  models.PricingType
	PVCost       string
	UsesRegion   bool
	NodeMapField string
	PVMapField   string
	GPUMapFields []string
}

func readLoadedPrices(t *testing.T, c *provider.CSVProvider) loadedPrices {
	t.Helper()

	n := &clustercache.Node{}
	n.Name = "node-a"
	n.Labels = map[string]string{"nvidia.com/gpu_type": "gpu-a"}
	n.Status.Capacity = v1.ResourceList{"nvidia.com/gpu": *resource.NewScaledQuantity(1, 0)}

	got := loadedPrices{
		UsesRegion:   c.UsesRegion,
		NodeMapField: c.NodeMapField,
		PVMapField:   c.PVMapField,
		GPUMapFields: c.GPUMapFields,
	}
	if node, _, err := c.NodePricing(c.GetKey(n.Labels, n)); err == nil {
		got.NodeCost = node.Cost
		got.PriceSource = node.PricingType
	}

	pv := &clustercache.PersistentVolume{Name: "pv-a"}
	pvPrice, err := c.PVPricing(c.GetPVKey(pv, nil, ""))
	require.NoError(t, err)
	got.PVCost = pvPrice.Cost

	return got
}

func pricesWith(nodeCost, pvCost string) loadedPrices {
	return loadedPrices{
		NodeCost:     nodeCost,
		PriceSource:  models.CsvExact,
		PVCost:       pvCost,
		NodeMapField: "metadata.name",
		PVMapField:   "metadata.name",
		GPUMapFields: []string{"nvidia.com/gpu_type"},
	}
}

func writeCSVFile(t *testing.T, path, data string) {
	t.Helper()
	require.NoError(t, os.WriteFile(path, []byte(data), 0o600))
}

// download runs DownloadPricingData and returns what it logged at warning level
// or above, with its error. It fails the test if the call does not return. Lower
// levels are dropped, and stay dropped if it never returns, so that a read loop
// that does not end cannot flood the test output.
func download(t *testing.T, c *provider.CSVProvider) (string, error) {
	t.Helper()

	const limit = 10 * time.Second
	var warnings bytes.Buffer
	previous := *log.GetLogger()
	capture := zerolog.New(&warnings).Level(zerolog.WarnLevel)
	log.SetLogger(&capture)

	done := make(chan error, 1)
	go func() { done <- c.DownloadPricingData() }()

	select {
	case err := <-done:
		log.SetLogger(&previous)
		return warnings.String(), err
	case <-time.After(limit):
		t.Fatalf("DownloadPricingData did not return within %s", limit)
		return "", nil
	}
}

func requireDownload(t *testing.T, c *provider.CSVProvider) {
	t.Helper()
	warnings, err := download(t, c)
	require.NoError(t, err)
	require.Empty(t, warnings)
}

func assertSummaryIsEmptyObject(t *testing.T, c *provider.CSVProvider) {
	t.Helper()
	summary, err := json.Marshal(c.PricingSourceSummary())
	require.NoError(t, err)
	assert.JSONEq(t, `{}`, string(summary))
}

type s3Object struct {
	status    int
	body      string
	truncated bool // close the connection before the announced length is sent
}

// serveS3CSV stands in for S3 and returns the CSV location to read from it.
func serveS3CSV(t *testing.T, object *atomic.Pointer[s3Object]) string {
	t.Helper()

	// The underscore keeps the SDK from moving the bucket name into the host name.
	const bucketAndKey = "test_bucket/pricing.csv"

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		o := object.Load()
		if r.URL.Path != "/"+bucketAndKey || o.status != http.StatusOK {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		length := len(o.body)
		if o.truncated {
			length += 512
		}
		w.Header().Set("Content-Length", strconv.Itoa(length))
		_, _ = io.WriteString(w, o.body)
	}))
	t.Cleanup(server.Close)

	noFile := filepath.Join(t.TempDir(), "none")
	t.Setenv("CSV_ENDPOINT", server.URL)
	t.Setenv("CSV_REGION", "us-east-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", noFile)
	t.Setenv("AWS_CONFIG_FILE", noFile)

	return "s3://" + bucketAndKey
}

// A connection that drops part way through the CSV must end the read and leave
// the previously loaded prices and match fields as they were.
func TestCSVInterruptedReadKeepsPreviousPrices(t *testing.T) {
	var object atomic.Pointer[s3Object]
	object.Store(&s3Object{status: http.StatusOK, body: firstPriceRows})
	c := &provider.CSVProvider{CSVLocation: serveS3CSV(t, &object)}

	requireDownload(t, c)
	before := readLoadedPrices(t, c)
	require.Equal(t, pricesWith("0.850000", "0.05"), before)

	object.Store(&s3Object{status: http.StatusOK, body: interruptedPriceRows, truncated: true})
	warnings, err := download(t, c)
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
	assert.Contains(t, warnings, keptWarning)
	assert.Equal(t, before, readLoadedPrices(t, c))

	object.Store(&s3Object{status: http.StatusOK, body: updatedPriceRows})
	requireDownload(t, c)
	assert.Equal(t, pricesWith("1.200000", "0.06"), readLoadedPrices(t, c))
}

// The same drop on the first load leaves nothing loaded, not part of the file.
func TestCSVInterruptedFirstReadLoadsNothing(t *testing.T) {
	var object atomic.Pointer[s3Object]
	object.Store(&s3Object{status: http.StatusOK, body: interruptedPriceRows, truncated: true})
	c := &provider.CSVProvider{CSVLocation: serveS3CSV(t, &object)}

	warnings, err := download(t, c)
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
	assert.Contains(t, warnings, noPricesWarning)
	assertSummaryIsEmptyObject(t, c)
	assert.Empty(t, c.NodeMapField)
	assert.Empty(t, c.GPUMapFields)

	object.Store(&s3Object{status: http.StatusOK, body: firstPriceRows})
	requireDownload(t, c)
	assert.Equal(t, pricesWith("0.850000", "0.05"), readLoadedPrices(t, c))
}

func TestCSVUnreadableSourceKeepsPreviousPrices(t *testing.T) {
	testCases := map[string]func(t *testing.T, path string) (location string){
		"file removed": func(t *testing.T, path string) string {
			require.NoError(t, os.Remove(path))
			return path
		},
		"invalid s3 URI": func(t *testing.T, path string) string {
			return "s3://bucket-without-key"
		},
		"URI with a query string": func(t *testing.T, path string) string {
			return "s3://bucket-without-key?custom=do-not-log"
		},
		"s3 request fails": func(t *testing.T, path string) string {
			var object atomic.Pointer[s3Object]
			object.Store(&s3Object{status: http.StatusNotFound})
			return serveS3CSV(t, &object)
		},
	}

	for name, breakSource := range testCases {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "pricing.csv")
			writeCSVFile(t, path, firstPriceRows)
			c := &provider.CSVProvider{CSVLocation: path}
			requireDownload(t, c)
			before := readLoadedPrices(t, c)
			require.Equal(t, pricesWith("0.850000", "0.05"), before)

			c.CSVLocation = breakSource(t, path)
			warnings, err := download(t, c)
			require.Error(t, err)
			assert.Contains(t, warnings, keptWarning)
			assert.NotContains(t, warnings, "do-not-log")
			assert.NotContains(t, err.Error(), "do-not-log")
			assert.Equal(t, before, readLoadedPrices(t, c))

			c.CSVLocation = path
			writeCSVFile(t, path, updatedPriceRows)
			requireDownload(t, c)
			assert.Equal(t, pricesWith("1.200000", "0.06"), readLoadedPrices(t, c))
		})
	}
}

// The AWS SDK repeats the object key percent-encoded when a request gets no
// reply, and the key here includes the query string.
func TestCSVFailedS3RequestOmitsQueryString(t *testing.T) {
	testCases := map[string]struct {
		endpointPath string
		query        string
		wantKey      string // how the request URL in the error ends
	}{
		"presigned URL": {
			query:   "?X-Amz-Signature=FAKE-SIGNATURE&X-Amz-Security-Token=FAKE-TOKEN",
			wantKey: `pricing.csv%3FREDACTED"`,
		},
		"query with a space": {
			query:   "?custom=FAKE-VALUE&note=FAKE WORDS",
			wantKey: `pricing.csv%3FREDACTED"`,
		},
		// net/http then encodes the whole path itself, unlike the SDK.
		"endpoint path with a space": {
			endpointPath: "/base path",
			query:        "?custom=FAKE-VALUE&note=FAKE WORDS",
			wantKey:      `pricing.csv%3FREDACTED"`,
		},
		"no query": {
			wantKey: `pricing.csv"`,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var object atomic.Pointer[s3Object]
			location := serveS3CSV(t, &object)
			// Point the SDK at a closed port: its errors for an HTTP reply have no URL.
			server := httptest.NewServer(http.NotFoundHandler())
			server.Close()
			t.Setenv("CSV_ENDPOINT", server.URL+tc.endpointPath)
			c := &provider.CSVProvider{CSVLocation: location + tc.query}

			warnings, err := download(t, c)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantKey)
			assert.Contains(t, err.Error(), "send request failed")
			for _, text := range []string{warnings, err.Error()} {
				assert.Contains(t, text, "reading csv at "+location)
				assert.NotContains(t, text, "FAKE")
				assert.NotContains(t, text, "WORDS")
			}
		})
	}
}

// Removing the query string from the error keeps its cause reachable.
func TestCSVMissingFileWithQueryString(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pricing.csv")
	c := &provider.CSVProvider{CSVLocation: path + "?X-Amz-Signature=FAKE-SIGNATURE"}

	warnings, err := download(t, c)
	require.ErrorIs(t, err, os.ErrNotExist)
	for _, text := range []string{warnings, err.Error()} {
		assert.Contains(t, text, "pricing.csv?REDACTED")
		assert.NotContains(t, text, "FAKE-SIGNATURE")
	}
}

// With no file at startup there are no prices to keep: lookups find nothing, and
// the prices load once the file appears.
func TestCSVMissingFileAtStartup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pricing.csv")
	c := &provider.CSVProvider{CSVLocation: path}

	// Callers log this error and carry on.
	warnings, err := download(t, c)
	require.ErrorIs(t, err, os.ErrNotExist)
	// With no query string there is nothing to remove from the message.
	assert.Contains(t, err.Error(), "reading csv at "+path+": open "+path+": ")
	assert.Contains(t, warnings, noPricesWarning)

	got := readLoadedPrices(t, c)
	assert.Empty(t, got.NodeCost)
	assert.Empty(t, got.PVCost)
	assertSummaryIsEmptyObject(t, c)

	// A second failure has still loaded nothing.
	warnings, _ = download(t, c)
	assert.Contains(t, warnings, noPricesWarning)

	writeCSVFile(t, path, firstPriceRows)
	requireDownload(t, c)
	assert.Equal(t, pricesWith("0.850000", "0.05"), readLoadedPrices(t, c))
}

// GPU prices alone count as loaded prices, though the node price map is empty.
func TestCSVFailedReadAfterGPUOnlyPrices(t *testing.T) {
	testCases := map[string]string{
		"gpu rows":       "2019-04-17 23:34:22 UTC,gpu-a,,gpu,nvidia.com/gpu_type,,0.75,\n",
		"gpu label rows": "2019-04-17 23:34:22 UTC,gpu-a,,gpulabel,nvidia.com/gpu_type,,0.75,\n",
	}

	for name, data := range testCases {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "pricing.csv")
			writeCSVFile(t, path, data)
			c := &provider.CSVProvider{CSVLocation: path}
			requireDownload(t, c)

			require.NoError(t, os.Remove(path))
			warnings, err := download(t, c)
			assert.Error(t, err)
			assert.Contains(t, warnings, keptWarning)
		})
	}
}

func TestCSVMalformedRowsAreSkipped(t *testing.T) {
	testCases := map[string]string{
		"bare quote":       `2019-04-17 23:34:22 UTC,node-bad,,no"de,metadata.name,,0.30,`,
		"unescaped quote":  `2019-04-17 23:34:22 UTC,node-bad,,node,metadata.name,,"0.30"x,`,
		"too few fields":   `2019-04-17 23:34:22 UTC,node-bad,0.30`,
		"too many fields":  `2019-04-17 23:34:22 UTC,node-bad,,node,metadata.name,,0.30,,extra`,
		"single text line": `not a price`,
	}

	for name, badRow := range testCases {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "pricing.csv")
			writeCSVFile(t, path, "2019-04-17 23:34:22 UTC,node-a,,node,metadata.name,,0.10,\n"+
				badRow+"\n"+
				"2019-04-17 23:34:22 UTC,node-b,,node,metadata.name,,0.20,\n")
			c := &provider.CSVProvider{CSVLocation: path}

			require.NoError(t, c.DownloadPricingData())
			require.Len(t, c.Pricing, 2)
			assert.Equal(t, "0.10", c.Pricing["node-a"].MarketPriceHourly)
			assert.Equal(t, "0.20", c.Pricing["node-b"].MarketPriceHourly)
		})
	}
}

// A file that is read to the end is not a failure, even if it holds no prices.
func TestCSVFileWithoutPricesIsNotAnError(t *testing.T) {
	const header = "EndTimestamp,InstanceID,Region,AssetClass,InstanceIDField,InstanceType,MarketPriceHourly,Version\n"

	testCases := map[string]string{
		"empty":               "",
		"comments only":       "# no prices yet\n# none\n",
		"header and comments": header + "# no prices yet\n",
	}

	for name, data := range testCases {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "pricing.csv")
			writeCSVFile(t, path, data)
			c := &provider.CSVProvider{CSVLocation: path}

			assert.NoError(t, c.DownloadPricingData())
		})
	}
}

// A file with no prices keeps the previous ones, with the fields that match
// nodes and volumes to them, so a GPU node is still charged for its GPU.
func TestCSVFileWithoutPricesKeepsPreviousPrices(t *testing.T) {
	testCases := map[string]string{
		"empty":         "",
		"comments only": "# no prices yet\n",
	}

	for name, data := range testCases {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "pricing.csv")
			writeCSVFile(t, path, firstPriceRows)
			c := &provider.CSVProvider{CSVLocation: path}
			require.NoError(t, c.DownloadPricingData())
			before := readLoadedPrices(t, c)
			require.Equal(t, pricesWith("0.850000", "0.05"), before)

			writeCSVFile(t, path, data)
			require.NoError(t, c.DownloadPricingData())
			assert.Equal(t, before, readLoadedPrices(t, c))
		})
	}
}

func TestCSVRefreshDropsRemovedGPURows(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pricing.csv")
	writeCSVFile(t, path, firstPriceRows)
	c := &provider.CSVProvider{CSVLocation: path}
	require.NoError(t, c.DownloadPricingData())

	writeCSVFile(t, path, "2019-04-17 23:34:22 UTC,node-a,,node,metadata.name,,0.20,\n")
	require.NoError(t, c.DownloadPricingData())

	assert.Empty(t, c.GPUMapFields)
	assert.Equal(t, "0.20", readLoadedPrices(t, c).NodeCost)
}

type oneNodeCache struct {
	clustercache.ClusterCache
}

func (oneNodeCache) GetAllNodes() []*clustercache.Node {
	return []*clustercache.Node{{}}
}

func TestCSVStartupLogOmitsQueryString(t *testing.T) {
	testCases := map[string]struct {
		location string
		want     string
	}{
		"presigned URL": {
			location: "s3://test_bucket/pricing.csv?X-Amz-Signature=FAKE-SIGNATURE",
			want:     "s3://test_bucket/pricing.csv?REDACTED",
		},
		"no query": {
			location: "s3://test_bucket/pricing.csv",
			want:     "s3://test_bucket/pricing.csv",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			// The custom provider setting skips the cloud metadata lookups.
			t.Setenv("USE_CUSTOM_PROVIDER", "true")
			t.Setenv("USE_CSV_PROVIDER", "true")
			t.Setenv("CSV_PATH", tc.location)

			var logs bytes.Buffer
			previous := *log.GetLogger()
			capture := zerolog.New(&logs)
			log.SetLogger(&capture)
			t.Cleanup(func() { log.SetLogger(&previous) })

			p, err := provider.NewProvider(oneNodeCache{}, "", config.NewConfigFileManager(storage.NewMemoryStorage()))
			require.NoError(t, err)
			require.IsType(t, &provider.CSVProvider{}, p)
			assert.Equal(t, tc.location, p.(*provider.CSVProvider).CSVLocation)
			assert.Contains(t, logs.String(), `"Using CSV Provider with CSV at `+tc.want+`"`)
			assert.NotContains(t, logs.String(), "FAKE-SIGNATURE")
		})
	}
}

func TestCSVNoPricesWarningOmitsQueryString(t *testing.T) {
	// The warning is logged only a few times in a process, so each case reads it
	// from a new run of this test.
	const childLocation = "CSV_TEST_NO_PRICES_LOCATION"
	if location := os.Getenv(childLocation); location != "" {
		warnings, err := download(t, &provider.CSVProvider{CSVLocation: location})
		require.NoError(t, err)
		fmt.Print(warnings)
		return
	}

	testCases := map[string]struct {
		name string
		want string
	}{
		"query":    {name: "pricing.csv?X-Amz-Signature=FAKE-SIGNATURE", want: "pricing.csv?REDACTED"},
		"no query": {name: "pricing.csv", want: "pricing.csv"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			location := filepath.Join(dir, tc.name)
			writeCSVFile(t, location, "# no prices yet\n")

			cmd := exec.Command(os.Args[0], "-test.run=^TestCSVNoPricesWarningOmitsQueryString$")
			cmd.Env = append(os.Environ(), childLocation+"="+location)
			out, err := cmd.CombinedOutput()
			require.NoError(t, err, string(out))
			assert.Contains(t, string(out), `"No data received from csv at `+filepath.Join(dir, tc.want)+`"`)
			assert.NotContains(t, string(out), "FAKE-SIGNATURE")
		})
	}
}

// openHandles counts this process's file descriptors that refer to path.
func openHandles(t *testing.T, path string) int {
	t.Helper()
	want, err := os.Stat(path)
	require.NoError(t, err)

	count := 0
	for fd := range 256 {
		name := fmt.Sprintf("/dev/fd/%d", fd)
		// Opening a pipe could block, so only regular files are opened.
		if info, err := os.Stat(name); err != nil || !info.Mode().IsRegular() {
			continue
		}
		f, err := os.Open(name)
		if err != nil {
			continue
		}
		// On some systems only the opened file, not the /dev/fd entry, matches.
		got, err := f.Stat()
		if err == nil && os.SameFile(want, got) {
			count++
		}
		require.NoError(t, f.Close())
	}
	return count
}

func TestCSVDownloadClosesTheFile(t *testing.T) {
	// A finalizer must not close a leaked file before it is counted.
	gcPercent := debug.SetGCPercent(-1)
	t.Cleanup(func() { debug.SetGCPercent(gcPercent) })

	path := filepath.Join(t.TempDir(), "pricing.csv")
	writeCSVFile(t, path, firstPriceRows)

	f, err := os.Open(path)
	require.NoError(t, err)
	seen := openHandles(t, path)
	require.NoError(t, f.Close())
	if seen != 1 {
		t.Skip("open files cannot be found through /dev/fd here")
	}

	c := &provider.CSVProvider{CSVLocation: path}
	require.NoError(t, c.DownloadPricingData())
	assert.Zero(t, openHandles(t, path))
}

func TestCSVRefreshDoesNotRepeatGPUMapFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pricing.csv")
	writeCSVFile(t, path, firstPriceRows)
	c := &provider.CSVProvider{CSVLocation: path}

	require.NoError(t, c.DownloadPricingData())
	require.NoError(t, c.DownloadPricingData())

	assert.Equal(t, []string{"nvidia.com/gpu_type"}, c.GPUMapFields)
}
