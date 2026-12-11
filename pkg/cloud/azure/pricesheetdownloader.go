package azure

import (
	"archive/zip"
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/profiles/2020-09-01/commerce/mgmt/commerce"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/runtime"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"

	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/pkg/cloud/httputil"
)

type PriceSheetDownloader struct {
	TenantID         string
	ClientID         string
	ClientSecret     string
	BillingAccount   string
	OfferID          string
	ConvertMeterInfo func(info commerce.MeterInfo) (map[string]*AzurePricing, error)
}

func (d *PriceSheetDownloader) GetPricing(ctx context.Context) (map[string]*AzurePricing, error) {
	log.Infof("requesting pricesheet download link")
	url, err := d.getDownloadURL(ctx)
	if err != nil {
		return nil, fmt.Errorf("getting download URL: %w", err)
	}
	log.Infof("downloading pricesheet")
	data, err := d.saveData(ctx, url, "pricesheet")
	if err != nil {
		return nil, fmt.Errorf("saving pricesheet: %w", err)
	}
	defer data.Close()

	prices, err := d.readPricesheetFile(ctx, data.File)
	if err != nil {
		return nil, fmt.Errorf("reading pricesheet: %w", err)
	}
	log.Infof("loaded %d pricings from pricesheet", len(prices))
	return prices, nil
}

func (d *PriceSheetDownloader) getDownloadURL(ctx context.Context) (string, error) {
	cred, err := azidentity.NewClientSecretCredential(d.TenantID, d.ClientID, d.ClientSecret, nil)
	if err != nil {
		return "", fmt.Errorf("creating credential: %w", err)
	}
	client, err := NewPriceSheetClient(d.BillingAccount, cred, nil)
	if err != nil {
		return "", fmt.Errorf("creating pricesheet client: %w", err)
	}
	return downloadURLFromClient(ctx, client, currentBillingPeriod(), 30*time.Second)
}

// downloadURLFromClient starts the price sheet generation and polls the
// returned Location until the operation completes, then returns the link
// to the generated file.
func downloadURLFromClient(ctx context.Context, client *PriceSheetClient, billingPeriod string, frequency time.Duration) (string, error) {
	poller, err := client.BeginDownloadByBillingPeriod(ctx, billingPeriod)
	if err != nil {
		return "", fmt.Errorf("beginning pricesheet download: %w", err)
	}
	resp, err := poller.PollUntilDone(ctx, &runtime.PollUntilDoneOptions{
		Frequency: frequency,
	})
	if err != nil {
		return "", fmt.Errorf("polling for pricesheet: %w", err)
	}
	if strings.EqualFold(resp.Status, "Failed") {
		return "", fmt.Errorf("pricesheet generation failed")
	}
	url := resp.Properties.URL()
	if url == "" {
		return "", fmt.Errorf("pricesheet operation completed with status %q but returned no download URL", resp.Status)
	}
	return url, nil
}

func (d PriceSheetDownloader) saveData(ctx context.Context, downloadURL, tempName string) (*removeOnClose, error) {
	// Download file from URL in response.
	out, err := os.CreateTemp("", tempName)
	if err != nil {
		return nil, fmt.Errorf("creating %s temp file: %w", tempName, err)
	}

	// The price sheet can be large, so the streaming client bounds connect/TLS/
	// response-header time but not the body read, avoiding truncation of a slow
	// download. Pass the caller's context so the download is cancelable.
	resp, err := httputil.StreamingGet(ctx, downloadURL)
	if err != nil {
		return nil, fmt.Errorf("downloading: %w", redactURLError(err))
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected HTTP status %d", resp.StatusCode)
	}

	if _, err := io.Copy(out, resp.Body); err != nil {
		return nil, fmt.Errorf("reading response: %w", redactURLError(err))
	}

	_, err = out.Seek(0, io.SeekStart)
	if err != nil {
		return nil, fmt.Errorf("seeking to start of file: %w", err)
	}

	return &removeOnClose{File: out}, nil
}

// redactURLError removes the query string from any URL carried in err. The
// price sheet download link is a pre-signed blob URL whose query string is
// a SAS token, and *url.Error includes the full URL in its message, which
// would otherwise end up in logs and the pricing source status.
func redactURLError(err error) error {
	var urlErr *url.Error
	if err == nil || !errors.As(err, &urlErr) {
		return err
	}
	return &url.Error{Op: urlErr.Op, URL: redactURL(urlErr.URL), Err: urlErr.Err}
}

// redactURL returns rawURL without its query string and fragment.
func redactURL(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "[redacted]"
	}
	if u.RawQuery == "" && u.Fragment == "" {
		return u.String()
	}
	u.RawQuery = ""
	u.Fragment = ""
	u.User = nil
	return u.String() + "?[redacted]"
}

type removeOnClose struct {
	*os.File
}

func (r *removeOnClose) Close() error {
	err := r.File.Close()
	if err != nil {
		return err
	}
	return os.Remove(r.Name())
}

// zipMagic is the local file header signature that starts a zip file.
var zipMagic = []byte("PK\x03\x04")

// readPricesheetFile reads a downloaded price sheet. The Cost Management
// API returns a zip archive containing one or more CSV files (each at
// most 75MB); a bare CSV file is also accepted.
func (d *PriceSheetDownloader) readPricesheetFile(ctx context.Context, f *os.File) (map[string]*AzurePricing, error) {
	magic := make([]byte, len(zipMagic))
	n, err := io.ReadFull(f, magic)
	if err != nil && err != io.ErrUnexpectedEOF && err != io.EOF {
		return nil, fmt.Errorf("reading file signature: %w", err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("seeking to start of file: %w", err)
	}
	if n < len(zipMagic) || !bytes.Equal(magic, zipMagic) {
		return d.readPricesheet(ctx, f)
	}

	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("getting file size: %w", err)
	}
	return d.readPricesheetZip(ctx, f, info.Size())
}

// readPricesheetZip reads every CSV file in a price sheet zip archive and
// merges the pricings found.
func (d *PriceSheetDownloader) readPricesheetZip(ctx context.Context, r io.ReaderAt, size int64) (map[string]*AzurePricing, error) {
	zr, err := zip.NewReader(r, size)
	if err != nil {
		return nil, fmt.Errorf("opening zip: %w", err)
	}

	results := make(map[string]*AzurePricing)
	units := make(map[string]bool)
	csvFiles := 0
	for _, zf := range zr.File {
		if zf.FileInfo().IsDir() || !strings.EqualFold(path.Ext(zf.Name), ".csv") {
			continue
		}
		csvFiles++
		rc, err := zf.Open()
		if err != nil {
			return nil, fmt.Errorf("opening %q in zip: %w", zf.Name, err)
		}
		err = d.readPricesheetRows(ctx, rc, results, units)
		rc.Close()
		if err != nil {
			return nil, fmt.Errorf("reading %q in zip: %w", zf.Name, err)
		}
	}
	if csvFiles == 0 {
		return nil, fmt.Errorf("no CSV files found in pricesheet zip")
	}
	return finishPricesheet(results, units)
}

// readPricesheet reads a single price sheet CSV file.
func (d *PriceSheetDownloader) readPricesheet(ctx context.Context, data io.Reader) (map[string]*AzurePricing, error) {
	results := make(map[string]*AzurePricing)
	units := make(map[string]bool)
	if err := d.readPricesheetRows(ctx, data, results, units); err != nil {
		return nil, err
	}
	return finishPricesheet(results, units)
}

func finishPricesheet(results map[string]*AzurePricing, units map[string]bool) (map[string]*AzurePricing, error) {
	if len(results) == 0 {
		return nil, fmt.Errorf("no matching pricing from price sheet")
	}

	// Keep track of units seen so we can detect if there are any that
	// need handling.
	allUnits := make([]string, 0, len(units))
	for unit := range units {
		allUnits = append(allUnits, unit)
	}
	sort.Strings(allUnits)
	log.Infof("all units in pricesheet: %s", strings.Join(allUnits, ", "))

	return results, nil
}

// maxPreambleLines bounds how many lines are skipped looking for the
// header row. The legacy Microsoft.Consumption CSV had two preamble lines
// before the header.
const maxPreambleLines = 10

// readPricesheetRows parses one price sheet CSV, adding pricings to
// results. Columns are located by header name so both the legacy
// Microsoft.Consumption layout ("Meter ID", "Unit price", "Offer Id", ...)
// and the Cost Management layout ("MeterId", "UnitPrice", "priceType",
// ...) are supported.
func (d *PriceSheetDownloader) readPricesheetRows(ctx context.Context, data io.Reader, results map[string]*AzurePricing, units map[string]bool) error {
	// Avoid double-buffering.
	buf, ok := (data).(*bufio.Reader)
	if !ok {
		buf = bufio.NewReader(data)
	}

	cols, lines, err := findPricesheetHeader(buf)
	if err != nil {
		return err
	}

	reader := csv.NewReader(buf)
	reader.ReuseRecord = true
	reader.FieldsPerRecord = cols.width

	for {
		row, err := reader.Read()
		if err == io.EOF {
			break
		}
		lines++
		if err != nil {
			return fmt.Errorf("reading line %d: %w", lines, err)
		}

		// Only use consumption (pay-as-you-go) prices. Savings plan
		// prices are skipped because we don't know whether the user is
		// using a savings plan or over their threshold, and reserved
		// instance prices are the total cost of the 1 or 3 year term.
		if !isConsumptionPriceType(row[cols.priceType]) {
			continue
		}
		// The legacy price sheet covered several offers; the Cost
		// Management price sheet has no offer column.
		if cols.offerID >= 0 && row[cols.offerID] != d.OfferID {
			continue
		}

		// TODO: Creating a meter info for each record will cause a
		// lot of GC churn - is it worth reusing one meter info instead?
		meterInfo, err := makeMeterInfo(row, cols)
		if err != nil {
			log.Warnf("making meter info (line %d): %v", lines, err)
			continue
		}

		pricings, err := d.ConvertMeterInfo(meterInfo)
		if err != nil {
			log.Warnf("converting meter to pricings (line %d): %v", lines, err)
			continue
		}

		if pricings != nil {
			units[*meterInfo.Unit] = true
		}

		for key, pricing := range pricings {
			results[key] = pricing
		}
	}
	return nil
}

func isConsumptionPriceType(priceType string) bool {
	return strings.EqualFold(strings.TrimSpace(priceType), "Consumption")
}

// pricesheetColumns holds the index of each column used, -1 if absent.
type pricesheetColumns struct {
	width            int
	meterName        int
	meterCategory    int
	meterSubCategory int
	meterRegion      int
	unit             int
	unitPrice        int
	priceType        int
	offerID          int
}

// normaliseColumnName maps header names from both price sheet layouts to
// a common form, e.g. "Meter sub-category" and "MeterSubCategory" both
// become "metersubcategory".
func normaliseColumnName(name string) string {
	name = strings.TrimPrefix(name, "\ufeff")
	name = strings.ToLower(strings.TrimSpace(name))
	return strings.NewReplacer(" ", "", "-", "", "_", "").Replace(name)
}

// findPricesheetHeader skips any preamble lines and parses the header
// row. It returns the column positions and the number of lines consumed.
func findPricesheetHeader(buf *bufio.Reader) (pricesheetColumns, int, error) {
	for lines := 1; lines <= maxPreambleLines; lines++ {
		line, err := buf.ReadString('\n')
		if err != nil && (err != io.EOF || line == "") {
			if err == io.EOF {
				return pricesheetColumns{}, lines, fmt.Errorf("no header row found in pricesheet")
			}
			return pricesheetColumns{}, lines, fmt.Errorf("reading line %d: %w", lines, err)
		}
		if lines == 1 {
			// encoding/csv rejects a quoted field that starts after a
			// UTF-8 byte order mark, so strip it before parsing.
			line = strings.TrimPrefix(line, "\ufeff")
		}
		header, err := csv.NewReader(strings.NewReader(line)).Read()
		if err != nil || !looksLikePricesheetHeader(header) {
			continue
		}
		cols, err := pricesheetColumnsFromHeader(header)
		return cols, lines, err
	}
	return pricesheetColumns{}, maxPreambleLines, fmt.Errorf("no header row found in first %d lines of pricesheet", maxPreambleLines)
}

func looksLikePricesheetHeader(header []string) bool {
	var name, price bool
	for _, h := range header {
		switch normaliseColumnName(h) {
		case "metername":
			name = true
		case "unitprice":
			price = true
		}
	}
	return name && price
}

func pricesheetColumnsFromHeader(header []string) (pricesheetColumns, error) {
	index := make(map[string]int, len(header))
	for i, h := range header {
		n := normaliseColumnName(h)
		if _, dup := index[n]; !dup {
			index[n] = i
		}
	}
	lookup := func(names ...string) int {
		for _, n := range names {
			if i, ok := index[n]; ok {
				return i
			}
		}
		return -1
	}

	cols := pricesheetColumns{
		width:            len(header),
		meterName:        lookup("metername"),
		meterCategory:    lookup("metercategory"),
		meterSubCategory: lookup("metersubcategory"),
		meterRegion:      lookup("meterregion"),
		// The legacy layout has both "Unit" and "Unit of measure" and
		// OpenCost used "Unit"; the Cost Management layout only has
		// "UnitOfMeasure".
		unit:      lookup("unit", "unitofmeasure"),
		unitPrice: lookup("unitprice"),
		priceType: lookup("pricetype"),
		offerID:   lookup("offerid"),
	}

	required := []struct {
		name string
		idx  int
	}{
		{"MeterName", cols.meterName},
		{"MeterCategory", cols.meterCategory},
		{"MeterSubCategory", cols.meterSubCategory},
		{"MeterRegion", cols.meterRegion},
		{"UnitOfMeasure", cols.unit},
		{"UnitPrice", cols.unitPrice},
		{"PriceType", cols.priceType},
	}
	var missing []string
	for _, r := range required {
		if r.idx < 0 {
			missing = append(missing, r.name)
		}
	}
	if len(missing) > 0 {
		return cols, fmt.Errorf("pricesheet header missing columns: %s", strings.Join(missing, ", "))
	}
	return cols, nil
}

func makeMeterInfo(row []string, cols pricesheetColumns) (commerce.MeterInfo, error) {
	price, err := strconv.ParseFloat(strings.TrimSpace(row[cols.unitPrice]), 64)
	if err != nil {
		return commerce.MeterInfo{}, fmt.Errorf("parsing unit price: %w", err)
	}
	newPrice, unit := normalisePrice(price, row[cols.unit])
	return commerce.MeterInfo{
		MeterName:        ptr(row[cols.meterName]),
		MeterCategory:    ptr(row[cols.meterCategory]),
		MeterSubCategory: ptr(row[cols.meterSubCategory]),
		Unit:             &unit,
		MeterRegion:      ptr(row[cols.meterRegion]),
		MeterRates:       map[string]*float64{"0": &newPrice},
	}, nil
}

func currentBillingPeriod() string {
	return time.Now().Format("200601")
}

func ptr[T any](v T) *T {
	return &v
}

// conversions lists all the units seen from the price sheet for
// prices we're interested in with factors to the corresponding units
// in the rate card.
var conversions = map[string]struct {
	divisor float64
	unit    string
}{
	"1 /Month":       {divisor: 1, unit: "1 /Month"},
	"1 Hour":         {divisor: 1, unit: "1 Hour"},
	"1 PiB/Hour":     {divisor: 1_000_000, unit: "1 GiB/Hour"},
	"10 /Month":      {divisor: 10, unit: "1 /Month"},
	"10 Hours":       {divisor: 10, unit: "1 Hour"},
	"100 /Month":     {divisor: 100, unit: "1 /Month"},
	"100 GB/Month":   {divisor: 100, unit: "1 GB/Month"},
	"100 Hours":      {divisor: 100, unit: "1 Hour"},
	"100 TiB/Hour":   {divisor: 100_000, unit: "1 GiB/Hour"},
	"1000 Hours":     {divisor: 1000, unit: "1 Hour"},
	"10000 Hours":    {divisor: 10_000, unit: "1 Hour"},
	"100000 /Hour":   {divisor: 100_000, unit: "1 /Hour"},
	"1000000 /Hour":  {divisor: 1_000_000, unit: "1 /Hour"},
	"10000000 /Hour": {divisor: 10_000_000, unit: "1 /Hour"},
}

func normalisePrice(price float64, unit string) (float64, string) {
	if conv, ok := conversions[unit]; ok {
		return price / conv.divisor, conv.unit
	}

	return price, unit
}
