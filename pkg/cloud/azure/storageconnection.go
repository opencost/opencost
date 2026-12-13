package azure

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/util/fileutil"
	"github.com/opencost/opencost/pkg/cloud"
	"github.com/opencost/opencost/pkg/env"
)

// blobHostSuffixes are the Blob service DNS suffixes of the clouds supported by
// getBlobURLTemplate (public, US government and China).
var blobHostSuffixes = []string{
	".blob.core.windows.net",
	".blob.core.usgovcloudapi.net",
	".blob.core.chinacloudapi.cn",
}

// blobAccountLabelRe matches the single DNS label in front of a blob suffix.
var blobAccountLabelRe = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// validateBlobServiceURL checks that rawURL addresses an Azure Blob service
// endpoint. The URL is parsed and its hostname compared exactly: https only, no
// userinfo, no port, no backslashes or control characters, and a hostname that
// is one account label followed by a supported blob suffix. String prefix or
// contains checks on the raw URL are bypassable (for example
// "https://x.blob.core.windows.net@evil.com"), so they must not be used.
// It returns the parsed URL with a lower-cased host.
func validateBlobServiceURL(rawURL string) (*url.URL, error) {
	for _, r := range rawURL {
		if r == '\\' || r <= ' ' || r == 0x7f {
			return nil, fmt.Errorf("azure blob URL contains an illegal character")
		}
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("azure blob URL is not valid")
	}
	if !strings.EqualFold(u.Scheme, "https") {
		return nil, fmt.Errorf("azure blob URL must use https")
	}
	if u.User != nil {
		return nil, fmt.Errorf("azure blob URL must not contain user information")
	}
	if strings.Contains(u.Host, ":") {
		return nil, fmt.Errorf("azure blob URL must not contain a port")
	}
	host := strings.ToLower(u.Hostname())
	for _, suffix := range blobHostSuffixes {
		if label, ok := strings.CutSuffix(host, suffix); ok && blobAccountLabelRe.MatchString(label) {
			u.Host = host
			return u, nil
		}
	}
	return nil, fmt.Errorf("azure blob URL host is not an Azure Blob endpoint")
}

// StorageConnection provides access to Azure Storage
type StorageConnection struct {
	StorageConfiguration
	lock             sync.Mutex
	ConnectionStatus cloud.ConnectionStatus
}

func (sc *StorageConnection) GetStatus() cloud.ConnectionStatus {
	// initialize status if it has not done so; this can happen if the integration is inactive
	if sc.ConnectionStatus.String() == "" {
		sc.ConnectionStatus = cloud.InitialStatus
	}
	return sc.ConnectionStatus
}

func (sc *StorageConnection) Equals(config cloud.Config) bool {
	thatConfig, ok := config.(*StorageConnection)
	if !ok {
		return false
	}

	return sc.StorageConfiguration.Equals(&thatConfig.StorageConfiguration)
}

// getBlobURLTemplate returns the correct BlobUrl for whichever Cloud storage account is specified by the AzureCloud configuration
// defaults to the Public Cloud template
func (sc *StorageConnection) getBlobURLTemplate() string {
	// Use gov cloud blob url if gov is detected in AzureCloud
	if strings.Contains(strings.ToLower(sc.Cloud), "gov") {
		return "https://%s.blob.core.usgovcloudapi.net/%s"
	} else if strings.Contains(strings.ToLower(sc.Cloud), "china") {
		// Use China cloud blob url if china is detected in AzureCloud
		return "https://%s.blob.core.chinacloudapi.cn/%s"
	}
	// default to Public Cloud template
	return "https://%s.blob.core.windows.net/%s"
}

// DownloadBlob downloads the Azure Billing CSV into a byte slice
func (sc *StorageConnection) DownloadBlob(blobName string, client *azblob.Client, ctx context.Context) ([]byte, error) {
	log.Infof("Azure Storage: retrieving blob: %v", blobName)

	downloadResponse, err := client.DownloadStream(ctx, sc.Container, blobName, nil)
	if err != nil {
		return nil, fmt.Errorf("Azure: DownloadBlob: failed to download %w", err)
	}
	// NOTE: automatically retries are performed if the connection fails
	retryReader := downloadResponse.NewRetryReader(ctx, &azblob.RetryReaderOptions{})
	defer retryReader.Close()

	// read the body into a buffer
	downloadedData := bytes.Buffer{}

	_, err = downloadedData.ReadFrom(retryReader)
	if err != nil {
		return nil, fmt.Errorf("Azure: DownloadBlob: failed to read downloaded data %w", err)
	}

	return downloadedData.Bytes(), nil
}

// StreamBlob returns an io.Reader for the given blob which uses a re-usable double buffer approach to stream directly
// from blob storage.
func (sc *StorageConnection) StreamBlob(blobName string, client *azblob.Client) (*StreamReader, error) {
	return NewStreamReader(client, sc.Container, blobName)
}

// DownloadBlobToFile downloads the Azure Billing CSV to localFilePath, which must be inside localDir. The file is
// written through an os.Root opened at localDir, so the download cannot land outside that directory.
func (sc *StorageConnection) DownloadBlobToFile(localDir, localFilePath string, blob container.BlobItem, client *azblob.Client, ctx context.Context) error {
	// Lock to prevent accessing a file which may not be fully downloaded
	sc.lock.Lock()
	defer sc.lock.Unlock()
	blobName := *blob.Name

	name, err := fileutil.NameInRoot(localDir, localFilePath)
	if err != nil {
		return fmt.Errorf("CloudCost: Azure: DownloadBlobToFile: failed to resolve %s in %s: %w", localFilePath, localDir, err)
	}
	if err := os.MkdirAll(localDir, os.ModePerm); err != nil {
		return fmt.Errorf("CloudCost: Azure: DownloadBlobToFile: failed to create directory %w", err)
	}
	root, err := os.OpenRoot(localDir)
	if err != nil {
		return fmt.Errorf("CloudCost: Azure: DownloadBlobToFile: failed to open directory %w", err)
	}
	defer root.Close()

	// Check if file already exists
	if fileInfo, err := root.Stat(name); err == nil {
		blobModTime := *blob.Properties.LastModified
		// Check if the blob was last modified before the file was modified, indicating that the
		// file is the most recent version of the blob
		if blobModTime.Before(fileInfo.ModTime()) {
			log.Debugf("CloudCost: Azure: DownloadBlobToFile: file %s is more recent than correspondig blob %s", localFilePath, blobName)
			// Files written by earlier versions may be world-readable; they are kept as the
			// current copy, so tighten them here rather than leaving billing data exposed.
			// A file that belongs to another user cannot be chmod'ed; the ingestion that only reads it
			// should keep working, so that case is a warning.
			if err := root.Chmod(name, fileutil.PrivateFileMode); err != nil {
				if !errors.Is(err, fs.ErrPermission) {
					return fmt.Errorf("CloudCost: Azure: DownloadBlobToFile: failed to restrict permissions of %s: %w", localFilePath, err)
				}
				log.Warnf("CloudCost: Azure: DownloadBlobToFile: could not restrict permissions of %s: %s", localFilePath, err)
			}
			return nil
		}

	}

	// Create filepath
	if dir := filepath.Dir(name); dir != "." {
		if err := root.MkdirAll(dir, os.ModePerm); err != nil {
			return fmt.Errorf("CloudCost: Azure: DownloadBlobToFile: failed to create directory %w", err)
		}
	}
	// CreatePrivateInRoot also tightens the mode of a file that already exists (for example one
	// written world-readable by an earlier version); the open flag alone only applies to new files.
	fp, err := fileutil.CreatePrivateInRoot(root, name)
	if err != nil {
		return fmt.Errorf("CloudCost: Azure: DownloadBlobToFile: failed to create file %w", err)
	}
	defer fp.Close()

	// Download newest Azure Billing CSV to disk

	// Time out to prevent deadlock on download
	timeoutCtx, cancel := context.WithTimeout(ctx, 30*time.Minute)
	defer cancel()

	log.Infof("CloudCost: Azure: DownloadBlobToFile: retrieving blob: %v", blobName)
	filesize, err := client.DownloadFile(timeoutCtx, sc.Container, blobName, fp, nil)
	if err != nil {
		// Clean up file from failed download
		err2 := root.Remove(name)
		if err2 != nil {
			log.Errorf("CloudCost: Azure: DownloadBlobToFile: failed to remove file %s after failed download %s", localFilePath, err2.Error())
		}
		return fmt.Errorf("CloudCost: Azure: DownloadBlobToFile: failed to download %w", err)
	}
	log.Infof("CloudCost: Azure: DownloadBlobToFile: retrieved %v of size %dMB", blobName, filesize/1024/1024)

	return nil
}

// deleteFilesOlderThanRetention recursively walks the directory specified and deletes
// files which have not been modified in the last N days. Returns a list of
// files deleted.
// Retention period is determined by the CLOUD_COST_PV_RETENTION environment variable, which defaults to 2 days.
func (sc *StorageConnection) deleteFilesOlderThanRetention(localPath string) ([]string, error) {
	sc.lock.Lock()
	defer sc.lock.Unlock()
	duration := time.Duration(env.GetCloudCostPvRetention()) * 24 * time.Hour
	cleaned := []string{}
	errs := []string{}

	if _, err := os.Stat(localPath); err != nil {
		return cleaned, nil // localPath does not exist
	}

	filepath.Walk(localPath, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			errs = append(errs, err.Error())
			return err
		}

		if time.Since(info.ModTime()) > duration {
			err := os.Remove(path)
			if err != nil {
				errs = append(errs, err.Error())
			}
			cleaned = append(cleaned, path)
		}
		return nil
	})

	if len(errs) == 0 {
		return cleaned, nil
	} else {
		return cleaned, fmt.Errorf("deleteFilesOlderThanRetention: %v", errs)
	}
}
