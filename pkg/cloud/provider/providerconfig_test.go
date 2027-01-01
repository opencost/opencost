package provider

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/storage"
	"github.com/opencost/opencost/core/pkg/util/json"
	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/opencost/opencost/pkg/config"
	"github.com/rs/zerolog"
)

const testPricingFile = "default.json"

// faultyStorage is a MemoryStorage whose writes, reads or existence checks can be made to fail,
// so the tests do not depend on file permissions (which root ignores).
type faultyStorage struct {
	*storage.MemoryStorage
	writeErr  error
	readErr   error
	existsErr error
	writes    int
}

func (fs *faultyStorage) Write(path string, data []byte) error {
	fs.writes++
	if fs.writeErr != nil {
		return fs.writeErr
	}
	return fs.MemoryStorage.Write(path, data)
}

func (fs *faultyStorage) Read(path string) ([]byte, error) {
	if fs.readErr != nil {
		return nil, fs.readErr
	}
	return fs.MemoryStorage.Read(path)
}

func (fs *faultyStorage) Exists(path string) (bool, error) {
	if fs.existsErr != nil {
		return false, fs.existsErr
	}
	return fs.MemoryStorage.Exists(path)
}

func newFaultyStorage(t *testing.T, contents []byte) *faultyStorage {
	t.Helper()

	fs := &faultyStorage{MemoryStorage: storage.NewMemoryStorage()}
	if contents != nil {
		if err := fs.MemoryStorage.Write(testPricingFile, contents); err != nil {
			t.Fatalf("seeding %s: %v", testPricingFile, err)
		}
	}
	return fs
}

func newTestProviderConfigOn(store storage.Storage) *ProviderConfig {
	return &ProviderConfig{
		configFile: config.NewConfigFile(store, testPricingFile),
	}
}

func TestProviderConfigGetCustomPricingData(t *testing.T) {
	errDenied := errors.New("mkdir /var/configs: permission denied")

	cases := []struct {
		name      string
		contents  []byte
		writeErr  error
		readErr   error
		existsErr error
		wantErr   bool
		wantCPU   string
		wantRAM   string
		// wantStoredCPU is the CPU price expected in the stored file afterwards, "" if no file.
		wantStoredCPU string
	}{
		{
			name:          "missing file is created with the default pricing",
			wantCPU:       "0.021811",
			wantRAM:       "0.002923",
			wantStoredCPU: "0.021811",
		},
		{
			name:     "missing file that cannot be written keeps the default pricing",
			writeErr: errDenied,
			wantCPU:  "0.021811",
			wantRAM:  "0.002923",
		},
		{
			name:          "existing file is used",
			contents:      []byte(`{"CPU":"1.5","RAM":"0.5"}`),
			writeErr:      errDenied,
			wantCPU:       "1.5",
			wantRAM:       "0.5",
			wantStoredCPU: "1.5",
		},
		{
			name:          "existing file that cannot be decoded is an error",
			contents:      []byte(`not json`),
			wantErr:       true,
			wantStoredCPU: "",
		},
		{
			name:     "existing file that cannot be read is an error",
			contents: []byte(`{"CPU":"1.5","RAM":"0.5"}`),
			readErr:  errors.New("read failed"),
			wantErr:  true,
			// The seeded file is still there.
			wantStoredCPU: "1.5",
		},
		{
			name:      "existence check that fails is an error",
			existsErr: errors.New("stat failed"),
			wantErr:   true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newFaultyStorage(t, tc.contents)
			store.writeErr = tc.writeErr
			store.readErr = tc.readErr
			store.existsErr = tc.existsErr
			pc := newTestProviderConfigOn(store)

			got, err := pc.GetCustomPricingData()
			if tc.wantErr {
				if err == nil {
					t.Fatalf("GetCustomPricingData() error = nil, want an error")
				}
			} else {
				if err != nil {
					t.Fatalf("GetCustomPricingData() error = %v, want nil", err)
				}
				if got == nil {
					t.Fatalf("GetCustomPricingData() = nil, want pricing")
				}
				if got.CPU != tc.wantCPU || got.RAM != tc.wantRAM {
					t.Errorf("GetCustomPricingData() CPU, RAM = %q, %q, want %q, %q", got.CPU, got.RAM, tc.wantCPU, tc.wantRAM)
				}
			}

			stored, readErr := store.MemoryStorage.Read(testPricingFile)
			if tc.wantStoredCPU == "" {
				if readErr == nil && tc.contents == nil {
					t.Errorf("%s was written, want no file", testPricingFile)
				}
				return
			}
			if readErr != nil {
				t.Fatalf("reading stored %s: %v", testPricingFile, readErr)
			}
			var storedPricing models.CustomPricing
			if err := json.Unmarshal(stored, &storedPricing); err != nil {
				t.Fatalf("decoding stored %s: %v", testPricingFile, err)
			}
			if storedPricing.CPU != tc.wantStoredCPU {
				t.Errorf("stored CPU = %q, want %q", storedPricing.CPU, tc.wantStoredCPU)
			}
		})
	}
}

// captureLog sends the package logger to a buffer until the test ends.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()

	original := *log.GetLogger()
	var buf bytes.Buffer
	logger := zerolog.New(&buf)
	log.SetLogger(&logger)
	t.Cleanup(func() { log.SetLogger(&original) })
	return &buf
}

func TestProviderConfigUnwritableConfigIsTriedOnce(t *testing.T) {
	logs := captureLog(t)
	store := newFaultyStorage(t, nil)
	store.writeErr = errors.New("mkdir /var/configs: permission denied")
	pc := newTestProviderConfigOn(store)

	for call := 1; call <= 2; call++ {
		if _, err := pc.GetCustomPricingData(); err != nil {
			t.Fatalf("GetCustomPricingData() call %d error = %v, want nil", call, err)
		}
	}

	if store.writes != 1 {
		t.Errorf("config file writes = %d, want 1", store.writes)
	}
	if got := strings.Count(logs.String(), "Could not write Custom Pricing file"); got != 1 {
		t.Errorf("write failures logged = %d, want 1; log:\n%s", got, logs.String())
	}
}

func TestProviderConfigUpdateReportsUnwritableConfig(t *testing.T) {
	store := newFaultyStorage(t, nil)
	store.writeErr = errors.New("mkdir /var/configs: permission denied")
	pc := newTestProviderConfigOn(store)

	// A price change that cannot be saved must be reported to the caller, both before and after
	// the default pricing has been loaded.
	if _, err := pc.UpdateFromMap(map[string]string{"CPU": "2.0"}); err == nil {
		t.Fatal("UpdateFromMap() before loading error = nil, want the write error")
	}
	_, _ = pc.GetCustomPricingData()
	if _, err := pc.UpdateFromMap(map[string]string{"CPU": "3.0"}); err == nil {
		t.Fatal("UpdateFromMap() after loading error = nil, want the write error")
	}
}

func TestCustomProviderPricesNodesWhenConfigIsUnwritable(t *testing.T) {
	store := newFaultyStorage(t, nil)
	store.writeErr = errors.New("mkdir /var/configs: permission denied")
	cp := &CustomProvider{Config: newTestProviderConfigOn(store)}

	if err := cp.DownloadPricingData(); err != nil {
		t.Fatalf("DownloadPricingData() error = %v, want nil", err)
	}

	node, _, err := cp.NodePricing(cp.GetKey(map[string]string{}, nil))
	if err != nil {
		t.Fatalf("NodePricing() error = %v", err)
	}
	if node.VCPUCost != "0.021811" || node.RAMCost != "0.002923" {
		t.Errorf("NodePricing() VCPUCost, RAMCost = %q, %q, want %q, %q", node.VCPUCost, node.RAMCost, "0.021811", "0.002923")
	}
}
