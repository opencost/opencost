package azure

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	autorestazure "github.com/Azure/go-autorest/autorest/azure"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"

	"github.com/opencost/opencost/pkg/cloud/httputil"
	"github.com/opencost/opencost/pkg/cloud/models"
)

const (
	testRegion    = "eastus"
	testInstance  = "Standard_D4s_v3"
	testGPUSize   = "Standard_NC6"
	testNodeKey   = testRegion + "," + testInstance + ",ondemand"
	testGPUKey    = testRegion + "," + testGPUSize + ",ondemand"
	testPVKey     = testRegion + ",premium_ssd"
	testWaitLimit = 10 * time.Second

	testRetailPayload = `{"Items":[
		{"skuName":"D4s v3","productName":"Virtual Machines DSv3 Series","retailPrice":0.192},
		{"skuName":"D4s v3","productName":"Virtual Machines DSv3 Series Windows","retailPrice":0.376},
		{"skuName":"D4s v3 Spot","productName":"Virtual Machines DSv3 Series","retailPrice":0.05}
	]}`
)

type retailAPIFunc func(*http.Request) (*http.Response, error)

func (f retailAPIFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// fakeRetailAPI answers retail price requests in place of the real endpoint.
func fakeRetailAPI(t *testing.T, handle retailAPIFunc) {
	t.Helper()
	client := httputil.BoundedClient()
	previous := client.Transport
	client.Transport = handle
	t.Cleanup(func() { client.Transport = previous })
}

func retailResponse(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func testPricingConfig() *models.CustomPricing {
	// Every field GetConfig would default is set, so it never writes to this.
	return &models.CustomPricing{
		CPU:                 "0.03",
		RAM:                 "0.004",
		GPU:                 "0.95",
		SpotCPU:             "0.006",
		SpotRAM:             "0.0008",
		SpotGPU:             "0.3",
		Discount:            "0%",
		NegotiatedDiscount:  "0%",
		CurrencyCode:        "USD",
		AzureBillingRegion:  "US",
		AzureOfferDurableID: "MS-AZR-0003p",
		SpotLabel:           defaultSpotLabel,
		SpotLabelValue:      defaultSpotLabelValue,
	}
}

func newTestAzure(pricing map[string]*AzurePricing) *Azure {
	return &Azure{
		Config:  &azureMockConfig{customPricing: testPricingConfig()},
		Pricing: pricing,
	}
}

func testKey(instance string, extra ...string) *azureKey {
	labels := map[string]string{
		v1.LabelTopologyRegion:     testRegion,
		v1.LabelInstanceTypeStable: instance,
	}
	for i := 0; i+1 < len(extra); i += 2 {
		labels[extra[i]] = extra[i+1]
	}
	return &azureKey{Labels: labels, GPULabel: "accelerator", GPULabelValue: "nvidia"}
}

// heldLookup is a NodePricing call waiting on a retail API that stays silent
// until release is called.
type heldLookup struct {
	release func()
	done    chan struct{}
	node    *models.Node
	err     error
}

func startHeldLookup(t *testing.T, az *Azure, key models.Key) *heldLookup {
	t.Helper()
	requested := make(chan struct{})
	reply := make(chan struct{})
	fakeRetailAPI(t, func(*http.Request) (*http.Response, error) {
		close(requested)
		<-reply
		return retailResponse(http.StatusOK, testRetailPayload), nil
	})

	lookup := &heldLookup{
		release: sync.OnceFunc(func() { close(reply) }),
		done:    make(chan struct{}),
	}
	go func() {
		defer close(lookup.done)
		lookup.node, _, lookup.err = az.NodePricing(key)
	}()
	t.Cleanup(func() {
		lookup.release()
		<-lookup.done
	})

	select {
	case <-requested:
	case <-time.After(testWaitLimit):
		t.Fatal("NodePricing did not call the retail price API")
	}
	return lookup
}

func TestNodePricingDoesNotHoldLockDuringRetailLookup(t *testing.T) {
	az := newTestAzure(nil)
	lookup := startHeldLookup(t, az, testKey(testInstance))

	require.True(t, az.DownloadPricingDataLock.TryLock(), "the pricing lock is held while waiting for the retail price API")
	az.DownloadPricingDataLock.Unlock()

	lookup.release()
	<-lookup.done
	require.NoError(t, lookup.err)
	assert.Equal(t, "0.192000", lookup.node.Cost)
	require.Contains(t, az.Pricing, testNodeKey)
	assert.Equal(t, "0.192000", az.Pricing[testNodeKey].Node.Cost)
}

func TestNodePricingKeepsPriceStoredDuringRetailLookup(t *testing.T) {
	az := newTestAzure(nil)
	lookup := startHeldLookup(t, az, testKey(testInstance))

	stored := &AzurePricing{Node: &models.Node{Cost: "0.111"}}
	require.True(t, az.DownloadPricingDataLock.TryLock(), "the pricing lock is held while waiting for the retail price API")
	az.Pricing = map[string]*AzurePricing{testNodeKey: stored}
	az.DownloadPricingDataLock.Unlock()

	lookup.release()
	<-lookup.done
	require.NoError(t, lookup.err)
	assert.Equal(t, "0.111", lookup.node.Cost)
	assert.Same(t, stored, az.Pricing[testNodeKey])
	assert.NotSame(t, stored.Node, lookup.node)
}

func TestNodePricingStoresRetailPriceUnderWriteLock(t *testing.T) {
	az := newTestAzure(map[string]*AzurePricing{})
	lookup := startHeldLookup(t, az, testKey(testInstance))

	az.DownloadPricingDataLock.RLock()
	unlock := sync.OnceFunc(az.DownloadPricingDataLock.RUnlock)
	t.Cleanup(unlock)
	lookup.release()

	// TryRLock fails once a writer is queued behind the read lock held here.
	deadline := time.Now().Add(testWaitLimit)
	for az.DownloadPricingDataLock.TryRLock() {
		az.DownloadPricingDataLock.RUnlock()
		select {
		case <-lookup.done:
			t.Fatal("NodePricing stored a price without waiting for the write lock")
		default:
		}
		require.True(t, time.Now().Before(deadline), "NodePricing never asked for the write lock")
		runtime.Gosched()
	}
	assert.NotContains(t, az.Pricing, testNodeKey)

	unlock()
	<-lookup.done
	require.NoError(t, lookup.err)
	assert.Contains(t, az.Pricing, testNodeKey)
}

func TestNodePricingGPUCountIsPerNode(t *testing.T) {
	sources := []struct {
		name    string
		pricing func() map[string]*AzurePricing
	}{
		{
			name: "price already cached",
			pricing: func() map[string]*AzurePricing {
				return map[string]*AzurePricing{testGPUKey: {Node: &models.Node{Cost: "0.9"}}}
			},
		},
		{
			name:    "price from retail lookup",
			pricing: func() map[string]*AzurePricing { return nil },
		},
	}
	gpuKey := testKey(testGPUSize, "accelerator", "nvidia")
	plainKey := testKey(testGPUSize)

	for _, source := range sources {
		for _, gpuFirst := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, GPU node first %t", source.name, gpuFirst), func(t *testing.T) {
				fakeRetailAPI(t, func(*http.Request) (*http.Response, error) {
					return retailResponse(http.StatusOK, testRetailPayload), nil
				})
				az := newTestAzure(source.pricing())

				keys := []*azureKey{gpuKey, plainKey}
				if !gpuFirst {
					keys = []*azureKey{plainKey, gpuKey}
				}
				nodes := map[*azureKey]*models.Node{}
				for _, key := range keys {
					node, _, err := az.NodePricing(key)
					require.NoError(t, err)
					nodes[key] = node
				}

				assert.Equal(t, "1", nodes[gpuKey].GPU)
				assert.Empty(t, nodes[plainKey].GPU)
				require.Contains(t, az.Pricing, testGPUKey)
				assert.Empty(t, az.Pricing[testGPUKey].Node.GPU, "the cached entry was changed")

				nodes[plainKey].Cost = "changed"
				assert.NotEqual(t, "changed", nodes[gpuKey].Cost, "callers share a node")
				assert.NotEqual(t, "changed", az.Pricing[testGPUKey].Node.Cost, "a caller can change the cache")
			})
		}
	}
}

// waitingForReadLock reports whether a goroutine that is inside method is
// blocked taking a read lock.
func waitingForReadLock(method string) bool {
	buf := make([]byte, 1<<20)
	for _, stack := range strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
		header, frames, _ := strings.Cut(stack, "\n")
		if strings.Contains(header, "[sync.RWMutex.RLock") && strings.Contains(frames, "."+method+"(") {
			return true
		}
	}
	return false
}

func TestAzurePricingSnapshots(t *testing.T) {
	snapshots := []struct {
		name string
		get  func(*testing.T, *Azure) interface{}
	}{
		{
			name: "AllNodePricing",
			get: func(t *testing.T, az *Azure) interface{} {
				all, err := az.AllNodePricing()
				assert.NoError(t, err)
				return all
			},
		},
		{
			name: "PricingSourceSummary",
			get:  func(_ *testing.T, az *Azure) interface{} { return az.PricingSourceSummary() },
		},
	}
	cache := func() map[string]*AzurePricing {
		return map[string]*AzurePricing{
			testNodeKey: {Node: &models.Node{Cost: "0.192", BaseCPUPrice: "old"}},
			testPVKey:   {PV: &models.PV{Cost: "0.0002"}},
		}
	}

	for _, snapshot := range snapshots {
		t.Run(snapshot.name, func(t *testing.T) {
			t.Run("waits for the write lock", func(t *testing.T) {
				az := newTestAzure(cache())
				az.DownloadPricingDataLock.Lock()
				unlock := sync.OnceFunc(az.DownloadPricingDataLock.Unlock)

				var got interface{}
				done := make(chan struct{})
				go func() {
					defer close(done)
					got = snapshot.get(t, az)
				}()
				t.Cleanup(func() {
					unlock()
					<-done
				})

				deadline := time.Now().Add(testWaitLimit)
				for !waitingForReadLock("(*Azure)." + snapshot.name) {
					select {
					case <-done:
						t.Fatal("the prices were read without waiting for the write lock")
					default:
					}
					require.True(t, time.Now().Before(deadline), "the read lock was never asked for")
					runtime.Gosched()
				}
				az.Pricing["added"] = &AzurePricing{}

				unlock()
				<-done
				assert.Contains(t, got, "added")
			})

			t.Run("same type and JSON as the cache", func(t *testing.T) {
				az := newTestAzure(cache())
				got := snapshot.get(t, az)
				require.IsType(t, map[string]*AzurePricing{}, got)

				want, err := json.Marshal(cache())
				require.NoError(t, err)
				gotJSON, err := json.Marshal(got)
				require.NoError(t, err)
				assert.JSONEq(t, string(want), string(gotJSON))
			})

			t.Run("no prices loaded", func(t *testing.T) {
				gotJSON, err := json.Marshal(snapshot.get(t, newTestAzure(nil)))
				require.NoError(t, err)
				assert.Equal(t, "null", string(gotJSON))
			})

			t.Run("changing the result leaves the prices alone", func(t *testing.T) {
				az := newTestAzure(cache())
				got := snapshot.get(t, az).(map[string]*AzurePricing)

				got[testNodeKey].Node.Cost = "changed"
				got[testPVKey].PV.Cost = "changed"
				delete(got, testPVKey)
				got["added"] = &AzurePricing{}

				assert.Equal(t, cache(), az.Pricing)
			})

			t.Run("later refresh leaves the result alone", func(t *testing.T) {
				az := newTestAzure(cache())
				got := snapshot.get(t, az).(map[string]*AzurePricing)

				require.NoError(t, az.RefreshCustomPricing())

				assert.Equal(t, "old", got[testNodeKey].Node.BaseCPUPrice)
				assert.Equal(t, "0.03", az.Pricing[testNodeKey].Node.BaseCPUPrice)
			})
		})
	}
}

func TestNodePricingReturnedPrices(t *testing.T) {
	spot := []string{defaultSpotLabel, defaultSpotLabelValue}
	windows := []string{v1.LabelOSStable, azureWindowsOS}
	cached := map[string]*AzurePricing{
		testNodeKey: {Node: &models.Node{Cost: "0.2", BaseCPUPrice: "0.03"}},
		testRegion + "," + testInstance + ",spot":             {Node: &models.Node{Cost: "0.04", UsageType: "spot"}},
		testRegion + "," + testInstance + ",ondemand,windows": {Node: &models.Node{Cost: "0.4"}},
	}

	cases := []struct {
		name    string
		key     *azureKey
		cached  bool
		lookup  int
		want    models.Node
		entries int
	}{
		{
			name:    "cached node",
			key:     testKey(testInstance),
			cached:  true,
			want:    models.Node{Cost: "0.2", BaseCPUPrice: "0.03"},
			entries: 3,
		},
		{
			name:    "cached spot node",
			key:     testKey(testInstance, spot...),
			cached:  true,
			want:    models.Node{Cost: "0.04", UsageType: "spot"},
			entries: 3,
		},
		{
			name:    "cached Windows node",
			key:     testKey(testInstance, windows...),
			cached:  true,
			want:    models.Node{Cost: "0.4"},
			entries: 3,
		},
		{
			name:    "retail node",
			key:     testKey(testInstance),
			lookup:  http.StatusOK,
			want:    models.Node{Cost: "0.192000"},
			entries: 1,
		},
		{
			name:    "retail spot node",
			key:     testKey(testInstance, spot...),
			lookup:  http.StatusOK,
			want:    models.Node{Cost: "0.050000", UsageType: "spot"},
			entries: 1,
		},
		{
			name:    "retail Windows node",
			key:     testKey(testInstance, windows...),
			lookup:  http.StatusOK,
			want:    models.Node{Cost: "0.376000"},
			entries: 1,
		},
		{
			name:   "failed lookup",
			key:    testKey(testInstance),
			lookup: http.StatusInternalServerError,
			want:   models.Node{VCPUCost: "0.03", RAMCost: "0.004", UsesBaseCPUPrice: true},
		},
		{
			name:   "failed lookup, spot node",
			key:    testKey(testInstance, spot...),
			lookup: http.StatusInternalServerError,
			want:   models.Node{VCPUCost: "0.006", RAMCost: "0.0008", UsesBaseCPUPrice: true},
		},
		{
			name:   "failed lookup, GPU node",
			key:    testKey(testGPUSize, "accelerator", "nvidia"),
			lookup: http.StatusInternalServerError,
			want:   models.Node{VCPUCost: "0.03", RAMCost: "0.004", UsesBaseCPUPrice: true, GPU: "1", GPUCost: "0.95"},
		},
		{
			name:   "failed lookup, virtual node",
			key:    testKey(testInstance, "kubernetes.io/hostname", "virtual-node-aci-linux"),
			lookup: http.StatusInternalServerError,
			want:   models.Node{VCPUCost: "0", RAMCost: "0"},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			requests := 0
			fakeRetailAPI(t, func(*http.Request) (*http.Response, error) {
				requests++
				return retailResponse(c.lookup, testRetailPayload), nil
			})
			az := newTestAzure(nil)
			if c.cached {
				az.Pricing = cached
			}

			for range 2 {
				node, _, err := az.NodePricing(c.key)
				require.NoError(t, err)
				assert.Equal(t, &c.want, node)
			}

			assert.Len(t, az.Pricing, c.entries)
			switch {
			case c.cached:
				assert.Zero(t, requests)
			case c.lookup == http.StatusOK:
				assert.Equal(t, 1, requests)
			default:
				assert.Equal(t, 2, requests, "a failed lookup was cached")
			}
		})
	}
}

// fakeAzureManagement stands in for the public cloud endpoints that
// DownloadPricingData calls. The rate card filters it is asked for are sent on
// the returned channel.
func fakeAzureManagement(t *testing.T) <-chan string {
	t.Helper()
	filters := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/oauth2/token"):
			fmt.Fprint(w, `{"access_token":"token","token_type":"Bearer","expires_in":"3600","expires_on":"4102444800"}`)
		case strings.HasSuffix(r.URL.Path, "/RateCard"):
			filters <- r.URL.Query().Get("$filter")
			fmt.Fprint(w, `{"Meters":[]}`)
		case strings.HasSuffix(r.URL.Path, "/locations"):
			fmt.Fprint(w, `{"value":[]}`)
		case strings.HasSuffix(r.URL.Path, "/providers/Microsoft.Compute"):
			fmt.Fprint(w, `{"resourceTypes":[]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	previous := autorestazure.PublicCloud
	autorestazure.PublicCloud.ResourceManagerEndpoint = server.URL + "/"
	autorestazure.PublicCloud.ActiveDirectoryEndpoint = server.URL + "/"
	t.Cleanup(func() { autorestazure.PublicCloud = previous })
	return filters
}

func TestDownloadPricingDataLeavesSharedConfigAlone(t *testing.T) {
	cases := []struct {
		name          string
		configAccount string
		configOffer   string
		envAccount    string
		envOffer      string
		wantOffer     string
	}{
		{
			name:        "account and offer from the environment",
			configOffer: "MS-AZR-0003p",
			envAccount:  "env-account",
			envOffer:    "MS-AZR-env",
			wantOffer:   "MS-AZR-env",
		},
		{
			name:          "account and offer from the config",
			configAccount: "config-account",
			configOffer:   "MS-AZR-config",
			wantOffer:     "MS-AZR-config",
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("AZURE_BILLING_ACCOUNT", c.envAccount)
			t.Setenv("AZURE_OFFER_ID", c.envOffer)
			filters := fakeAzureManagement(t)

			config := testPricingConfig()
			config.AzureBillingAccount = c.configAccount
			config.AzureOfferDurableID = c.configOffer
			config.AzureSubscriptionID = "subscription"
			config.AzureClientID = "client"
			config.AzureClientSecret = "secret"
			// The price sheet client rejects an underscore in a tenant ID, so
			// the price sheet download fails before it sends a request.
			config.AzureTenantID = "test_tenant"
			want := *config
			az := &Azure{Config: &azureMockConfig{customPricing: config}}

			require.NoError(t, az.DownloadPricingData())

			// A price sheet error shows the download had a billing account.
			require.Eventually(t, func() bool {
				az.DownloadPricingDataLock.RLock()
				defer az.DownloadPricingDataLock.RUnlock()
				return az.priceSheetPricingError != nil
			}, testWaitLimit, time.Millisecond, "the price sheet download did not run")
			assert.ErrorContains(t, az.priceSheetPricingError, "invalid tenantID")
			require.Len(t, filters, 1)
			assert.Contains(t, <-filters, "OfferDurableId eq '"+c.wantOffer+"'")
			assert.Equal(t, want, *config)
		})
	}
}

// Run with -race. Without it, this only catches a crash on concurrent map access.
func TestAzurePricingConcurrentAccess(t *testing.T) {
	const workers, rounds = 8, 25

	fakeRetailAPI(t, func(*http.Request) (*http.Response, error) {
		return retailResponse(http.StatusOK, testRetailPayload), nil
	})
	az := newTestAzure(map[string]*AzurePricing{
		testNodeKey: {Node: &models.Node{Cost: "0.2"}},
		testGPUKey:  {Node: &models.Node{Cost: "0.9"}},
		testPVKey:   {PV: &models.PV{Cost: "0.0002"}},
	})

	price := func(key *azureKey) {
		node, _, err := az.NodePricing(key)
		if assert.NoError(t, err) {
			_, err = json.Marshal(node)
			assert.NoError(t, err)
		}
	}
	tasks := []func(round int){
		// Every worker asks for the same new types, so lookups for one key overlap.
		func(round int) { price(testKey(fmt.Sprintf("Standard_New%d", round))) },
		func(int) { price(testKey(testInstance)) },
		func(int) { price(testKey(testGPUSize, "accelerator", "nvidia")) },
		func(int) {
			all, err := az.AllNodePricing()
			if assert.NoError(t, err) {
				_, err = json.Marshal(all)
				assert.NoError(t, err)
			}
		},
		func(int) {
			_, err := json.Marshal(az.PricingSourceSummary())
			assert.NoError(t, err)
		},
		func(int) { assert.NoError(t, az.RefreshCustomPricing()) },
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, task := range tasks {
		for range workers {
			wg.Go(func() {
				<-start
				for round := range rounds {
					task(round)
				}
			})
		}
	}
	close(start)
	wg.Wait()

	assert.Len(t, az.Pricing, 3+rounds)
}
