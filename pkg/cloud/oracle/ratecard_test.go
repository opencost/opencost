package oracle

import (
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRCSForKey(t *testing.T) {
	rcs, server := testSetupRateCardStore(t)
	defer server.Close()

	testCases := map[string]struct {
		cost string
		arm  bool
	}{
		"VM.DenseIO.E4.Flex": {
			"0.014061",
			false,
		},
		"BM.GPU3.8": {
			"3.01455",
			false,
		},
		"Pod.Standard.A1.Flex": {
			"0.0115",
			true,
		},
		"VM.Standard.E4.Flex": {
			"0.014000",
			false,
		},
		"VM.Standard.E3.Flex": {
			"0.014000",
			false,
		},
		"unknown-shape.2o.32g.1_2b": {
			"0.600000",
			false,
		},
		"unknown-shape": {
			"0.600000",
			false,
		},
	}

	for instanceType, testCase := range testCases {
		t.Run(instanceType, func(t *testing.T) {
			key := &oracleKey{
				instanceType: instanceType,
				labels:       make(map[string]string),
			}
			if testCase.arm {
				key.labels["kubernetes.io/arch"] = "arm64"
			}
			node, _, err := rcs.ForKey(key, DefaultPricing{
				OCPU:   "0.2",
				Memory: "0.1",
				GPU:    "0.3",
			})
			require.NoError(t, err)
			assertFloatStrings(t, testCase.cost, node.Cost, 0.001)
		})
	}
}

func TestRCSForKey_KarpenterFlexShape(t *testing.T) {
	rcs, server := testSetupRateCardStore(t)
	defer server.Close()

	defaultPricing := DefaultPricing{
		OCPU:   "0.2",
		Memory: "0.1",
		GPU:    "0.3",
	}

	testCases := map[string]struct {
		baseShape     string
		flexShape     string
		cpuMultiplier float64
		assertCost    bool
	}{
		"baseline-1_1": {
			baseShape:     "VM.Standard.E3.Flex",
			flexShape:     "VM.Standard.E3.Flex.2o.32g.1_1b",
			cpuMultiplier: 1,
			assertCost:    true,
		},
		"baseline-1_2": {
			baseShape:     "VM.Standard.E4.Flex",
			flexShape:     "VM.Standard.E4.Flex.8o.32g.1_2b",
			cpuMultiplier: 0.5,
		},
		"baseline-1_8": {
			baseShape:     "VM.Standard.E4.Flex",
			flexShape:     "VM.Standard.E4.Flex.8o.32g.1_8b",
			cpuMultiplier: 0.125,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			baseNode, _, err := rcs.ForKey(&oracleKey{instanceType: testCase.baseShape, labels: make(map[string]string)}, defaultPricing)
			require.NoError(t, err)

			flexNode, _, err := rcs.ForKey(&oracleKey{instanceType: testCase.flexShape, labels: make(map[string]string)}, defaultPricing)
			require.NoError(t, err)

			assertFloatStrings(t, baseNode.RAMCost, flexNode.RAMCost, 0.000001)
			assert.InDelta(t, mustParseFloat(t, baseNode.VCPUCost)*testCase.cpuMultiplier, mustParseFloat(t, flexNode.VCPUCost), 0.000001)
			if testCase.assertCost {
				assertFloatStrings(t, baseNode.Cost, flexNode.Cost, 0.000001)
			}
		})
	}
}

func TestRCSForPVK(t *testing.T) {
	rcs, server := testSetupRateCardStore(t)
	defer server.Close()

	var testCases = map[string]struct {
		cost string
	}{
		// Balanced, the default of both drivers: (0.0255 + 10 * 0.0017) / 744.
		driverOCIBV: {
			"0.000057",
		},
		driverOCI: {
			"0.000057",
		},
		"unknown": {
			"0.25",
		},
	}

	for driver, testCase := range testCases {
		t.Run(driver, func(t *testing.T) {
			pvk := &oraclePVKey{
				driver: driver,
			}
			pv, err := rcs.ForPVK(pvk, DefaultPricing{
				Storage: "0.25",
			})
			require.NoError(t, err)
			assertFloatStrings(t, testCase.cost, pv.Cost, 0.00001)
		})
	}
}

func TestRCSForKey_VCPUsPerOCPU(t *testing.T) {
	rcs, server := testSetupRateCardStore(t)
	defer server.Close()

	// One OCPU is two vCPUs on x86 and on AmpereOne (A2, A4), and one on Ampere Altra (A1):
	// https://docs.oracle.com/en-us/iaas/Content/Compute/References/computeshapes.htm
	testCases := map[string]struct {
		arch     string
		vcpuCost float64
		ramCost  float64
	}{
		"VM.Standard.E5.Flex": {"amd64", 0.03 / 2, 0.002},
		"VM.Standard.A1.Flex": {"arm64", 0.01, 0.0015},
		"VM.Standard.A4.Flex": {"arm64", 0.0138 / 2, 0.0027},
	}

	for instanceType, testCase := range testCases {
		t.Run(instanceType, func(t *testing.T) {
			key := &oracleKey{
				instanceType: instanceType,
				labels:       map[string]string{"kubernetes.io/arch": testCase.arch},
			}
			node, _, err := rcs.ForKey(key, DefaultPricing{OCPU: "0.2", Memory: "0.1", GPU: "0.3"})
			require.NoError(t, err)
			assert.InDelta(t, testCase.vcpuCost, mustParseFloat(t, node.VCPUCost), 0.000001)
			assert.InDelta(t, testCase.ramCost, mustParseFloat(t, node.RAMCost), 0.000001)
		})
	}
}

func TestRCSForPVK_PerformanceUnits(t *testing.T) {
	rcs, server := testSetupRateCardStore(t)
	defer server.Close()

	testCases := map[string]struct {
		parameters map[string]string
		cost       float64
	}{
		"default is balanced":   {nil, (0.0255 + 10*0.0017) / 744},
		"lower cost":            {map[string]string{"vpusPerGB": "0"}, 0.0255 / 744},
		"higher performance":    {map[string]string{"vpusPerGB": "20"}, (0.0255 + 20*0.0017) / 744},
		"unparsable is default": {map[string]string{"vpusPerGB": "fast"}, (0.0255 + 10*0.0017) / 744},
		"infinity is default":   {map[string]string{"vpusPerGB": "Inf"}, (0.0255 + 10*0.0017) / 744},
		"+infinity is default":  {map[string]string{"vpusPerGB": "+Infinity"}, (0.0255 + 10*0.0017) / 744},
		"NaN is default":        {map[string]string{"vpusPerGB": "NaN"}, (0.0255 + 10*0.0017) / 744},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			pvk := &oraclePVKey{driver: driverOCIBV, parameters: testCase.parameters}
			pv, err := rcs.ForPVK(pvk, DefaultPricing{Storage: "0.25"})
			require.NoError(t, err)
			assert.InDelta(t, testCase.cost, mustParseFloat(t, pv.Cost), 0.0000001)
		})
	}
}

func TestRCSEgressForRegion(t *testing.T) {
	rcs, server := testSetupRateCardStore(t)
	defer server.Close()

	var testCases = map[string]struct {
		cost float64
	}{
		"ap-mumbai-1": {
			0.025,
		},
		"sa-saopaulo-1": {
			0.025,
		},
		"me-dubai-1": {
			0.05,
		},
		"af-johannesburg-1": {
			0.05,
		},
		"il-jerusalem-1": {
			0.05,
		},
		"eu-madrid-1": {
			0.0085,
		},
		"uk-cardiff-1": {
			0.0085,
		},
		"mx-monterrey-1": {
			0.0085,
		},
		"us-chicago-1": {
			0.0085,
		},
		"ca-montreal-1": {
			0.0085,
		},
		"unknown": {
			0.000123,
		},
	}
	for region, testCase := range testCases {
		net, err := rcs.ForEgressRegion(region, DefaultPricing{
			Egress: "0.000123",
		})
		assert.NoError(t, err)
		assert.InDelta(t, float64(0), net.ZoneNetworkEgressCost, 0.1)
		assert.InDelta(t, testCase.cost, net.RegionNetworkEgressCost, 0.001)
		assert.InDelta(t, testCase.cost, net.InternetNetworkEgressCost, 0.001)
	}
}

func testSetupRateCardStore(t *testing.T) (*RateCardStore, *httptest.Server) {
	pricesUSDBytes, err := os.ReadFile("test/prices_usd.json")
	require.NoError(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write(pricesUSDBytes)
	}))

	rcs := NewRateCardStore(server.URL, currencyCodeUSD)
	store, err := rcs.Refresh()
	require.NoError(t, err)
	require.NotEmpty(t, store)
	return rcs, server
}

func assertFloatStrings(t *testing.T, s1, s2 string, delta float64) {
	t.Helper()
	f1, err := strconv.ParseFloat(s1, 64)
	require.NoError(t, err)
	f2, err := strconv.ParseFloat(s2, 64)
	require.NoError(t, err)
	assert.InDelta(t, f1, f2, delta)
}

func mustParseFloat(t *testing.T, s string) float64 {
	t.Helper()
	f, err := strconv.ParseFloat(s, 64)
	require.NoError(t, err)
	return f
}

func TestRCSRefresh_KeepsPricesOnEmptyPriceList(t *testing.T) {
	for _, body := range []string{`{}`, `{"items":[]}`} {
		t.Run(body, func(t *testing.T) {
			rcs, server := testSetupRateCardStore(t)
			defer server.Close()
			held := rcs.Store()
			require.NotEmpty(t, held)

			empty := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusOK)
				w.Write([]byte(body))
			}))
			defer empty.Close()
			rcs.url = empty.URL

			// An empty price list is an outage, not a price list: it is refused, and the prices
			// already held stay in use.
			_, err := rcs.Refresh()
			assert.Error(t, err)
			assert.Equal(t, held, rcs.Store())
		})
	}
}

func TestItemToRateCard_FirstNonZeroRangePrice(t *testing.T) {
	type priceInput struct {
		model string
		value float64
	}

	makeItem := func(prices ...priceInput) Item {
		rawPrices := make([]struct {
			Model string  `json:"model"`
			Value float64 `json:"value"`
		}, len(prices))
		for i, p := range prices {
			rawPrices[i].Model = p.model
			rawPrices[i].Value = p.value
		}
		return Item{
			PartNumber:  "B99999",
			DisplayName: "Test Range Product",
			MetricName:  "Unit Per Hour",
			CurrencyCodeLocalizations: []struct {
				CurrencyCode string `json:"currencyCode"`
				Prices       []struct {
					Model string  `json:"model"`
					Value float64 `json:"value"`
				} `json:"prices"`
			}{
				{
					CurrencyCode: currencyCodeUSD,
					Prices:       rawPrices,
				},
			},
		}
	}

	testCases := []struct {
		name      string
		item      Item
		wantPrice float64
		wantModel string
	}{
		{
			name: "multiple positive range tiers selects first",
			item: makeItem(
				priceInput{model: "PAY_AS_YOU_GO", value: 372.0},
				priceInput{model: "VOLUME_DISCOUNT", value: 260.4},
				priceInput{model: "DEEP_DISCOUNT", value: 100.0},
			),
			wantPrice: 372.0,
			wantModel: "PAY_AS_YOU_GO",
		},
		{
			name: "leading zero free tier skipped for first positive tier",
			item: makeItem(
				priceInput{model: "FREE_TIER", value: 0},
				priceInput{model: "TIER_1", value: 0.1},
				priceInput{model: "TIER_2", value: 0.005},
			),
			wantPrice: 0.1,
			wantModel: "TIER_1",
		},
		{
			name:      "all zero tiers returns zero",
			item:      makeItem(priceInput{model: "FREE", value: 0}),
			wantPrice: 0,
			wantModel: "",
		},
		{
			name:      "no localizations returns zero",
			item:      Item{PartNumber: "B00000", DisplayName: "Empty"},
			wantPrice: 0,
			wantModel: "",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.item.toRateCard()
			assert.Equal(t, tc.wantPrice, got.UnitPrice)
			assert.Equal(t, tc.wantModel, got.Model)
		})
	}

	t.Run("fixture range-priced SKU uses first non-zero tier", func(t *testing.T) {
		rcs, server := testSetupRateCardStore(t)
		defer server.Close()

		store := rcs.Store()
		require.Contains(t, store, "B97172")
		assert.Equal(t, 0.1, store["B97172"].UnitPrice)
	})
}
