package costmodel

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/julienschmidt/httprouter"
	"github.com/stretchr/testify/assert"

	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/pkg/cloud/provider"
	"github.com/opencost/opencost/pkg/config"
)

func TestComputeAllocationHandlerSummary_FilterMatchesNothing(t *testing.T) {
	dataSource := source.NewMockOpenCostDataSource()
	dataSource.ResolutionValue = time.Minute
	a := &Accesses{Model: &CostModel{
		DataSource:    dataSource,
		BatchDuration: 24 * time.Hour,
		Provider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(config.NewConfigFileManager(nil), "default.json"),
		},
	}}

	for _, accumulate := range []string{"false", "true"} {
		t.Run("accumulate="+accumulate, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet,
				`/allocation/summary?window=1d&filter=namespace:%22none%22&accumulate=`+accumulate, nil)
			w := httptest.NewRecorder()

			a.ComputeAllocationHandlerSummary(w, r, httprouter.Params{})

			assert.Equal(t, http.StatusOK, w.Code, w.Body.String())
		})
	}
}
