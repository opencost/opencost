package alibaba

import (
	"strings"
	"testing"

	"github.com/aliyun/alibaba-cloud-sdk-go/sdk/requests"
	"github.com/aliyun/alibaba-cloud-sdk-go/services/bssopenapi"
)

func TestBuildQueryInstanceBillRequest_RespectsIsBillingItem(t *testing.T) {
	reqFalse := buildQueryInstanceBillRequest(false, "https", "DAILY", "2026-12", "2026-12-30", 2)
	if reqFalse.IsBillingItem != requests.NewBoolean(false) {
		t.Fatalf("IsBillingItem = %q, want %q", reqFalse.IsBillingItem, requests.NewBoolean(false))
	}
	reqTrue := buildQueryInstanceBillRequest(true, "https", "DAILY", "2026-12", "2026-12-30", 1)
	if reqTrue.IsBillingItem != requests.NewBoolean(true) {
		t.Fatalf("IsBillingItem = %q, want %q", reqTrue.IsBillingItem, requests.NewBoolean(true))
	}
}

func TestQueryBoaPaginatedWith_StopsWhenCallbackReturnsFalse(t *testing.T) {
	calls := 0
	err := queryBoaPaginatedWith(func(pageNum int) (*bssopenapi.QueryInstanceBillResponse, error) {
		calls++
		resp := &bssopenapi.QueryInstanceBillResponse{}
		resp.Data.TotalCount = 100
		resp.Data.PageSize = 10
		return resp, nil
	}, "2026-12", "2026-12-30", func(*bssopenapi.QueryInstanceBillResponse) bool {
		return false
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if calls != 1 {
		t.Fatalf("calls = %d, want 1", calls)
	}
}

func TestQueryBoaPaginatedWith_ErrorsOnZeroPageSizeInsteadOfLooping(t *testing.T) {
	calls := 0
	err := queryBoaPaginatedWith(func(pageNum int) (*bssopenapi.QueryInstanceBillResponse, error) {
		calls++
		if calls > 3 {
			t.Fatalf("infinite loop detected (calls=%d)", calls)
		}
		resp := &bssopenapi.QueryInstanceBillResponse{}
		resp.Data.TotalCount = 50
		resp.Data.PageSize = 0
		return resp, nil
	}, "2026-12", "2026-12-30", func(*bssopenapi.QueryInstanceBillResponse) bool {
		return true
	})
	if err == nil || !strings.Contains(err.Error(), "invalid PageSize") {
		t.Fatalf("expected invalid PageSize error, got %v", err)
	}
	if calls != 1 {
		t.Fatalf("calls = %d, want 1", calls)
	}
}

func TestQueryBoaPaginatedWith_ErrorsOnNilResponse(t *testing.T) {
	err := queryBoaPaginatedWith(func(pageNum int) (*bssopenapi.QueryInstanceBillResponse, error) {
		return nil, nil
	}, "2026-12", "2026-12-30", func(*bssopenapi.QueryInstanceBillResponse) bool {
		return true
	})
	if err == nil || !strings.Contains(err.Error(), "nil response") {
		t.Fatalf("expected nil response error, got %v", err)
	}
}

func TestQueryBoaPaginatedWith_PaginatesMultiplePages(t *testing.T) {
	var pages []int
	err := queryBoaPaginatedWith(func(pageNum int) (*bssopenapi.QueryInstanceBillResponse, error) {
		pages = append(pages, pageNum)
		resp := &bssopenapi.QueryInstanceBillResponse{}
		resp.Data.TotalCount = 25
		resp.Data.PageSize = 10
		return resp, nil
	}, "2026-12", "2026-12-30", func(*bssopenapi.QueryInstanceBillResponse) bool {
		return true
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(pages) != 3 {
		t.Fatalf("pages = %v, want [1 2 3]", pages)
	}
}
