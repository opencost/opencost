package alibaba

import (
	"fmt"
	"strings"

	bssopenapi "github.com/alibabacloud-go/bssopenapi-20171214/v5/client"
	util "github.com/alibabacloud-go/tea-utils/v2/service"
	"github.com/alibabacloud-go/tea/tea"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/pkg/cloud"
)

const (
	boaIsNode    = "i-"    // isNode if prefix of instance_id is i-
	boaIsDisk    = "d-"    // isDisk if prefix is disk is d-
	boaIsNetwork = "piece" //usage unit of network resource in Alibaba is Piece
)

type BoaQuerier struct {
	BOAConfiguration
	ConnectionStatus cloud.ConnectionStatus
}

func (bq *BoaQuerier) GetStatus() cloud.ConnectionStatus {
	// initialize status if it has not done so; this can happen if the integration is inactive
	if bq.ConnectionStatus.String() == "" {
		bq.ConnectionStatus = cloud.InitialStatus
	}
	return bq.ConnectionStatus
}

func (bq *BoaQuerier) Equals(config cloud.Config) bool {
	thatConfig, ok := config.(*BoaQuerier)
	if !ok {
		return false
	}

	return bq.BOAConfiguration.Equals(&thatConfig.BOAConfiguration)
}

// BoaItem is a single instance bill line returned by the BSS Open API QueryInstanceBill operation.
type BoaItem = bssopenapi.QueryInstanceBillResponseBodyDataItemsItem

// secrets returns the credential values of the configured authorizer so that they can be scrubbed from errors.
func (bq *BoaQuerier) secrets() []string {
	if ak, ok := bq.Authorizer.(*AccessKey); ok && ak != nil {
		return []string{ak.AccessKeyID, ak.AccessKeySecret}
	}
	return nil
}

// QueryInstanceBill performs the request to the BSS client and get the response for the current page number.
// The V2 SDK fixes the protocol on the client configuration, so invocationScheme only accepts "https" (or empty);
// plain http is refused. isBillingItem is accepted for compatibility but, as before, billing items are always requested.
func (bq *BoaQuerier) QueryInstanceBill(client *bssopenapi.Client, isBillingItem bool, invocationScheme, granularity, billingCycle, billingDate string, pageNum int) (*bssopenapi.QueryInstanceBillResponse, error) {
	if client == nil {
		return nil, fmt.Errorf("QueryInstanceBill: nil BSS Open API client")
	}
	if invocationScheme != "" && !strings.EqualFold(invocationScheme, "https") {
		return nil, fmt.Errorf("QueryInstanceBill: unsupported invocation scheme %q, only https is allowed", invocationScheme)
	}
	log.Debugf("QueryInstanceBill: query for BSS Open API for billing date: %s with pageNum: %d ", billingDate, pageNum)
	request := &bssopenapi.QueryInstanceBillRequest{
		BillingCycle:  tea.String(billingCycle),
		IsBillingItem: tea.Bool(true),
		Granularity:   tea.String(granularity),
		BillingDate:   tea.String(billingDate),
		PageNum:       tea.Int32(int32(pageNum)),
	}
	runtime := &util.RuntimeOptions{
		ConnectTimeout: tea.Int(alibabaConnectTimeoutMs),
		ReadTimeout:    tea.Int(alibabaReadTimeoutMs),
		Autoretry:      tea.Bool(false),
	}
	response, err := client.QueryInstanceBillWithOptions(request, runtime)
	if err != nil {
		return nil, fmt.Errorf("QueryInstanceBill: Failed to hit the BSS Open API with error for page num %d: %v", pageNum, redactSecrets(err, bq.secrets()...))
	}
	if response == nil || response.Body == nil || response.Body.Data == nil {
		return nil, fmt.Errorf("QueryInstanceBill: empty response from the BSS Open API for page num %d", pageNum)
	}
	log.Debugf("QueryInstanceBill: Total Number of total items for billing Date: %s pageNum: %d is %d", billingDate, pageNum, tea.Int32Value(response.Body.Data.TotalCount))
	return response, nil
}

// QueryBoaPaginated Calls the API in a paginated fashion. There's no paramter in API that can distinguish if it hasMorePages
// hence the logic of processedItem <= TotalItem.
func (bq *BoaQuerier) QueryBoaPaginated(client *bssopenapi.Client, isBillingItem bool, invocationScheme, granularity, billingCycle, billingDate string, fn func(*bssopenapi.QueryInstanceBillResponse) bool) error {
	pageNum := 1
	processedItem := 0 // setting default here to hit the API for the first time
	totalItem := 1
	for processedItem < totalItem {
		log.Debugf("QueryBoaPaginated: query for BSS Open API for billing date: %s with pageNum: %d", billingDate, pageNum)
		response, err := bq.QueryInstanceBill(client, isBillingItem, invocationScheme, granularity, billingCycle, billingDate, pageNum)
		if err != nil {
			return fmt.Errorf("QueryBoaPaginated for billing cycle : %s, billing date: %s, page num %d: %v", billingCycle, billingDate, pageNum, err)
		}
		fn(response)
		totalItem = int(tea.Int32Value(response.Body.Data.TotalCount))
		pageSize := int(tea.Int32Value(response.Body.Data.PageSize))
		if pageSize <= 0 {
			// shortcut: a page without a size can not make progress, stop instead of requesting the same page forever.
			break
		}
		processedItem += pageSize
		pageNum += 1
	}
	return nil
}

// GetBoaQueryInstanceBillFunc gives the item to the handler function in boaIntegration.go to process
// computeItem, topNItem and aggregatedItem
func GetBoaQueryInstanceBillFunc(fn func(*BoaItem) error, billingDate string) func(output *bssopenapi.QueryInstanceBillResponse) bool {
	processBOAItems := func(output *bssopenapi.QueryInstanceBillResponse) bool {
		// This could be connection error were unable to fetch response output from Client
		if output == nil || output.Body == nil || output.Body.Data == nil {
			log.Errorf("BoaQuerier: No Response from the ALibaba BSS Open API client for billing Date: %s", billingDate)
			return false
		}

		// These infer that the rest call was successful but the Cloud Usage resource for those days were 0
		if tea.Int32Value(output.Body.Data.TotalCount) == 0 {
			log.Warnf("BoaQuerier: Total Item Count is 0 for billing Date: %s ", billingDate)
			return false
		}

		if output.Body.Data.Items == nil {
			return true
		}
		for _, item := range output.Body.Data.Items.Item {
			if item == nil {
				continue
			}
			fn(item)
		}
		return true
	}
	return processBOAItems
}

// SelectAlibabaCategory processes the Alibaba service to associated Kubecost category
func SelectAlibabaCategory(item *BoaItem) string {
	if item == nil {
		return opencost.OtherCategory
	}
	// Provider ID has prefix "i-" for node in Alibaba
	if strings.HasPrefix(tea.StringValue(item.InstanceID), boaIsNode) {
		return opencost.ComputeCategory
	}
	// Provider ID for disk start with "d-" for storage type in Alibaba
	if strings.HasPrefix(tea.StringValue(item.InstanceID), boaIsDisk) {
		return opencost.StorageCategory
	}
	// Network has the highest priority and is based on the usage type of "piece" in Alibaba
	if tea.StringValue(item.UsageUnit) == boaIsNetwork {
		return opencost.NetworkCategory
	}

	// Alibaba CUR integration report has service lower case mostly unlike AWS
	// TO-DO: Can investigate further product codes but bare minimal differentiation for start
	switch strings.ToLower(tea.StringValue(item.ProductCode)) {
	case "slb", "eip", "nis", "gtm":
		return opencost.NetworkCategory
	case "ecs", "eds", "sas":
		return opencost.ComputeCategory
	case "ack":
		return opencost.ManagementCategory
	case "ebs", "oss", "scu":
		return opencost.StorageCategory
	default:
		return opencost.OtherCategory
	}
}
