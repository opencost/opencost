package costmodel

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mcp_sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/opencost/opencost/core/pkg/autocomplete"
	"github.com/opencost/opencost/core/pkg/filter/ast"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/pkg/cloudcost"
	"github.com/opencost/opencost/pkg/costmodel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	mcpTestProtocolVersion = "2025-06-18"
	mcpTestSessionHeader   = "Mcp-Session-Id"
	mcpTestBodyLimit       = 64 << 10

	mcpTestToolsList   = `{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`
	mcpTestInitialized = `{"jsonrpc":"2.0","method":"notifications/initialized","params":{}}`
)

// emptyCloudCostQuerier answers every query with no data and records whether
// the request carried a parsed filter.
type emptyCloudCostQuerier struct {
	filtered atomic.Bool
}

func (q *emptyCloudCostQuerier) Query(_ context.Context, req cloudcost.QueryRequest) (*opencost.CloudCostSetRange, error) {
	q.filtered.Store(req.Filter != nil)
	return &opencost.CloudCostSetRange{}, nil
}

func (q *emptyCloudCostQuerier) QueryCloudCostAutocomplete(context.Context, autocomplete.Request) (*autocomplete.Response, error) {
	return nil, nil
}

func startTestMCPServer(t *testing.T, querier cloudcost.Querier) string {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	done := startMCPServer(ctx, &costmodel.Accesses{}, querier, listener)
	t.Cleanup(func() {
		cancel()
		<-done
	})

	return "http://" + listener.Addr().String()
}

// newMCPRequest builds a raw HTTP request the way a streamable HTTP client would.
func newMCPRequest(t *testing.T, method, url, sessionID, body string) *http.Request {
	t.Helper()

	req, err := http.NewRequest(method, url, strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Mcp-Protocol-Version", mcpTestProtocolVersion)
	if sessionID != "" {
		req.Header.Set(mcpTestSessionHeader, sessionID)
	}

	return req
}

// mcpRequest sends one raw HTTP request and reads the reply.
func mcpRequest(t *testing.T, method, url, sessionID, body string) (*http.Response, string) {
	t.Helper()

	req := newMCPRequest(t, method, url, sessionID, body)
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	require.NoError(t, err)
	defer func() { assert.NoError(t, resp.Body.Close()) }()

	// An accepted event stream never ends, so only read the other responses.
	if strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		return resp, ""
	}
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return resp, string(data)
}

func mcpInitializeBody(clientName string) string {
	return fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":%q,"capabilities":{},"clientInfo":{"name":%q,"version":"1"}}}`,
		mcpTestProtocolVersion, clientName)
}

func mcpToolNames(t *testing.T, body string) []string {
	t.Helper()

	var reply struct {
		Result struct {
			Tools []struct {
				Name string `json:"name"`
			} `json:"tools"`
		} `json:"result"`
	}
	require.NoError(t, json.Unmarshal([]byte(body), &reply), body)

	var names []string
	for _, tool := range reply.Result.Tools {
		names = append(names, tool.Name)
	}

	return names
}

var mcpTestToolNames = []string{"get_allocation_costs", "get_asset_costs", "get_cloud_costs", "get_efficiency"}

func TestMCPServerKeepsNoSessions(t *testing.T) {
	url := startTestMCPServer(t, nil)

	resp, body := mcpRequest(t, http.MethodPost, url, "", mcpInitializeBody("client"))
	require.Equal(t, http.StatusOK, resp.StatusCode, body)
	issued := resp.Header.Get(mcpTestSessionHeader)

	t.Run("a session ID the server never issued is not looked up", func(t *testing.T) {
		resp, body := mcpRequest(t, http.MethodPost, url, "never-issued", mcpTestToolsList)
		require.Equal(t, http.StatusOK, resp.StatusCode, body)
		assert.Subset(t, mcpToolNames(t, body), mcpTestToolNames)
	})

	t.Run("no stream can be opened against an earlier initialize", func(t *testing.T) {
		resp, _ := mcpRequest(t, http.MethodGet, url, issued, "")
		assert.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)
		assert.Equal(t, "POST", resp.Header.Get("Allow"))
	})
}

func TestMCPServerReleasesInitializeParams(t *testing.T) {
	const (
		requests  = 200
		nameBytes = 60 << 10 // about 12 MiB in total if every request is kept
		maxGrowth = 4 << 20
	)

	url := startTestMCPServer(t, nil)
	body := mcpInitializeBody(strings.Repeat("a", nameBytes))

	liveHeap := func() int64 {
		http.DefaultClient.CloseIdleConnections()
		runtime.GC()
		runtime.GC()
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		return int64(stats.HeapAlloc)
	}
	initialize := func() {
		resp, reply := mcpRequest(t, http.MethodPost, url, "", body)
		require.Equal(t, http.StatusOK, resp.StatusCode, reply)
	}

	// The first request fills one-time caches, which are not per-request growth.
	initialize()
	before := liveHeap()
	for range requests {
		initialize()
	}

	growth := liveHeap() - before
	t.Logf("live heap grew by %d bytes over %d requests", growth, requests)
	assert.Less(t, growth, int64(maxGrowth), "live heap grew with the number of initialize requests")
}

func TestMCPServerStreamableClient(t *testing.T) {
	url := startTestMCPServer(t, &emptyCloudCostQuerier{})

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	client := mcp_sdk.NewClient(&mcp_sdk.Implementation{Name: "test-client", Version: "1"}, nil)
	session, err := client.Connect(ctx, &mcp_sdk.StreamableClientTransport{Endpoint: url}, nil)
	require.NoError(t, err)

	tools, err := session.ListTools(ctx, nil)
	require.NoError(t, err)
	var names []string
	for _, tool := range tools.Tools {
		names = append(names, tool.Name)
	}
	assert.Subset(t, names, mcpTestToolNames)

	result, err := session.CallTool(ctx, &mcp_sdk.CallToolParams{
		Name:      "get_cloud_costs",
		Arguments: map[string]any{"window": "1d", "aggregate": "service"},
	})
	require.NoError(t, err)
	assert.False(t, result.IsError, "unexpected tool error: %v", result.Content)
	assert.Contains(t, fmt.Sprint(result.StructuredContent), "cloudCosts")

	result, err = session.CallTool(ctx, &mcp_sdk.CallToolParams{
		Name:      "get_allocation_costs",
		Arguments: map[string]any{"window": "1d", "aggregate": "namespace", "step": "-1h"},
	})
	require.NoError(t, err)
	require.True(t, result.IsError)
	require.NotEmpty(t, result.Content)
	text, ok := result.Content[0].(*mcp_sdk.TextContent)
	require.True(t, ok)
	assert.Contains(t, text.Text, "invalid step duration")

	assert.NoError(t, session.Close())
}

func TestMCPServerRawClient(t *testing.T) {
	url := startTestMCPServer(t, nil)

	for name, echo := range map[string]bool{
		"echoing the session header": true,
		"sending no session header":  false,
	} {
		t.Run(name, func(t *testing.T) {
			resp, body := mcpRequest(t, http.MethodPost, url, "", mcpInitializeBody("client"))
			require.Equal(t, http.StatusOK, resp.StatusCode, body)
			assert.Contains(t, body, `"opencost-mcp-server"`)

			var sessionID string
			if echo {
				sessionID = resp.Header.Get(mcpTestSessionHeader)
			}

			resp, body = mcpRequest(t, http.MethodPost, url, sessionID, mcpTestInitialized)
			require.Equal(t, http.StatusAccepted, resp.StatusCode, body)

			resp, body = mcpRequest(t, http.MethodPost, url, sessionID, mcpTestToolsList)
			require.Equal(t, http.StatusOK, resp.StatusCode, body)
			assert.Subset(t, mcpToolNames(t, body), mcpTestToolNames)
		})
	}
}

func TestMCPServerRequestBodyLimit(t *testing.T) {
	querier := &emptyCloudCostQuerier{}
	url := startTestMCPServer(t, querier)

	// Trailing white space is valid JSON, so only the length differs.
	pad := func(size int) string {
		return mcpTestToolsList + strings.Repeat(" ", size-len(mcpTestToolsList))
	}

	t.Run("a body at the limit is accepted", func(t *testing.T) {
		resp, body := mcpRequest(t, http.MethodPost, url, "", mcpInitializeBody("client"))
		require.Equal(t, http.StatusOK, resp.StatusCode, body)

		resp, body = mcpRequest(t, http.MethodPost, url, resp.Header.Get(mcpTestSessionHeader), pad(mcpTestBodyLimit))
		assert.Equal(t, http.StatusOK, resp.StatusCode, body)
	})

	t.Run("a body over the limit is refused", func(t *testing.T) {
		resp, body := mcpRequest(t, http.MethodPost, url, "", mcpInitializeBody("client"))
		require.Equal(t, http.StatusOK, resp.StatusCode, body)

		resp, body = mcpRequest(t, http.MethodPost, url, resp.Header.Get(mcpTestSessionHeader), pad(mcpTestBodyLimit+1))
		assert.Equal(t, http.StatusBadRequest, resp.StatusCode, body)
	})

	t.Run("a tool call with the longest filter is accepted", func(t *testing.T) {
		// A list of quoted values, so that JSON escaping lengthens the body.
		filter := `service:"svc"`
		for len(filter)+len(`,"svc"`) <= ast.MaxFilterLength {
			filter += `,"svc"`
		}
		args, err := json.Marshal(map[string]any{"window": "1d", "aggregate": "service", "filter": filter})
		require.NoError(t, err)
		call := fmt.Sprintf(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"get_cloud_costs","arguments":%s}}`, args)
		require.Greater(t, len(call), ast.MaxFilterLength)

		resp, body := mcpRequest(t, http.MethodPost, url, "", mcpInitializeBody("client"))
		require.Equal(t, http.StatusOK, resp.StatusCode, body)

		resp, body = mcpRequest(t, http.MethodPost, url, resp.Header.Get(mcpTestSessionHeader), call)
		require.Equal(t, http.StatusOK, resp.StatusCode, body)
		assert.Contains(t, body, `"cloudCosts"`)
		assert.NotContains(t, body, `"isError":true`)
		assert.True(t, querier.filtered.Load(), "the filter did not reach the query")
	})
}

// heldQuery is one query that blockingCloudCostQuerier is holding.
type heldQuery struct {
	aggregate string
	// ended receives the context's error if it ended the query, or nil if the
	// query was released.
	ended chan error
}

// blockingCloudCostQuerier holds every query until it is released or its context
// ends.
type blockingCloudCostQuerier struct {
	emptyCloudCostQuerier
	started chan heldQuery
	release chan struct{}
}

func newBlockingCloudCostQuerier() *blockingCloudCostQuerier {
	return &blockingCloudCostQuerier{
		started: make(chan heldQuery, 2),
		release: make(chan struct{}),
	}
}

func (q *blockingCloudCostQuerier) Query(ctx context.Context, req cloudcost.QueryRequest) (*opencost.CloudCostSetRange, error) {
	held := heldQuery{aggregate: strings.Join(req.AggregateBy, ","), ended: make(chan error, 1)}
	q.started <- held

	select {
	case <-ctx.Done():
		held.ended <- ctx.Err()
		return nil, ctx.Err()
	case <-q.release:
		held.ended <- nil
		return &opencost.CloudCostSetRange{}, nil
	}
}

// releaseOnCleanup returns a function that releases every held query. It also
// runs at cleanup, so a failed test does not leave the server waiting.
func (q *blockingCloudCostQuerier) releaseOnCleanup(t *testing.T) func() {
	t.Helper()

	release := sync.OnceFunc(func() { close(q.release) })
	t.Cleanup(release)

	return release
}

// receive fails the test, rather than hanging, if nothing arrives on ch.
func receive[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()

	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

type toolReply struct {
	result *mcp_sdk.CallToolResult
	err    error
}

func callCloudCosts(ctx context.Context, session *mcp_sdk.ClientSession, aggregate string) <-chan toolReply {
	reply := make(chan toolReply, 1)
	go func() {
		result, err := session.CallTool(ctx, &mcp_sdk.CallToolParams{
			Name:      "get_cloud_costs",
			Arguments: map[string]any{"window": "1d", "aggregate": aggregate},
		})
		reply <- toolReply{result, err}
	}()

	return reply
}

func connectMCPClient(t *testing.T, url string) *mcp_sdk.ClientSession {
	t.Helper()

	client := mcp_sdk.NewClient(&mcp_sdk.Implementation{Name: "test-client", Version: "1"}, nil)
	session, err := client.Connect(t.Context(), &mcp_sdk.StreamableClientTransport{Endpoint: url}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, session.Close()) })

	return session
}

func TestMCPServerCancellation(t *testing.T) {
	t.Run("cancelling a client call cancels its query", func(t *testing.T) {
		querier := newBlockingCloudCostQuerier()
		session := connectMCPClient(t, startTestMCPServer(t, querier))
		querier.releaseOnCleanup(t)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		reply := callCloudCosts(ctx, session, "service")
		held := receive(t, querier.started, "the query to start")

		cancel()

		assert.ErrorIs(t, receive(t, held.ended, "the query to be cancelled"), context.Canceled)
		assert.ErrorIs(t, receive(t, reply, "the client call to return").err, context.Canceled)
	})

	t.Run("dropping the connection cancels the query", func(t *testing.T) {
		querier := newBlockingCloudCostQuerier()
		url := startTestMCPServer(t, querier)
		querier.releaseOnCleanup(t)

		resp, body := mcpRequest(t, http.MethodPost, url, "", mcpInitializeBody("client"))
		require.Equal(t, http.StatusOK, resp.StatusCode, body)
		sessionID := resp.Header.Get(mcpTestSessionHeader)
		resp, body = mcpRequest(t, http.MethodPost, url, sessionID, mcpTestInitialized)
		require.Equal(t, http.StatusAccepted, resp.StatusCode, body)

		conn, err := net.Dial("tcp", strings.TrimPrefix(url, "http://"))
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()
		call := `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"get_cloud_costs","arguments":{"window":"1d","aggregate":"service"}}}`
		require.NoError(t, newMCPRequest(t, http.MethodPost, url, sessionID, call).Write(conn))
		held := receive(t, querier.started, "the query to start")

		require.NoError(t, conn.Close())

		assert.ErrorIs(t, receive(t, held.ended, "the query to be cancelled"), context.Canceled)
	})

	t.Run("cancelling one call leaves the other running", func(t *testing.T) {
		querier := newBlockingCloudCostQuerier()
		session := connectMCPClient(t, startTestMCPServer(t, querier))
		release := querier.releaseOnCleanup(t)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		cancelledReply := callCloudCosts(ctx, session, "provider")
		keptReply := callCloudCosts(t.Context(), session, "service")

		held := map[string]heldQuery{}
		for range 2 {
			q := receive(t, querier.started, "both queries to start")
			held[q.aggregate] = q
		}
		require.Contains(t, held, "provider")
		require.Contains(t, held, "service")

		cancel()
		assert.ErrorIs(t, receive(t, held["provider"].ended, "the query to be cancelled"), context.Canceled)
		assert.ErrorIs(t, receive(t, cancelledReply, "the cancelled call to return").err, context.Canceled)

		release()
		assert.NoError(t, receive(t, held["service"].ended, "the other query to end"))
		kept := receive(t, keptReply, "the other call to return")
		require.NoError(t, kept.err)
		assert.False(t, kept.result.IsError, "unexpected tool error: %v", kept.result.Content)
	})
}
