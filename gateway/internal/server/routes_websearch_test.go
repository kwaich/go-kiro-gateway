package server_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	backendpkg "github.com/chasedputnam/go-kiro-gateway/gateway/internal/backend"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/cache"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/config"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/debug"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/resolver"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/server"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/truncation"
)

type mockSearchBackend struct {
	mockStreamingClient
	results  []backendpkg.SearchResult
	err      error
	query    string
	deadline time.Time
}

func (m *mockSearchBackend) WebSearch(ctx context.Context, _, _, query string) ([]backendpkg.SearchResult, error) {
	m.query = query
	m.deadline, _ = ctx.Deadline()
	return m.results, m.err
}

func postSearch(t *testing.T, b backendpkg.Backend, key, body string) *httptest.ResponseRecorder {
	t.Helper()
	modelCache := cache.New(time.Hour)
	srv := server.New(&config.Config{ProxyAPIKey: "test-key"}, &mockAuthManager{}, modelCache,
		resolver.New(modelCache, resolver.Config{}), b, debug.NewDebugLogger("off", ""), truncation.NewState())

	req := httptest.NewRequest(http.MethodPost, "/v1/web_search", strings.NewReader(body))
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)
	return rr
}

func TestWebSearchRoute(t *testing.T) {
	ok := &mockSearchBackend{results: []backendpkg.SearchResult{{Title: "T", URL: "https://e.com", Snippet: "S"}}}

	for name, tc := range map[string]struct {
		backend backendpkg.Backend
		key     string
		body    string
		status  int
		want    string
	}{
		"results":       {ok, "test-key", `{"query":"go"}`, 200, `{"results":[{"title":"T","url":"https://e.com","snippet":"S"}]}`},
		"no key":        {ok, "", `{"query":"go"}`, 401, "Invalid API Key"},
		"bad json":      {ok, "test-key", `{`, 400, "Invalid JSON"},
		"blank query":   {ok, "test-key", `{"query":"  "}`, 400, "query"},
		"upstream 4xx":  {&mockSearchBackend{err: &backendpkg.HTTPError{StatusCode: 400, Body: "bad query"}}, "test-key", `{"query":"go"}`, 400, "bad query"},
		"retries spent": {&mockSearchBackend{err: errors.New("failed after 3 attempts")}, "test-key", `{"query":"go"}`, 502, "failed after 3 attempts"},
		"acp backend":   {&mockStreamingClient{}, "test-key", `{"query":"go"}`, 501, "not supported"},
	} {
		t.Run(name, func(t *testing.T) {
			rr := postSearch(t, tc.backend, tc.key, tc.body)
			if rr.Code != tc.status {
				t.Fatalf("status = %d, want %d: %s", rr.Code, tc.status, rr.Body)
			}
			if !strings.Contains(rr.Body.String(), tc.want) {
				t.Errorf("body = %s, want it to contain %s", rr.Body, tc.want)
			}
		})
	}
}

func TestWebSearchRoute_SetsDeadline(t *testing.T) {
	b := &mockSearchBackend{}
	postSearch(t, b, "test-key", `{"query":"go"}`)

	if left := time.Until(b.deadline); left <= 0 || left > 20*time.Second {
		t.Fatalf("deadline in %v, want within 20s", left)
	}
}

type mockMCPBackend struct {
	mockSearchBackend
	tools   []backendpkg.MCPTool
	listErr error
}

func (m *mockMCPBackend) ListMCPTools(_ context.Context, _, _ string) ([]backendpkg.MCPTool, error) {
	return m.tools, m.listErr
}

func TestMCPToolsRoute(t *testing.T) {
	b := &mockMCPBackend{
		tools: []backendpkg.MCPTool{{Name: "web_search"}},
	}
	modelCache := cache.New(time.Hour)
	srv := server.New(&config.Config{ProxyAPIKey: "test-key"}, &mockAuthManager{}, modelCache,
		resolver.New(modelCache, resolver.Config{}), b, debug.NewDebugLogger("off", ""), truncation.NewState())

	// GET /v1/mcp/tools
	req := httptest.NewRequest(http.MethodGet, "/v1/mcp/tools", nil)
	req.Header.Set("Authorization", "Bearer test-key")
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), "web_search") {
		t.Fatalf("GET /v1/mcp/tools = %d %s", rr.Code, rr.Body.String())
	}

	// ACP backend returns 501
	acpSrv := server.New(&config.Config{ProxyAPIKey: "test-key"}, &mockAuthManager{}, modelCache,
		resolver.New(modelCache, resolver.Config{}), &mockStreamingClient{}, debug.NewDebugLogger("off", ""), truncation.NewState())
	req = httptest.NewRequest(http.MethodGet, "/v1/mcp/tools", nil)
	req.Header.Set("Authorization", "Bearer test-key")
	rr = httptest.NewRecorder()
	acpSrv.Router().ServeHTTP(rr, req)
	if rr.Code != http.StatusNotImplemented {
		t.Errorf("GET /v1/mcp/tools on ACP = %d, want 501", rr.Code)
	}
}
