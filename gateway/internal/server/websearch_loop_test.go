package server_test

import (
	"context"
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
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/streaming"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/truncation"
)

type scriptedWebSearchBackend struct {
	calls   int
	queries []string
	results []backendpkg.SearchResult
	script  func(call int, req *backendpkg.Request) []streaming.KiroEvent
}

func (s *scriptedWebSearchBackend) Complete(_ context.Context, req *backendpkg.Request) (<-chan streaming.KiroEvent, error) {
	s.calls++
	evts := s.script(s.calls, req)
	ch := make(chan streaming.KiroEvent, len(evts))
	for _, e := range evts {
		ch <- e
	}
	close(ch)
	return ch, nil
}

func (s *scriptedWebSearchBackend) Close() error { return nil }

func (s *scriptedWebSearchBackend) WebSearch(_ context.Context, _, _, query string) ([]backendpkg.SearchResult, error) {
	s.queries = append(s.queries, query)
	return s.results, nil
}

func TestServerWebSearchLoop_AnthropicAndResponses(t *testing.T) {
	for _, tc := range []struct {
		name    string
		path    string
		authHdr string
		body    string
		want    string
	}{
		{
			name:    "anthropic web_search_20250305",
			path:    "/v1/messages",
			authHdr: "x-api-key",
			body: `{
				"model": "claude-sonnet-5.5",
				"max_tokens": 1024,
				"stream": false,
				"tools": [{"type": "web_search_20250305", "name": "web_search"}],
				"messages": [{"role": "user", "content": "latest Go release"}]
			}`,
			want: "Go 1.25 is out",
		},
		{
			name:    "responses web_search_preview",
			path:    "/v1/responses",
			authHdr: "Authorization",
			body: `{
				"model": "claude-sonnet-5.5",
				"stream": false,
				"tools": [{"type": "web_search_preview"}],
				"input": "latest Go release"
			}`,
			want: "Go 1.25 is out",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &scriptedWebSearchBackend{
				results: []backendpkg.SearchResult{{Title: "Go", URL: "https://go.dev", Snippet: "Go 1.25 released"}},
				script: func(call int, _ *backendpkg.Request) []streaming.KiroEvent {
					if call == 1 {
						return []streaming.KiroEvent{
							{Type: streaming.EventTypeToolCall, ToolCall: &streaming.ToolCallInfo{
								ID:        "ws_1",
								Name:      "kiro_web_search",
								Arguments: `{"query":"latest Go release"}`,
							}},
							{Type: streaming.EventTypeDone},
						}
					}
					return []streaming.KiroEvent{
						{Type: streaming.EventTypeContent, Content: "Go 1.25 is out"},
						{Type: streaming.EventTypeDone},
					}
				},
			}
			modelCache := cache.New(time.Hour)
			srv := server.New(&config.Config{
				ProxyAPIKey:           "test-key",
				DefaultMaxInputTokens: 200000,
				InputTokenBudgetRatio: 0.85,
				OpenAIAPIMode:         "responses",
			}, &mockAuthManager{}, modelCache, resolver.New(modelCache, resolver.Config{}), b, debug.NewDebugLogger("off", ""), truncation.NewState())

			req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
			if tc.authHdr == "Authorization" {
				req.Header.Set("Authorization", "Bearer test-key")
			} else {
				req.Header.Set(tc.authHdr, "test-key")
			}
			rr := httptest.NewRecorder()
			srv.Router().ServeHTTP(rr, req)

			if rr.Code != http.StatusOK {
				t.Fatalf("status = %d, body = %s", rr.Code, rr.Body.String())
			}
			if b.calls != 2 {
				t.Errorf("backend calls = %d, want 2", b.calls)
			}
			if len(b.queries) != 1 || b.queries[0] != "latest Go release" {
				t.Errorf("queries = %v, want [latest Go release]", b.queries)
			}
			if !strings.Contains(rr.Body.String(), tc.want) {
				t.Errorf("body = %s, want %q", rr.Body.String(), tc.want)
			}
		})
	}
}

func TestServerWebSearchLoop_BoundsRounds(t *testing.T) {
	b := &scriptedWebSearchBackend{
		results: []backendpkg.SearchResult{{Title: "Loop", URL: "https://example.com", Snippet: "still searching"}},
		script: func(_ int, req *backendpkg.Request) []streaming.KiroEvent {
			return []streaming.KiroEvent{
				{Type: streaming.EventTypeToolCall, ToolCall: &streaming.ToolCallInfo{
					ID:        "ws_loop",
					Name:      "kiro_web_search",
					Arguments: `{"query":"loop"}`,
				}},
				{Type: streaming.EventTypeDone},
			}
		},
	}
	modelCache := cache.New(time.Hour)
	srv := server.New(&config.Config{
		ProxyAPIKey:           "test-key",
		DefaultMaxInputTokens: 200000,
		InputTokenBudgetRatio: 0.85,
	}, &mockAuthManager{}, modelCache, resolver.New(modelCache, resolver.Config{}), b, debug.NewDebugLogger("off", ""), truncation.NewState())

	body := `{"model":"claude-sonnet-5.5","max_tokens":1024,"tools":[{"type":"web_search_20250305","name":"web_search"}],"messages":[{"role":"user","content":"loop"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
	req.Header.Set("x-api-key", "test-key")
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rr.Code, rr.Body.String())
	}
	if b.calls != 4 {
		t.Errorf("expected max 4 attempts (3 search rounds + 1 final), got %d", b.calls)
	}
	if len(b.queries) != 3 {
		t.Errorf("expected 3 web searches, got %d", len(b.queries))
	}
}
