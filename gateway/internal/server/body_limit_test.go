package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	backendpkg "github.com/chasedputnam/go-kiro-gateway/gateway/internal/backend"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/config"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/debug"
)

type webSearchStubBackend struct {
	fakeBackend
}

func (w *webSearchStubBackend) WebSearch(_ context.Context, _, _, _ string) ([]backendpkg.SearchResult, error) {
	return []backendpkg.SearchResult{}, nil
}

func TestRequestBodyLimit_Returns413(t *testing.T) {
	const limit = 64

	modes := []string{"off", "errors"}
	endpoints := []struct {
		name string
		path string
	}{
		{"chat completions", "/v1/chat/completions"},
		{"messages", "/v1/messages"},
		{"responses", "/v1/responses"},
		{"web search", "/v1/web_search"},
	}

	payloads := []struct {
		name     string
		body     string
		want413  bool
		contains string
	}{
		{
			name:     "oversized valid-prefix JSON",
			body:     `{"data":"` + strings.Repeat("a", limit*2) + `"}`,
			want413:  true,
			contains: "Request body too large",
		},
		{
			name:     "oversized invalid JSON",
			body:     `not-json` + strings.Repeat("x", limit*2),
			want413:  true,
			contains: "Request body too large",
		},
		{
			name:     "valid JSON with oversized trailing padding",
			body:     `{"query":"go"}` + strings.Repeat(" ", limit*2),
			want413:  true,
			contains: "Request body too large",
		},
		{
			name:    "exact limit boundary",
			body:    `{}` + strings.Repeat(" ", limit-2),
			want413: false,
		},
		{
			name:     "limit plus one boundary",
			body:     `{}` + strings.Repeat(" ", limit-1),
			want413:  true,
			contains: "Request body too large",
		},
	}

	for _, mode := range modes {
		t.Run("debug_"+mode, func(t *testing.T) {
			cfg := &config.Config{
				OpenAIAPIMode: "responses",
				ProxyAPIKey:   "test-key",
				DebugMode:     mode,
				DebugDir:      t.TempDir(),
			}
			dl := debug.NewDebugLogger(mode, cfg.DebugDir)
			srv := New(cfg, nil, nil, nil, &webSearchStubBackend{}, dl, nil)
			srv.maxRequestBodyBytes = limit

			for _, ep := range endpoints {
				for _, p := range payloads {
					t.Run(ep.name+"/"+p.name, func(t *testing.T) {
						req := httptest.NewRequest(http.MethodPost, ep.path, strings.NewReader(p.body))
						req.Header.Set("Content-Type", "application/json")
						if ep.path == "/v1/messages" {
							req.Header.Set("x-api-key", "test-key")
						} else {
							req.Header.Set("Authorization", "Bearer test-key")
						}
						rr := httptest.NewRecorder()

						srv.Router().ServeHTTP(rr, req)

						if p.want413 {
							if rr.Code != http.StatusRequestEntityTooLarge {
								t.Errorf("%s status = %d, want 413 (body: %s)", ep.path, rr.Code, rr.Body.String())
							}
							if !strings.Contains(rr.Body.String(), p.contains) {
								t.Errorf("%s body = %q, expected %q", ep.path, rr.Body.String(), p.contains)
							}
						} else if rr.Code == http.StatusRequestEntityTooLarge {
							t.Errorf("%s status = 413 for exact-limit body (len=%d)", ep.path, len(p.body))
						}
					})
				}
			}
		})
	}
}
