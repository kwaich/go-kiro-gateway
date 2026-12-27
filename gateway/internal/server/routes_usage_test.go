package server_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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

type mockUsageBackend struct {
	mockStreamingClient
	limits *backendpkg.UsageLimits
	err    error
}

func (m *mockUsageBackend) GetUsageLimits(_ context.Context, _, _ string) (*backendpkg.UsageLimits, error) {
	return m.limits, m.err
}

func newUsageTestServer(b backendpkg.Backend) *server.Server {
	cfg := &config.Config{
		Host:        "127.0.0.1",
		ProxyAPIKey: "test-key",
		DebugMode:   "off",
	}
	c := cache.New(time.Hour)
	r := resolver.New(c, resolver.Config{})
	return server.New(cfg, &mockAuthManager{}, c, r, b, debug.NewDebugLogger("off", ""), truncation.NewState())
}

func TestUsageEndpoint_Success(t *testing.T) {
	srv := newUsageTestServer(&mockUsageBackend{
		limits: &backendpkg.UsageLimits{
			SubscriptionTitle: "KIRO PRO",
			UsageBreakdowns: []backendpkg.UsageBreakdown{
				{ResourceType: "CREDIT", CurrentUsage: 10, UsageLimit: 500},
			},
		},
	})
	req := httptest.NewRequest(http.MethodGet, "/v1/usage", nil)
	req.Header.Set("Authorization", "Bearer test-key")
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rr.Code, rr.Body.String())
	}
	var got backendpkg.UsageLimits
	if err := json.Unmarshal(rr.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.SubscriptionTitle != "KIRO PRO" || len(got.UsageBreakdowns) != 1 {
		t.Fatalf("unexpected usage response: %+v", got)
	}
}

func TestUsageEndpoint_UnsupportedBackendAndAuth(t *testing.T) {
	srv := newUsageTestServer(&mockStreamingClient{})

	reqNoAuth := httptest.NewRequest(http.MethodGet, "/v1/usage", nil)
	rrNoAuth := httptest.NewRecorder()
	srv.Router().ServeHTTP(rrNoAuth, reqNoAuth)
	if rrNoAuth.Code != http.StatusUnauthorized {
		t.Errorf("expected 401 without auth, got %d", rrNoAuth.Code)
	}

	req := httptest.NewRequest(http.MethodGet, "/v1/usage", nil)
	req.Header.Set("Authorization", "Bearer test-key")
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)
	if rr.Code != http.StatusNotImplemented {
		t.Errorf("expected 501 for non-usage backend, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestUsageEndpoint_UpstreamHTTPError(t *testing.T) {
	srv := newUsageTestServer(&mockUsageBackend{
		err: &backendpkg.HTTPError{StatusCode: http.StatusTooManyRequests, Body: "rate limited"},
	})
	req := httptest.NewRequest(http.MethodGet, "/v1/usage", nil)
	req.Header.Set("Authorization", "Bearer test-key")
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)

	if rr.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d: %s", rr.Code, rr.Body.String())
	}
}
