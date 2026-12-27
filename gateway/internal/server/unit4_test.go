package server_test

import (
	"context"
	"encoding/json"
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

type capturePayloadBackend struct {
	payloads []map[string]any
	calls    int
	fail400  bool
}

func (b *capturePayloadBackend) Complete(_ context.Context, req *backendpkg.Request) (<-chan streaming.KiroEvent, error) {
	b.calls++
	b.payloads = append(b.payloads, req.Payload)
	if b.fail400 && b.calls == 1 {
		return nil, &backendpkg.HTTPError{
			StatusCode: http.StatusBadRequest,
			Body:       `{"message":"additionalModelRequestFields is not supported for this model"}`,
		}
	}
	ch := make(chan streaming.KiroEvent, 2)
	ch <- streaming.KiroEvent{Type: streaming.EventTypeContent, Content: "ok"}
	ch <- streaming.KiroEvent{Type: streaming.EventTypeDone}
	close(ch)
	return ch, nil
}

func (b *capturePayloadBackend) Close() error { return nil }

func TestAdditionalModelRequestFieldsFallbackAndCache(t *testing.T) {
	b := &capturePayloadBackend{fail400: true}
	modelCache := cache.New(time.Hour)
	srv := server.New(&config.Config{
		ProxyAPIKey:           "test-key",
		DefaultEffort:         "medium",
		DefaultMaxInputTokens: 200000,
		InputTokenBudgetRatio: 0.85,
	}, &mockAuthManager{}, modelCache, resolver.New(modelCache, resolver.Config{}), b, debug.NewDebugLogger("off", ""), truncation.NewState())

	body := `{"model":"claude-sonnet-4.5","messages":[{"role":"user","content":"hi"}],"stream":false}`

	// First request sends additionalModelRequestFields, gets 400, retries without it.
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer test-key")
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("first request status = %d: %s", rr.Code, rr.Body.String())
	}
	if b.calls != 2 {
		t.Fatalf("expected 2 backend calls on first request, got %d", b.calls)
	}
	if _, has := b.payloads[0]["additionalModelRequestFields"]; !has {
		t.Error("expected first attempt to include additionalModelRequestFields")
	}
	if _, has := b.payloads[1]["additionalModelRequestFields"]; has {
		t.Error("expected retry attempt to omit additionalModelRequestFields")
	}

	// Second request omits additionalModelRequestFields immediately from cache.
	req2 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req2.Header.Set("Authorization", "Bearer test-key")
	rr2 := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr2, req2)
	if rr2.Code != http.StatusOK {
		t.Fatalf("second request status = %d: %s", rr2.Code, rr2.Body.String())
	}
	if b.calls != 3 {
		t.Fatalf("expected 1 additional backend call on second request, got total %d", b.calls)
	}
	if _, has := b.payloads[2]["additionalModelRequestFields"]; has {
		t.Error("expected cached model to omit additionalModelRequestFields without retry")
	}
}

func TestDeterministicConversationID(t *testing.T) {
	b := &capturePayloadBackend{}
	modelCache := cache.New(time.Hour)
	srv := server.New(&config.Config{
		ProxyAPIKey:           "test-key",
		DefaultMaxInputTokens: 200000,
		InputTokenBudgetRatio: 0.85,
	}, &mockAuthManager{}, modelCache, resolver.New(modelCache, resolver.Config{}), b, debug.NewDebugLogger("off", ""), truncation.NewState())

	send := func(body, header string) string {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer test-key")
		if header != "" {
			req.Header.Set("X-Kiro-Conversation-Id", header)
		}
		rr := httptest.NewRecorder()
		srv.Router().ServeHTTP(rr, req)
		if rr.Code != http.StatusOK {
			t.Fatalf("status = %d: %s", rr.Code, rr.Body.String())
		}
		last := b.payloads[len(b.payloads)-1]
		return last["conversationState"].(map[string]any)["conversationId"].(string)
	}

	id1 := send(`{"model":"claude-sonnet-5.5","messages":[{"role":"system","content":"sys"},{"role":"user","content":"hello"}]}`, "")
	id2 := send(`{"model":"claude-sonnet-5.5","messages":[{"role":"system","content":"sys"},{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":"next"}]}`, "")
	id3 := send(`{"model":"claude-sonnet-5.5","messages":[{"role":"system","content":"sys"},{"role":"user","content":"different"}]}`, "")
	id4 := send(`{"model":"claude-sonnet-5.5","messages":[{"role":"user","content":"different"}]}`, "session-xyz")

	if id1 != id2 {
		t.Errorf("expected same conversationId across multi-turn prefix: %s vs %s", id1, id2)
	}
	if id1 == id3 {
		t.Errorf("expected different conversationId for different conversations: %s", id1)
	}
	if id4 == id3 {
		t.Errorf("expected explicit header to override derived conversationId")
	}
}

func TestCountTokensEndpoint(t *testing.T) {
	modelCache := cache.New(time.Hour)
	srv := server.New(&config.Config{
		ProxyAPIKey: "test-key",
	}, &mockAuthManager{}, modelCache, resolver.New(modelCache, resolver.Config{}), &mockStreamingClient{}, debug.NewDebugLogger("off", ""), truncation.NewState())

	body := `{"model":"claude-sonnet-5.5","system":"Be brief.","messages":[{"role":"user","content":"Hello world, how are you today?"}]}`

	// Both x-api-key and Bearer auth succeed without max_tokens.
	for _, hdr := range []struct{ k, v string }{
		{"x-api-key", "test-key"},
		{"Authorization", "Bearer test-key"},
	} {
		req := httptest.NewRequest(http.MethodPost, "/v1/messages/count_tokens", strings.NewReader(body))
		req.Header.Set(hdr.k, hdr.v)
		rr := httptest.NewRecorder()
		srv.Router().ServeHTTP(rr, req)
		if rr.Code != http.StatusOK {
			t.Fatalf("%s: status = %d, body = %s", hdr.k, rr.Code, rr.Body.String())
		}
		var resp struct {
			InputTokens int `json:"input_tokens"`
		}
		if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if resp.InputTokens <= 0 {
			t.Errorf("%s: expected positive input_tokens, got %d", hdr.k, resp.InputTokens)
		}
	}

	// Missing auth returns 401 in Anthropic format.
	req := httptest.NewRequest(http.MethodPost, "/v1/messages/count_tokens", strings.NewReader(body))
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized || !strings.Contains(rr.Body.String(), "authentication_error") {
		t.Errorf("expected 401 authentication_error, got %d: %s", rr.Code, rr.Body.String())
	}
}
