package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	backendpkg "github.com/chasedputnam/go-kiro-gateway/gateway/internal/backend"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/cache"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/config"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/debug"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/models"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/resolver"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/server"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/streaming"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/truncation"
)

// ---------------------------------------------------------------------------
// Mock HTTP client that returns a canned response
// ---------------------------------------------------------------------------

// mockStreamingClient is a mock backend for testing route handlers.
// statusCode != 200 or err != nil causes Complete() to return an error.
// statusCode == 200 returns an empty (closed) event channel.
// This type is defined here and shared with routes_anthropic_test.go
// (both files are in the same server_test package).
type mockStreamingClient struct {
	statusCode int
	body       string
	err        error
	lastReq    *backendpkg.Request
}

func (m *mockStreamingClient) Complete(_ context.Context, req *backendpkg.Request) (<-chan streaming.KiroEvent, error) {
	m.lastReq = req
	if m.err != nil {
		return nil, m.err
	}
	if m.statusCode != 0 && m.statusCode != http.StatusOK {
		return nil, &backendpkg.HTTPError{StatusCode: m.statusCode, Body: m.body}
	}
	ch := make(chan streaming.KiroEvent)
	close(ch)
	return ch, nil
}
func (m *mockStreamingClient) Close() error { return nil }

// ---------------------------------------------------------------------------
// Test helper — creates a server with configurable mock client
// ---------------------------------------------------------------------------

func newTestServerWithClient(t *testing.T, client *mockStreamingClient) *server.Server {
	t.Helper()

	cfg := &config.Config{
		Host:                     "127.0.0.1",
		Port:                     0,
		ProxyAPIKey:              "test-key",
		Version:                  "2.3",
		Title:                    "Kiro Gateway",
		Description:              "Test gateway description",
		DebugMode:                "off",
		TruncationRecovery:       true,
		FakeReasoningEnabled:     false,
		FakeReasoningMaxTokens:   8000,
		FakeReasoningHandling:    "as_reasoning_content",
		ToolDescriptionMaxLength: 10000,
	}

	modelCache := cache.New(time.Hour)
	modelCache.Update([]models.ModelInfo{
		{ModelID: "claude-sonnet-4", MaxInputTokens: 200000, DisplayName: "Claude Sonnet 4"},
		{ModelID: "claude-haiku-4.5", MaxInputTokens: 200000, DisplayName: "Claude Haiku 4.5"},
	})

	modelResolver := resolver.New(modelCache, resolver.Config{})
	debugLogger := debug.NewDebugLogger("off", "")
	truncState := truncation.NewState()

	return server.New(
		cfg,
		&mockAuthManager{},
		modelCache,
		modelResolver,
		client,
		debugLogger,
		truncState,
	)
}

// ---------------------------------------------------------------------------
// GET /v1/models tests
// ---------------------------------------------------------------------------

func TestListModels_ReturnsOpenAIFormat(t *testing.T) {
	srv := newTestServerWithClient(t, &mockStreamingClient{})

	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	req.Header.Set("Authorization", "Bearer test-key")
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rr.Code, rr.Body.String())
	}

	var body map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
		t.Fatalf("failed to parse response: %v", err)
	}

	if body["object"] != "list" {
		t.Errorf("expected object=list, got %v", body["object"])
	}

	data, ok := body["data"].([]any)
	if !ok {
		t.Fatalf("expected data to be an array, got %T", body["data"])
	}

	if len(data) < 2 {
		t.Errorf("expected at least 2 models, got %d", len(data))
	}

	// Verify each model has the expected fields.
	for _, item := range data {
		model, ok := item.(map[string]any)
		if !ok {
			t.Fatalf("expected model to be a map, got %T", item)
		}
		if _, ok := model["id"].(string); !ok {
			t.Error("model missing 'id' field")
		}
		if model["object"] != "model" {
			t.Errorf("expected object=model, got %v", model["object"])
		}
		if _, ok := model["owned_by"].(string); !ok {
			t.Error("model missing 'owned_by' field")
		}
	}
}

func TestListModels_RequiresAuth(t *testing.T) {
	srv := newTestServerWithClient(t, &mockStreamingClient{})

	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	// No Authorization header.
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)

	if rr.Code != http.StatusUnauthorized {
		t.Errorf("expected 401, got %d", rr.Code)
	}
}

func TestListModels_IncludesTokenLimitsAndCapabilities(t *testing.T) {
	cfg := &config.Config{
		Host:        "127.0.0.1",
		ProxyAPIKey: "test-key",
		DebugMode:   "off",
	}
	modelCache := cache.New(time.Hour)
	modelCache.Update([]models.ModelInfo{
		{
			ModelID:             "claude-sonnet-5.5",
			MaxInputTokens:      1000000,
			MaxOutputTokens:     64000,
			SupportedInputTypes: []string{"TEXT", "IMAGE"},
			DisplayName:         "claude-sonnet-5.5",
		},
	})
	modelResolver := resolver.New(modelCache, resolver.Config{})
	srv := server.New(cfg, &mockAuthManager{}, modelCache, modelResolver, &mockStreamingClient{}, debug.NewDebugLogger("off", ""), truncation.NewState())

	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	req.Header.Set("Authorization", "Bearer test-key")
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rr.Code, rr.Body.String())
	}

	var body struct {
		Data []map[string]any `json:"data"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(body.Data) != 1 {
		t.Fatalf("expected 1 model, got %d", len(body.Data))
	}
	m := body.Data[0]
	if got := m["context_window"]; got != float64(1000000) {
		t.Errorf("context_window = %v, want 1000000", got)
	}
	if got := m["max_output_tokens"]; got != float64(64000) {
		t.Errorf("max_output_tokens = %v, want 64000", got)
	}
	caps, ok := m["capabilities"].(map[string]any)
	if !ok {
		t.Fatalf("expected capabilities map, got %T", m["capabilities"])
	}
	inputs, ok := caps["input"].([]any)
	if !ok || len(inputs) != 2 || inputs[0] != "text" || inputs[1] != "image" {
		t.Errorf("capabilities.input = %v, want [text image]", caps["input"])
	}
}

func TestListModels_ExtendedMetadataAndStaleRefresh(t *testing.T) {
	cfg := &config.Config{
		Host:        "127.0.0.1",
		ProxyAPIKey: "test-key",
		DebugMode:   "off",
	}
	rate := 1.3
	modelCache := cache.New(10 * time.Millisecond)
	modelCache.Update([]models.ModelInfo{
		{
			ModelID:        "claude-sonnet-5.5",
			ModelName:      "Claude Sonnet 5.5",
			Description:    "Balanced reasoning model",
			RateMultiplier: &rate,
			RateUnit:       "Credit",
			PromptCaching: &models.PromptCachingInfo{
				SupportsPromptCaching:             true,
				MinimumTokensPerCacheCheckpoint:   4096,
				MaximumCacheCheckpointsPerRequest: 4,
			},
			MaxInputTokens:  1000000,
			MaxOutputTokens: 64000,
			DisplayName:     "Claude Sonnet 5.5",
		},
	})
	modelResolver := resolver.New(modelCache, resolver.Config{})
	srv := server.New(cfg, &mockAuthManager{}, modelCache, modelResolver, &mockStreamingClient{}, debug.NewDebugLogger("off", ""), truncation.NewState())

	// Make the cache stale and ensure concurrent requests trigger only one refresh.
	time.Sleep(20 * time.Millisecond)
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	done := make(chan struct{})
	srv.SetModelRefresher(func(_ context.Context) ([]models.ModelInfo, error) {
		started <- struct{}{}
		<-release
		defer close(done)
		return []models.ModelInfo{
			{ModelID: "refreshed-model", ModelName: "Refreshed", MaxInputTokens: 200000, DisplayName: "Refreshed"},
		}, nil
	})

	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	req.Header.Set("Authorization", "Bearer test-key")
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rr.Code, rr.Body.String())
	}

	var body struct {
		Data []map[string]any `json:"data"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	m := body.Data[0]
	if m["display_name"] != "Claude Sonnet 5.5" {
		t.Errorf("display_name = %v, want Claude Sonnet 5.5", m["display_name"])
	}
	if m["description"] != "Balanced reasoning model" {
		t.Errorf("description = %v", m["description"])
	}
	if m["rate_multiplier"] != 1.3 {
		t.Errorf("rate_multiplier = %v, want 1.3", m["rate_multiplier"])
	}
	if m["rate_unit"] != "Credit" {
		t.Errorf("rate_unit = %v, want Credit", m["rate_unit"])
	}
	pc, ok := m["prompt_caching"].(map[string]any)
	if !ok || pc["supportsPromptCaching"] != true {
		t.Errorf("prompt_caching = %v", m["prompt_caching"])
	}

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("expected background model refresh to start")
	}

	// Second request while first refresh is in flight must not start a duplicate refresh.
	req2 := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	req2.Header.Set("Authorization", "Bearer test-key")
	rr2 := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr2, req2)
	select {
	case <-started:
		t.Fatal("duplicate background refresh started concurrently")
	case <-time.After(30 * time.Millisecond):
	}

	close(release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("background model refresh did not finish")
	}
	// Give the goroutine a brief moment to run Update after closing done.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if modelCache.IsValidModel("refreshed-model") {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("expected refreshed-model in cache after background refresh")
}

func TestListModels_InvalidAuth(t *testing.T) {
	srv := newTestServerWithClient(t, &mockStreamingClient{})

	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	req.Header.Set("Authorization", "Bearer wrong-key")
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)

	if rr.Code != http.StatusUnauthorized {
		t.Errorf("expected 401, got %d", rr.Code)
	}
}

// ---------------------------------------------------------------------------
// POST /v1/chat/completions — validation tests
// ---------------------------------------------------------------------------

func TestChatCompletions_MissingModel(t *testing.T) {
	srv := newTestServerWithClient(t, &mockStreamingClient{})

	body := `{"messages": [{"role": "user", "content": "hello"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer test-key")
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)

	if rr.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422, got %d: %s", rr.Code, rr.Body.String())
	}

	var errResp map[string]any
	json.Unmarshal(rr.Body.Bytes(), &errResp)
	errObj, _ := errResp["error"].(map[string]any)
	if errObj == nil {
		t.Fatal("expected error object in response")
	}
	msg, _ := errObj["message"].(string)
	if !strings.Contains(msg, "model") {
		t.Errorf("expected error about model, got %q", msg)
	}
}

func TestChatCompletions_EmptyMessages(t *testing.T) {
	srv := newTestServerWithClient(t, &mockStreamingClient{})

	body := `{"model": "claude-sonnet-4", "messages": []}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer test-key")
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)

	if rr.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestChatCompletions_InvalidJSON(t *testing.T) {
	srv := newTestServerWithClient(t, &mockStreamingClient{})

	body := `{invalid json}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer test-key")
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)

	if rr.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestChatCompletions_RequiresAuth(t *testing.T) {
	srv := newTestServerWithClient(t, &mockStreamingClient{})

	body := `{"model": "claude-sonnet-4", "messages": [{"role": "user", "content": "hello"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)

	if rr.Code != http.StatusUnauthorized {
		t.Errorf("expected 401, got %d", rr.Code)
	}
}

// ---------------------------------------------------------------------------
// POST /v1/chat/completions — non-streaming tests
// ---------------------------------------------------------------------------

func TestChatCompletions_NonStreaming_Success(t *testing.T) {
	// The mock client returns an empty body (simulating an empty Kiro stream).
	// The handler will parse it and build a response.
	client := &mockStreamingClient{
		statusCode: http.StatusOK,
		body:       "", // Empty stream — will produce empty content.
	}
	srv := newTestServerWithClient(t, client)

	body := `{"model": "claude-sonnet-4", "messages": [{"role": "user", "content": "hello"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer test-key")
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rr.Code, rr.Body.String())
	}

	var resp map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to parse response: %v", err)
	}

	// Verify response structure.
	if resp["object"] != "chat.completion" {
		t.Errorf("expected object=chat.completion, got %v", resp["object"])
	}

	id, _ := resp["id"].(string)
	if !strings.HasPrefix(id, "chatcmpl-") {
		t.Errorf("expected id to start with chatcmpl-, got %q", id)
	}

	if resp["model"] != "claude-sonnet-4" {
		t.Errorf("expected model=claude-sonnet-4, got %v", resp["model"])
	}

	choices, ok := resp["choices"].([]any)
	if !ok || len(choices) == 0 {
		t.Fatal("expected non-empty choices array")
	}

	choice, _ := choices[0].(map[string]any)
	if choice == nil {
		t.Fatal("expected choice to be a map")
	}

	msg, _ := choice["message"].(map[string]any)
	if msg == nil {
		t.Fatal("expected message in choice")
	}
	if msg["role"] != "assistant" {
		t.Errorf("expected role=assistant, got %v", msg["role"])
	}

	// Verify usage is present.
	usage, _ := resp["usage"].(map[string]any)
	if usage == nil {
		t.Fatal("expected usage in response")
	}
}

func TestChatCompletions_NonStreaming_KiroError(t *testing.T) {
	client := &mockStreamingClient{
		statusCode: http.StatusBadRequest,
		body:       `{"message": "Improperly formed request"}`,
	}
	srv := newTestServerWithClient(t, client)

	body := `{"model": "claude-sonnet-4", "messages": [{"role": "user", "content": "hello"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer test-key")
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d: %s", rr.Code, rr.Body.String())
	}

	var errResp map[string]any
	json.Unmarshal(rr.Body.Bytes(), &errResp)
	errObj, _ := errResp["error"].(map[string]any)
	if errObj == nil {
		t.Fatal("expected error object in response")
	}
}

// ---------------------------------------------------------------------------
// POST /v1/chat/completions — streaming tests
// ---------------------------------------------------------------------------

func TestChatCompletions_Streaming_Success(t *testing.T) {
	client := &mockStreamingClient{
		statusCode: http.StatusOK,
		body:       "", // Empty stream.
	}
	srv := newTestServerWithClient(t, client)

	body := `{"model": "claude-sonnet-4", "messages": [{"role": "user", "content": "hello"}], "stream": true}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer test-key")
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rr.Code, rr.Body.String())
	}

	// Verify Content-Type is text/event-stream.
	ct := rr.Header().Get("Content-Type")
	if ct != "text/event-stream" {
		t.Errorf("expected Content-Type=text/event-stream, got %q", ct)
	}

	// Verify the response ends with [DONE].
	responseBody := rr.Body.String()
	if !strings.Contains(responseBody, "data: [DONE]") {
		t.Error("expected response to contain 'data: [DONE]'")
	}
}

func TestChatCompletions_Streaming_KiroError(t *testing.T) {
	client := &mockStreamingClient{
		statusCode: http.StatusInternalServerError,
		body:       `{"message": "Internal error"}`,
	}
	srv := newTestServerWithClient(t, client)

	body := `{"model": "claude-sonnet-4", "messages": [{"role": "user", "content": "hello"}], "stream": true}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer test-key")
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)

	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d: %s", rr.Code, rr.Body.String())
	}
}

// ---------------------------------------------------------------------------
// POST /v1/chat/completions — model resolution

func TestChatCompletions_ModelResolution(t *testing.T) {
	// Use a model name that needs normalization.
	client := &mockStreamingClient{
		statusCode: http.StatusOK,
		body:       "",
	}
	srv := newTestServerWithClient(t, client)

	// "claude-sonnet-4" is in the cache, should resolve.
	body := `{"model": "claude-sonnet-4", "messages": [{"role": "user", "content": "hello"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer test-key")
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rr.Code, rr.Body.String())
	}
}

// ---------------------------------------------------------------------------
// POST /v1/chat/completions — truncation recovery tests
// ---------------------------------------------------------------------------

func TestChatCompletions_TruncationRecovery_ToolResult(t *testing.T) {
	client := &mockStreamingClient{
		statusCode: http.StatusOK,
		body:       "",
	}

	cfg := &config.Config{
		Host:                     "127.0.0.1",
		Port:                     0,
		ProxyAPIKey:              "test-key",
		Version:                  "2.3",
		Title:                    "Kiro Gateway",
		Description:              "Test gateway description",
		DebugMode:                "off",
		TruncationRecovery:       true,
		FakeReasoningEnabled:     false,
		FakeReasoningMaxTokens:   8000,
		FakeReasoningHandling:    "as_reasoning_content",
		ToolDescriptionMaxLength: 10000,
	}

	modelCache := cache.New(time.Hour)
	modelCache.Update([]models.ModelInfo{
		{ModelID: "claude-sonnet-4", MaxInputTokens: 200000},
	})
	modelResolver := resolver.New(modelCache, resolver.Config{})
	debugLogger := debug.NewDebugLogger("off", "")
	truncState := truncation.NewState()

	// Save a tool truncation entry.
	truncState.SaveToolTruncation("call_123", "read_file", map[string]any{
		"reason": "truncated",
	})

	srv := server.New(cfg, &mockAuthManager{}, modelCache, modelResolver, client, debugLogger, truncState)

	// Send a request with a tool result referencing the truncated call.
	reqBody := map[string]any{
		"model": "claude-sonnet-4",
		"messages": []map[string]any{
			{"role": "user", "content": "hello"},
			{"role": "assistant", "content": "Let me read that file.", "tool_calls": []map[string]any{
				{"id": "call_123", "type": "function", "function": map[string]any{"name": "read_file", "arguments": "{}"}},
			}},
			{"role": "tool", "tool_call_id": "call_123", "content": "file contents here"},
		},
	}
	bodyBytes, _ := json.Marshal(reqBody)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(bodyBytes))
	req.Header.Set("Authorization", "Bearer test-key")
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)

	// Should succeed (the truncation recovery modifies the message internally).
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rr.Code, rr.Body.String())
	}
}

// ---------------------------------------------------------------------------
// POST /v1/chat/completions — client error tests
// ---------------------------------------------------------------------------

func TestChatCompletions_ClientError(t *testing.T) {
	client := &mockStreamingClient{
		err: fmt.Errorf("unexpected EOF"),
	}
	srv := newTestServerWithClient(t, client)

	body := `{"model": "claude-sonnet-4", "messages": [{"role": "user", "content": "hello"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer test-key")
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)

	if rr.Code != http.StatusBadGateway {
		t.Fatalf("expected 502, got %d: %s", rr.Code, rr.Body.String())
	}
}

// ---------------------------------------------------------------------------
// GET /v1/models — mode-invariant test (Requirement 3.3)
// ---------------------------------------------------------------------------

func TestListModels_SameResultRegardlessOfOpenAIAPIMode(t *testing.T) {
	// Both "responses" and "chat" modes should return the same model list.
	modes := []string{"responses", "chat"}
	var modelLists [][]string

	for _, mode := range modes {
		srv := newTestServerWithClientAndCfg(t, &mockStreamingClient{}, &config.Config{
			Host:                     "127.0.0.1",
			Port:                     0,
			ProxyAPIKey:              "test-key",
			Version:                  "test",
			DebugMode:                "off",
			FakeReasoningHandling:    "as_reasoning_content",
			ToolDescriptionMaxLength: 10000,
			OpenAIAPIMode:            mode,
		})

		req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		req.Header.Set("Authorization", "Bearer test-key")
		rr := httptest.NewRecorder()
		srv.Router().ServeHTTP(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("mode=%s: expected 200, got %d", mode, rr.Code)
		}

		var body map[string]any
		json.Unmarshal(rr.Body.Bytes(), &body)
		data, _ := body["data"].([]any)
		ids := make([]string, 0, len(data))
		for _, item := range data {
			m, _ := item.(map[string]any)
			id, _ := m["id"].(string)
			ids = append(ids, id)
		}
		modelLists = append(modelLists, ids)
	}

	if len(modelLists) == 2 {
		a, b := modelLists[0], modelLists[1]
		if len(a) != len(b) {
			t.Errorf("model count differs by mode: responses=%d chat=%d", len(a), len(b))
		}
	}
}
