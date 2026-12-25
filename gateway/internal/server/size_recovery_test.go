package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	backendpkg "github.com/chasedputnam/go-kiro-gateway/gateway/internal/backend"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/cache"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/config"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/converter"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/debug"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/models"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/streaming"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/tokenizer"
)

// fakeBackend returns a content-length (or custom) error for the first failN
// calls, then a successful (closed) event channel.
type fakeBackend struct {
	calls   int
	failN   int
	errFn   func() error
	lastReq *backendpkg.Request
}

func (f *fakeBackend) Complete(_ context.Context, req *backendpkg.Request) (<-chan streaming.KiroEvent, error) {
	f.calls++
	f.lastReq = req
	if f.calls <= f.failN {
		return nil, f.errFn()
	}
	ch := make(chan streaming.KiroEvent)
	close(ch)
	return ch, nil
}
func (f *fakeBackend) Close() error { return nil }

func contentLengthErr() error {
	return &backendpkg.HTTPError{
		StatusCode: 400,
		Body:       `{"reason":"CONTENT_LENGTH_EXCEEDS_THRESHOLD","message":"Input is too long."}`,
	}
}

func newBudgetTestServer(fb backendpkg.Backend, retries int) *Server {
	return &Server{
		config: &config.Config{
			InputTokenBudgetRatio: 0.85,
			MinInputTokenBudget:   8000,
			PayloadSizeMaxRetries: retries,
			DefaultMaxInputTokens: 200000,
		},
		backend:     fb,
		debugLogger: debug.NewDebugLogger("off", ""),
	}
}

func baseParams() sizeRecoveryParams {
	return sizeRecoveryParams{
		Messages:       []converter.UnifiedMessage{{Role: "user", Content: "hello world"}},
		SystemPrompt:   "",
		ModelID:        "claude-sonnet-4",
		ConversationID: "conv-1",
		Model:          "claude-sonnet-4",
		KiroURL:        "https://example.invalid/generateAssistantResponse",
		Stream:         true,
		MaxInputTokens: 200000,
		ReserveTokens:  0,
	}
}

// ---------------------------------------------------------------------------
// computeInputBudget
// ---------------------------------------------------------------------------

func TestComputeInputBudget_RatioAndReserve(t *testing.T) {
	s := newBudgetTestServer(&fakeBackend{}, 2)
	// ratioBudget = 0.85 * 200000 = 170000; max - reserve = 196000 -> min is 170000 (no double reserve).
	if got := s.computeInputBudget(200000, 4000); got != 170000 {
		t.Errorf("computeInputBudget(200000, 4000) = %d, want 170000", got)
	}
	// ratioBudget = 170000; max - reserve = 72000 -> min is 72000.
	if got := s.computeInputBudget(200000, 128000); got != 72000 {
		t.Errorf("computeInputBudget(200000, 128000) = %d, want 72000", got)
	}
	// Negative reserve is clamped to 0.
	if got := s.computeInputBudget(200000, -50000); got != 170000 {
		t.Errorf("computeInputBudget(200000, -50000) = %d, want 170000", got)
	}
}

func TestCompleteWithSizeRecovery_CapsReserveAtMaxOutputTokens(t *testing.T) {
	fb := &fakeBackend{}
	s := newBudgetTestServer(fb, 0)
	c := cache.New(time.Hour)
	c.Update([]models.ModelInfo{{
		ModelID:         "claude-sonnet-5.5",
		MaxInputTokens:  200000,
		MaxOutputTokens: 64000,
	}})
	s.cache = c

	// With reserve capped at 64000, budget = min(170000, 200000-64000) = 136000 (not floored to 8000).
	p := baseParams()
	p.ModelID = "claude-sonnet-5.5"
	p.MaxInputTokens = 200000
	p.ReserveTokens = 199000
	p.Messages = []converter.UnifiedMessage{
		{Role: "user", Content: strings.Repeat("word ", 500)},
		{Role: "assistant", Content: "ok"},
		{Role: "user", Content: "continue"},
	}
	_, _, err := s.completeWithSizeRecovery(context.Background(), p)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestComputeInputBudget_FloorAtMinimum(t *testing.T) {
	s := newBudgetTestServer(&fakeBackend{}, 2)
	got := s.computeInputBudget(1000, 0) // 850 < min(8000)
	if want := 8000; got != want {
		t.Errorf("computeInputBudget = %d, want floor %d", got, want)
	}
}

func TestComputeInputBudget_FallsBackToDefaultWindow(t *testing.T) {
	s := newBudgetTestServer(&fakeBackend{}, 2)
	got := s.computeInputBudget(0, 0) // uses DefaultMaxInputTokens=200000
	if want := 170000; got != want {
		t.Errorf("computeInputBudget = %d, want %d", got, want)
	}
}

// ---------------------------------------------------------------------------
// isContentLengthError
// ---------------------------------------------------------------------------

func TestIsContentLengthError(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"content-length reason", contentLengthErr(), true},
		{"other reason", &backendpkg.HTTPError{StatusCode: 429, Body: `{"reason":"MONTHLY_REQUEST_COUNT"}`}, false},
		{"non-json body", &backendpkg.HTTPError{StatusCode: 500, Body: "internal error"}, false},
		{"plain error", errors.New("boom"), false},
		{"nil error", nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isContentLengthError(tc.err); got != tc.want {
				t.Errorf("isContentLengthError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// completeWithSizeRecovery
// ---------------------------------------------------------------------------

func TestCompleteWithSizeRecovery_RetriesThenSucceeds(t *testing.T) {
	fb := &fakeBackend{failN: 2, errFn: contentLengthErr} // fail twice, succeed on 3rd
	s := newBudgetTestServer(fb, 2)                       // 2 retries → 3 attempts

	p := baseParams()
	p.Messages = []converter.UnifiedMessage{
		{Role: "user", Content: "first"},
		{Role: "assistant", Content: "reply"},
		{Role: "user", Content: "second"},
	}

	events, _, err := s.completeWithSizeRecovery(context.Background(), p)
	if err != nil {
		t.Fatalf("expected success after retries, got error: %v", err)
	}
	if events == nil {
		t.Fatal("expected non-nil events channel")
	}
	if fb.calls != 3 {
		t.Errorf("expected 3 backend calls, got %d", fb.calls)
	}
}

func TestCompleteWithSizeRecovery_ExhaustsRetries(t *testing.T) {
	fb := &fakeBackend{failN: 99, errFn: contentLengthErr} // always fail
	s := newBudgetTestServer(fb, 2)                        // 3 attempts total

	p := baseParams()
	p.Messages = []converter.UnifiedMessage{
		{Role: "user", Content: "first"},
		{Role: "assistant", Content: "reply"},
		{Role: "user", Content: "second"},
	}

	_, _, err := s.completeWithSizeRecovery(context.Background(), p)
	if err == nil {
		t.Fatal("expected error after exhausting retries")
	}
	if !isContentLengthError(err) {
		t.Errorf("expected content-length error to be surfaced, got %v", err)
	}
	if fb.calls != 3 {
		t.Errorf("expected 3 backend calls (1 + 2 retries), got %d", fb.calls)
	}
}

func TestCompleteWithSizeRecovery_ShortCircuitsIdenticalRetry(t *testing.T) {
	t.Run("single message", func(t *testing.T) {
		fb := &fakeBackend{failN: 99, errFn: contentLengthErr}
		s := newBudgetTestServer(fb, 2)
		_, _, err := s.completeWithSizeRecovery(context.Background(), baseParams())
		if !isContentLengthError(err) {
			t.Fatalf("expected content-length error, got %v", err)
		}
		if fb.calls != 1 {
			t.Errorf("expected 1 call for single-message payload, got %d", fb.calls)
		}
	})

	t.Run("budget already at floor", func(t *testing.T) {
		fb := &fakeBackend{failN: 99, errFn: contentLengthErr}
		s := newBudgetTestServer(fb, 2)
		p := baseParams()
		p.MaxInputTokens = 1000 // floored at MinInputTokenBudget=8000
		p.Messages = []converter.UnifiedMessage{
			{Role: "user", Content: "first"},
			{Role: "assistant", Content: "reply"},
			{Role: "user", Content: "second"},
		}
		_, _, err := s.completeWithSizeRecovery(context.Background(), p)
		if !isContentLengthError(err) {
			t.Fatalf("expected content-length error, got %v", err)
		}
		if fb.calls != 1 {
			t.Errorf("expected 1 call when budget is already at floor, got %d", fb.calls)
		}
	})
}

func TestCompleteWithSizeRecovery_NonContentLengthErrorNotRetried(t *testing.T) {
	otherErr := func() error {
		return &backendpkg.HTTPError{StatusCode: 429, Body: `{"reason":"MONTHLY_REQUEST_COUNT"}`}
	}
	fb := &fakeBackend{failN: 99, errFn: otherErr}
	s := newBudgetTestServer(fb, 2)

	_, _, err := s.completeWithSizeRecovery(context.Background(), baseParams())
	if err == nil {
		t.Fatal("expected error to be surfaced")
	}
	if fb.calls != 1 {
		t.Errorf("expected exactly 1 backend call (no retry), got %d", fb.calls)
	}
}

func TestCompleteWithSizeRecovery_TrimsHistoryAndMatchesTokenEstimate(t *testing.T) {
	fb := &fakeBackend{}
	s := newBudgetTestServer(fb, 1)
	s.config.MinInputTokenBudget = 100
	s.config.InputTokenBudgetRatio = 1.0

	var messages []converter.UnifiedMessage
	for i := 0; i < 20; i++ {
		role := "user"
		if i%2 == 1 {
			role = "assistant"
		}
		messages = append(messages, converter.UnifiedMessage{
			Role:    role,
			Content: fmt.Sprintf("message %02d: %s", i, strings.Repeat("hello world ", 15)),
		})
	}
	tools := []converter.UnifiedTool{
		{
			Name:        "search",
			Description: "Search documents.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"query": map[string]any{"type": "string"},
				},
			},
		},
	}
	sysPrompt := "You are a helpful coding assistant."

	// Pick a budget that forces dropping oldest messages while keeping several.
	fullTokens := tokenizer.EstimatePromptTokensFromMessages(messages, tools) + tokenizer.ApplyClaudeCorrectionFactor(tokenizer.CountTokens(sysPrompt))
	budget := fullTokens / 2

	p := baseParams()
	p.Messages = messages
	p.Tools = tools
	p.SystemPrompt = sysPrompt
	p.MaxInputTokens = budget

	_, gotTokens, err := s.completeWithSizeRecovery(context.Background(), p)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Find exact expected kept slice and verify token count parity.
	kept, dropped := converter.FitMessagesToBudget(messages, tools, sysPrompt, budget, func(m []converter.UnifiedMessage, tl []converter.UnifiedTool, sp string) int {
		return tokenizer.EstimatePromptTokensFromMessages(m, tl) + tokenizer.ApplyClaudeCorrectionFactor(tokenizer.CountTokens(sp))
	})
	if !dropped {
		t.Fatal("expected history to be trimmed")
	}
	wantTokens := tokenizer.EstimatePromptTokensFromMessages(kept, tools) + tokenizer.ApplyClaudeCorrectionFactor(tokenizer.CountTokens(appendHistoryTrimNotice(sysPrompt)))
	if gotTokens != wantTokens {
		t.Errorf("returned inputTokens = %d, want %d", gotTokens, wantTokens)
	}
}

func TestCompleteWithSizeRecovery_ReturnsPayloadBuildError(t *testing.T) {
	fb := &fakeBackend{}
	s := newBudgetTestServer(fb, 2)

	p := baseParams()
	p.Messages = nil // triggers BuildKiroPayload "no messages to send"

	_, _, err := s.completeWithSizeRecovery(context.Background(), p)
	if err == nil {
		t.Fatal("expected error for empty messages")
	}
	var buildErr *payloadBuildError
	if !errors.As(err, &buildErr) {
		t.Errorf("expected *payloadBuildError, got %T: %v", err, err)
	}
	if fb.calls != 0 {
		t.Errorf("expected 0 backend calls on payload build error, got %d", fb.calls)
	}
}

func TestWriteUpstreamError_PayloadBuildErrorReturns400(t *testing.T) {
	s := newBudgetTestServer(&fakeBackend{}, 0)
	buildErr := &payloadBuildError{err: errors.New("no messages to send")}

	cases := []struct {
		name string
		fn   func(w http.ResponseWriter)
	}{
		{"openai", func(w http.ResponseWriter) { s.writeOpenAIUpstreamError(w, buildErr, time.Now()) }},
		{"anthropic", func(w http.ResponseWriter) { s.writeAnthropicUpstreamError(w, buildErr, time.Now()) }},
		{"responses", func(w http.ResponseWriter) { s.writeResponsesUpstreamError(w, buildErr, time.Now()) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rr := httptest.NewRecorder()
			tc.fn(rr)
			if rr.Code != http.StatusBadRequest {
				t.Errorf("%s: status = %d, want %d (body=%s)", tc.name, rr.Code, http.StatusBadRequest, rr.Body.String())
			}
			if !strings.Contains(rr.Body.String(), "no messages to send") {
				t.Errorf("%s: body %q missing error message", tc.name, rr.Body.String())
			}
		})
	}
}

// BenchmarkCompleteWithSizeRecovery_LargeHistory measures warm-cache steady-state
// performance across repeated multi-turn requests (the pre-timer call warms the
// package-global tokenCache with identical messages and tool schemas).
func BenchmarkCompleteWithSizeRecovery_LargeHistory(b *testing.B) {
	fb := &fakeBackend{}
	s := newBudgetTestServer(fb, 0)
	s.config.InputTokenBudgetRatio = 0.85
	s.config.MinInputTokenBudget = 1000

	messages := make([]converter.UnifiedMessage, 300)
	for i := range messages {
		role := "user"
		if i%2 == 1 {
			role = "assistant"
		}
		messages[i] = converter.UnifiedMessage{
			Role:    role,
			Content: fmt.Sprintf("turn %03d: %s", i, strings.Repeat("The quick brown fox jumps over the lazy dog. ", 25)),
		}
	}
	tools := make([]converter.UnifiedTool, 10)
	for i := range tools {
		tools[i] = converter.UnifiedTool{
			Name:        fmt.Sprintf("tool_%d", i),
			Description: "A sample tool used for benchmarking payload sizing and trimming.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"arg1": map[string]any{"type": "string", "description": "first argument"},
					"arg2": map[string]any{"type": "integer", "description": "second argument"},
				},
			},
		}
	}
	sysPrompt := strings.Repeat("Follow repository conventions and keep answers concise. ", 20)

	// Force ~30 messages to be trimmed on every iteration.
	total := tokenizer.EstimatePromptTokensFromMessages(messages, tools) + tokenizer.CountTokens(sysPrompt)
	maxWindow := int(float64(total) * 0.9 / 0.85)

	p := baseParams()
	p.Messages = messages
	p.Tools = tools
	p.SystemPrompt = sysPrompt
	p.MaxInputTokens = maxWindow

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := s.completeWithSizeRecovery(ctx, p); err != nil {
			b.Fatal(err)
		}
	}
}
