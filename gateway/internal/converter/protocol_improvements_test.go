package converter

import (
	"strings"
	"testing"

	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/config"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/models"
)

func TestToolResultIsError_PropagatesToKiroStatus(t *testing.T) {
	cfg := &config.Config{MaxToolResultContentLength: 10000}
	req := models.AnthropicMessagesRequest{
		Model:     "claude-sonnet-5.5",
		MaxTokens: 1024,
		Tools: []models.AnthropicTool{
			{Name: "run", InputSchema: map[string]any{"type": "object"}},
		},
		Messages: []models.AnthropicMessage{
			{Role: "user", Content: "run it"},
			{Role: "assistant", Content: []any{
				map[string]any{"type": "tool_use", "id": "t1", "name": "run", "input": map[string]any{}},
				map[string]any{"type": "tool_use", "id": "t2", "name": "run", "input": map[string]any{}},
			}},
			{Role: "user", Content: []any{
				map[string]any{"type": "tool_result", "tool_use_id": "t1", "content": "boom", "is_error": true},
				map[string]any{"type": "tool_result", "tool_use_id": "t2", "content": "ok"},
			}},
		},
	}
	converted, err := ConvertAnthropicRequest(req, cfg)
	if err != nil {
		t.Fatal(err)
	}
	res, err := BuildKiroPayload(BuildKiroPayloadOptions{
		Messages:       converted.Messages,
		ModelID:        "claude-sonnet-5.5",
		Tools:          converted.Tools,
		ConversationID: "conv-1",
		Cfg:            cfg,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := res.Payload["conversationState"].(map[string]any)["currentMessage"].(map[string]any)["userInputMessage"].(map[string]any)["userInputMessageContext"].(map[string]any)
	results := ctx["toolResults"].([]map[string]any)
	if len(results) != 2 {
		t.Fatalf("expected 2 toolResults, got %d", len(results))
	}
	if results[0]["status"] != "error" {
		t.Errorf("results[0].status = %v, want error", results[0]["status"])
	}
	if results[1]["status"] != "success" {
		t.Errorf("results[1].status = %v, want success", results[1]["status"])
	}
}

func TestParseToolChoice_AndBuildKiroPayload(t *testing.T) {
	cases := []struct {
		raw  any
		want ToolChoice
	}{
		{"none", ToolChoice{Mode: "none"}},
		{"auto", ToolChoice{Mode: "auto"}},
		{"required", ToolChoice{Mode: "required"}},
		{"any", ToolChoice{Mode: "required"}},
		{map[string]any{"type": "tool", "name": "lookup"}, ToolChoice{Mode: "tool", Name: "lookup"}},
		{map[string]any{"type": "function", "function": map[string]any{"name": "calc"}}, ToolChoice{Mode: "tool", Name: "calc"}},
		{map[string]any{"type": "function", "name": "flat"}, ToolChoice{Mode: "tool", Name: "flat"}},
	}
	for _, tc := range cases {
		if got := ParseToolChoice(tc.raw); got != tc.want {
			t.Errorf("ParseToolChoice(%v) = %+v, want %+v", tc.raw, got, tc.want)
		}
	}

	cfg := &config.Config{}
	tools := []UnifiedTool{
		{Name: "a", Description: "A", InputSchema: map[string]any{"type": "object"}},
		{Name: "b", Description: "B", InputSchema: map[string]any{"type": "object"}},
	}
	// tool_choice: none omits tools.
	noneRes, err := BuildKiroPayload(BuildKiroPayloadOptions{
		Messages:   []UnifiedMessage{{Role: "user", Content: "hi"}},
		Tools:      tools,
		ToolChoice: ToolChoice{Mode: "none"},
		Cfg:        cfg,
	})
	if err != nil {
		t.Fatal(err)
	}
	uim := noneRes.Payload["conversationState"].(map[string]any)["currentMessage"].(map[string]any)["userInputMessage"].(map[string]any)
	if _, hasCtx := uim["userInputMessageContext"]; hasCtx {
		t.Error("expected no userInputMessageContext when tool_choice is none")
	}

	// tool_choice: specific tool filters tools and adds instruction.
	oneRes, err := BuildKiroPayload(BuildKiroPayloadOptions{
		Messages:   []UnifiedMessage{{Role: "user", Content: "hi"}},
		Tools:      tools,
		ToolChoice: ToolChoice{Mode: "tool", Name: "b"},
		Cfg:        cfg,
	})
	if err != nil {
		t.Fatal(err)
	}
	oneUIM := oneRes.Payload["conversationState"].(map[string]any)["currentMessage"].(map[string]any)["userInputMessage"].(map[string]any)
	oneTools := oneUIM["userInputMessageContext"].(map[string]any)["tools"].([]map[string]any)
	if len(oneTools) != 1 || oneTools[0]["toolSpecification"].(map[string]any)["name"] != "b" {
		t.Fatalf("expected only tool b, got %+v", oneTools)
	}
	if !strings.Contains(oneUIM["content"].(string), `"b"`) {
		t.Errorf("expected tool choice instruction in content, got %q", oneUIM["content"])
	}
}

func TestBuildKiroPayload_SuppressAdditionalFieldsAndPromptCaching(t *testing.T) {
	cfg := &config.Config{DefaultEffort: "high", PromptCaching: true}
	res, err := BuildKiroPayload(BuildKiroPayloadOptions{
		Messages:                 []UnifiedMessage{{Role: "user", Content: "hi"}},
		Tools:                    []UnifiedTool{{Name: "t", InputSchema: map[string]any{"type": "object"}}},
		Effort:                   "max",
		SuppressAdditionalFields: true,
		EnablePromptCaching:      true,
		Cfg:                      cfg,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := res.Payload["additionalModelRequestFields"]; ok {
		t.Error("expected additionalModelRequestFields to be omitted when suppressed")
	}
	ctx := res.Payload["conversationState"].(map[string]any)["currentMessage"].(map[string]any)["userInputMessage"].(map[string]any)["userInputMessageContext"].(map[string]any)
	cp, ok := ctx["cachePoint"].(map[string]any)
	if !ok || cp["type"] != "default" {
		t.Errorf("expected cachePoint default, got %v", ctx["cachePoint"])
	}
}
