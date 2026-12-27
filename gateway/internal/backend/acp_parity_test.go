package backend

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/config"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/streaming"
)

func newFakeACPBackendWithMode(t *testing.T, mode string) (*ACPBackend, string) {
	t.Helper()
	logFile := filepath.Join(t.TempDir(), "acp.log")
	wrapper := filepath.Join(t.TempDir(), "fake-kiro-cli.sh")
	script := "#!/bin/sh\n" +
		"export FAKE_KIRO_CLI=1\n" +
		"export FAKE_KIRO_MODE=" + mode + "\n" +
		"export FAKE_KIRO_LOG=" + logFile + "\n" +
		"exec \"" + os.Args[0] + "\" -test.run=^TestFakeKiroCLI$\n"
	if err := os.WriteFile(wrapper, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{
		KiroCLIPath:           wrapper,
		ACPMaxIdleSessions:    4,
		DefaultMaxInputTokens: 200000,
	}
	b, err := NewACPBackend(cfg)
	if err != nil {
		t.Fatalf("NewACPBackend(%s): %v", mode, err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b, logFile
}

func TestACPBackend_ThoughtUsageAndKiroMetadata(t *testing.T) {
	b, _ := newFakeACPBackendWithMode(t, "thought_and_usage")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	events, err := b.Complete(ctx, &Request{
		Payload: map[string]any{
			"conversationState": map[string]any{
				"currentMessage": map[string]any{
					"userInputMessage": map[string]any{"content": "hi"},
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	var gotThinking, gotContent string
	var credits []float64
	var pcts []float64
	for evt := range events {
		switch evt.Type {
		case streaming.EventTypeThinking:
			gotThinking += evt.ThinkingContent
		case streaming.EventTypeContent:
			gotContent += evt.Content
			if evt.ContextUsagePercentage > 0 {
				pcts = append(pcts, evt.ContextUsagePercentage)
			}
		case streaming.EventTypeUsage:
			if evt.Usage != nil {
				credits = append(credits, evt.Usage.Credits)
			}
		}
	}
	if gotThinking != "thinking step" {
		t.Errorf("thinking = %q, want %q", gotThinking, "thinking step")
	}
	if gotContent != "answer" {
		t.Errorf("content = %q, want %q", gotContent, "answer")
	}
	if len(credits) != 2 || credits[0] != 0.75 || credits[1] != 1.25 {
		t.Errorf("credits = %v, want [0.75 1.25]", credits)
	}
	if len(pcts) != 2 || pcts[0] != 42.0 || pcts[1] != 50.0 {
		t.Errorf("context percentages = %v, want [42 50]", pcts)
	}
}

func TestACPBackend_ToolCallRawInputFromUpdate(t *testing.T) {
	b, _ := newFakeACPBackendWithMode(t, "tool_call_raw_input")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	events, err := b.Complete(ctx, &Request{
		Payload: map[string]any{
			"conversationState": map[string]any{
				"currentMessage": map[string]any{
					"userInputMessage": map[string]any{"content": "read"},
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	var calls []*streaming.ToolCallInfo
	for evt := range events {
		if evt.Type == streaming.EventTypeToolCall && evt.ToolCall != nil {
			calls = append(calls, evt.ToolCall)
		}
	}
	if len(calls) != 1 {
		t.Fatalf("expected 1 deduplicated tool call event, got %d: %+v", len(calls), calls)
	}
	if calls[0].ID != "call_raw" || calls[0].Name != "read_file" || calls[0].Arguments != `{"path":"/tmp/a.txt"}` {
		t.Errorf("tool call = %+v, want call_raw/read_file with rawInput", calls[0])
	}
}

func TestACPBackend_ImagesHistoryAndConfigOptions(t *testing.T) {
	b, logFile := newFakeACPBackendWithMode(t, "config_options")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	modelsList, err := b.AvailableModels(ctx)
	if err != nil {
		t.Fatalf("AvailableModels: %v", err)
	}
	if len(modelsList) != 2 || modelsList[0].ModelID != "claude-sonnet-5.5" {
		t.Fatalf("unexpected discovered models: %+v", modelsList)
	}

	events, err := b.Complete(ctx, &Request{
		Model: "claude-sonnet-5-5",
		Payload: map[string]any{
			"additionalModelRequestFields": map[string]any{
				"output_config": map[string]any{"effort": "high"},
			},
			"conversationState": map[string]any{
				"history": []map[string]any{
					{"userInputMessage": map[string]any{"content": "prior question"}},
					{"assistantResponseMessage": map[string]any{"content": "prior answer"}},
				},
				"currentMessage": map[string]any{
					"userInputMessage": map[string]any{
						"content": "describe image",
						"images": []map[string]any{
							{"format": "png", "source": map[string]any{"bytes": "iVBORw=="}},
						},
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for range events {
	}

	logBytes, _ := os.ReadFile(logFile)
	logText := string(logBytes)
	for _, want := range []string{
		"set_config:model=claude-sonnet-5.5",
		"set_config:effort=high",
		"image:image/png",
		"prior question",
		"prior answer",
		"describe image",
	} {
		if !strings.Contains(logText, want) {
			t.Errorf("ACP log missing %q:\n%s", want, logText)
		}
	}
}

func TestACPBackend_ConfigOptionFallsBackToSlashModel(t *testing.T) {
	b, logFile := newFakeACPBackendWithMode(t, "config_opt_fallback")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Warm capabilities so hasModelConfigOpt is set.
	if _, err := b.AvailableModels(ctx); err != nil {
		t.Fatal(err)
	}
	// Clear idle pool so next Complete creates a new session and runs selectModelKiro.
	b.poolMu.Lock()
	b.idleByModel = make(map[string][]string)
	b.poolMu.Unlock()

	events, err := b.Complete(ctx, &Request{
		Model: "claude-sonnet-5-5",
		Payload: map[string]any{
			"conversationState": map[string]any{
				"currentMessage": map[string]any{
					"userInputMessage": map[string]any{"content": "hi"},
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for range events {
	}

	logBytes, _ := os.ReadFile(logFile)
	logText := string(logBytes)
	if !strings.Contains(logText, "set_config:model=claude-sonnet-5.5") {
		t.Errorf("expected set_config attempt first:\n%s", logText)
	}
	if !strings.Contains(logText, "prompt:/model claude-sonnet-5.5") {
		t.Errorf("expected fallback to /model slash command:\n%s", logText)
	}
}
