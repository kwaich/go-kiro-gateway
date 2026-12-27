package server

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/rs/zerolog/log"

	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/converter"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/streaming"
)

const maxServerWebSearchRounds = 3

func (s *Server) completeWithOptionalWebSearch(
	ctx context.Context,
	p sizeRecoveryParams,
	hasServerWebSearch bool,
) (<-chan streaming.KiroEvent, int, error) {
	if !hasServerWebSearch || p.ToolChoice.Mode == "none" {
		return s.completeWithSizeRecovery(ctx, p)
	}
	searcher, ok := s.backend.(webSearcher)
	if !ok {
		return s.completeWithSizeRecovery(ctx, p)
	}

	existing := make(map[string]bool, len(p.Tools))
	for _, t := range p.Tools {
		existing[t.Name] = true
	}
	synthTool := converter.NewServerWebSearchTool(existing)
	baseTools := append([]converter.UnifiedTool(nil), p.Tools...)
	messages := append([]converter.UnifiedMessage(nil), p.Messages...)

	var totalInputTokens int
	for round := 0; round <= maxServerWebSearchRounds; round++ {
		roundParams := p
		roundParams.Messages = messages
		if round < maxServerWebSearchRounds {
			roundParams.Tools = append(append([]converter.UnifiedTool(nil), baseTools...), synthTool)
		} else {
			// Force a final answer without offering web search again.
			roundParams.Tools = baseTools
		}
		if round == 0 {
			if roundParams.ToolChoice.Mode == "tool" && strings.HasPrefix(strings.ToLower(roundParams.ToolChoice.Name), "web_search") {
				roundParams.ToolChoice.Name = synthTool.Name
			}
		} else {
			// Avoid re-forcing required/tool choice after search results are returned.
			roundParams.ToolChoice = converter.ToolChoice{}
		}

		events, inputTokens, err := s.completeWithSizeRecovery(ctx, roundParams)
		if err != nil {
			return nil, 0, err
		}
		totalInputTokens = inputTokens

		collected := streaming.CollectFullResponse(events)
		if collected.Err != nil {
			return replayCollectedResponse(collected, nil), totalInputTokens, nil
		}

		var searchCalls, clientCalls []streaming.ToolCallInfo
		for _, tc := range collected.ToolCalls {
			if tc.Name == synthTool.Name {
				searchCalls = append(searchCalls, tc)
			} else {
				clientCalls = append(clientCalls, tc)
			}
		}

		if len(searchCalls) == 0 || round == maxServerWebSearchRounds {
			return replayCollectedResponse(collected, clientCalls), totalInputTokens, nil
		}
		// If the model mixed server web search with client tools in the same
		// turn, return the client tool calls immediately and drop the synthetic call.
		if len(clientCalls) > 0 {
			return replayCollectedResponse(collected, clientCalls), totalInputTokens, nil
		}

		assistantToolCalls := make([]map[string]any, 0, len(searchCalls))
		toolResults := make([]map[string]any, 0, len(searchCalls))
		for _, tc := range searchCalls {
			callID := tc.ID
			if callID == "" {
				callID = "toolu_" + uuid.New().String()[:24]
			}
			args := tc.Arguments
			if strings.TrimSpace(args) == "" {
				args = "{}"
			}
			assistantToolCalls = append(assistantToolCalls, map[string]any{
				"id":   callID,
				"type": "function",
				"function": map[string]any{
					"name":      tc.Name,
					"arguments": args,
				},
			})

			var parsed struct {
				Query string `json:"query"`
			}
			_ = json.Unmarshal([]byte(args), &parsed)
			query := strings.TrimSpace(parsed.Query)

			tr := map[string]any{
				"type":        "tool_result",
				"tool_use_id": callID,
			}
			if query == "" {
				tr["content"] = "web search failed: query is required"
				tr["is_error"] = true
			} else {
				searchCtx, cancel := context.WithTimeout(ctx, webSearchTimeout)
				results, sErr := searcher.WebSearch(searchCtx, s.auth.QHost(), s.auth.ProfileARN(), query)
				cancel()
				if sErr != nil {
					log.Warn().Err(sErr).Str("query", query).Msg("server-side web search failed")
					tr["content"] = fmt.Sprintf("web search failed: %v", sErr)
					tr["is_error"] = true
				} else {
					encoded, mErr := json.Marshal(map[string]any{"results": results})
					if mErr != nil {
						tr["content"] = fmt.Sprintf("web search failed: %v", mErr)
						tr["is_error"] = true
					} else {
						tr["content"] = string(encoded)
					}
				}
			}
			toolResults = append(toolResults, tr)
		}

		messages = append(messages,
			converter.UnifiedMessage{
				Role:      "assistant",
				Content:   collected.Content,
				ToolCalls: assistantToolCalls,
			},
			converter.UnifiedMessage{
				Role:        "user",
				ToolResults: toolResults,
			},
		)
	}

	return replayCollectedResponse(&streaming.CollectedResponse{}, nil), totalInputTokens, nil
}

func replayCollectedResponse(collected *streaming.CollectedResponse, toolCalls []streaming.ToolCallInfo) <-chan streaming.KiroEvent {
	ch := make(chan streaming.KiroEvent, 12+len(toolCalls))
	go func() {
		defer close(ch)
		if collected.Err != nil {
			ch <- streaming.KiroEvent{Type: streaming.EventTypeError, Error: collected.Err}
			return
		}
		if collected.ThinkingContent != "" {
			ch <- streaming.KiroEvent{Type: streaming.EventTypeThinking, ThinkingContent: collected.ThinkingContent}
		}
		if collected.Content != "" {
			ch <- streaming.KiroEvent{
				Type:    streaming.EventTypeContent,
				Content: collected.Content,
			}
		}
		if collected.ContextUsagePercentage > 0 {
			ch <- streaming.KiroEvent{
				Type:                   streaming.EventTypeContent,
				ContextUsagePercentage: collected.ContextUsagePercentage,
			}
		}
		for i := range toolCalls {
			tc := toolCalls[i]
			ch <- streaming.KiroEvent{Type: streaming.EventTypeToolCall, ToolCall: &tc}
		}
		if collected.Credits != nil {
			ch <- streaming.KiroEvent{
				Type:  streaming.EventTypeUsage,
				Usage: &streaming.UsageInfo{Credits: *collected.Credits},
			}
		}
		if len(collected.WebLinks) > 0 {
			ch <- streaming.KiroEvent{
				Type:     streaming.EventTypeWebLinks,
				WebLinks: collected.WebLinks,
			}
		}
		if len(collected.CodeReferences) > 0 {
			ch <- streaming.KiroEvent{
				Type:           streaming.EventTypeCodeReference,
				CodeReferences: collected.CodeReferences,
			}
		}
		ch <- streaming.KiroEvent{Type: streaming.EventTypeDone}
	}()
	return ch
}
