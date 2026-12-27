// Package server — OpenAI API route handlers.
//
// This file implements the OpenAI-compatible endpoints:
//   - GET  /v1/models          — list available models
//   - POST /v1/chat/completions — chat completions (streaming + non-streaming)
//
// Handlers are methods on the Server struct so they have access to all
// injected dependencies (resolver, converter, HTTP client, etc.).
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/rs/zerolog/log"

	backendpkg "github.com/chasedputnam/go-kiro-gateway/gateway/internal/backend"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/converter"
	gwerrors "github.com/chasedputnam/go-kiro-gateway/gateway/internal/errors"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/models"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/streaming"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/truncation"
)

// ---------------------------------------------------------------------------
// GET /v1/models
// ---------------------------------------------------------------------------

// handleListModels returns the list of available models in OpenAI format.
func (s *Server) handleListModels(w http.ResponseWriter, _ *http.Request) {
	log.Info().Msg("Request to /v1/models")

	if refresher := s.getModelRefresher(); refresher != nil && s.cache.IsStale() {
		if s.refreshingModels.CompareAndSwap(false, true) {
			go func() {
				defer s.refreshingModels.Store(false)
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				fresh, err := refresher(ctx)
				if err != nil {
					log.Warn().Err(err).Msg("Background model cache refresh failed")
					return
				}
				if len(fresh) > 0 {
					s.cache.Update(fresh)
					log.Info().Int("count", len(fresh)).Msg("Refreshed model cache")
				}
			}()
		}
	}

	modelIDs := s.resolver.GetAvailableModels()

	data := make([]map[string]any, 0, len(modelIDs))
	created := time.Now().Unix()
	for _, id := range modelIDs {
		entry := map[string]any{
			"id":       id,
			"object":   "model",
			"created":  created,
			"owned_by": "anthropic",
		}
		info := s.cache.Get(id)
		if info == nil {
			info = s.cache.Get(s.resolver.Resolve(id).InternalID)
		}
		if info != nil {
			if info.ModelName != "" {
				entry["display_name"] = info.ModelName
			}
			if info.Description != "" {
				entry["description"] = info.Description
			}
			if info.RateMultiplier != nil {
				entry["rate_multiplier"] = *info.RateMultiplier
			}
			if info.RateUnit != "" {
				entry["rate_unit"] = info.RateUnit
			}
			if info.PromptCaching != nil {
				entry["prompt_caching"] = info.PromptCaching
			}
			if info.MaxInputTokens > 0 {
				entry["context_window"] = info.MaxInputTokens
			}
			if info.MaxOutputTokens > 0 {
				entry["max_output_tokens"] = info.MaxOutputTokens
			}
			if len(info.SupportedInputTypes) > 0 {
				inputs := make([]string, 0, len(info.SupportedInputTypes))
				for _, t := range info.SupportedInputTypes {
					lower := strings.ToLower(strings.TrimSpace(t))
					if lower == "text" || lower == "image" {
						inputs = append(inputs, lower)
					}
				}
				if len(inputs) > 0 {
					entry["capabilities"] = map[string]any{
						"input": inputs,
					}
				}
			}
		}
		data = append(data, entry)
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"object": "list",
		"data":   data,
	})
}

// ---------------------------------------------------------------------------
// POST /v1/chat/completions
// ---------------------------------------------------------------------------

// handleChatCompletions handles OpenAI-compatible chat completion requests.
func (s *Server) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	start := time.Now()

	// Parse request body.
	body, err := s.readRequestBody(w, r)
	if err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			log.Warn().Int64("limit_bytes", maxBytesErr.Limit).Msg("Request body exceeded limit")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			w.Write(gwerrors.OpenAIErrorResponse("Request body too large", "invalid_request_error", "request_too_large"))
			return
		}
		log.Error().Err(err).Msg("Failed to read request body")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		w.Write(gwerrors.OpenAIErrorResponse("Failed to read request body", "invalid_request_error", "bad_request"))
		return
	}

	var req models.ChatCompletionRequest
	if err := json.Unmarshal(body, &req); err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnprocessableEntity)
		w.Write(gwerrors.OpenAIValidationError(fmt.Sprintf("Invalid JSON: %v", err)))
		return
	}
	body = nil

	log.Info().
		Str("model", req.Model).
		Bool("stream", req.Stream).
		Msg("Request to /v1/chat/completions")

	// Validate required fields.
	if req.Model == "" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnprocessableEntity)
		w.Write(gwerrors.OpenAIValidationError("model: field required"))
		return
	}
	if len(req.Messages) == 0 {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnprocessableEntity)
		w.Write(gwerrors.OpenAIValidationError("messages: field required and must not be empty"))
		return
	}

	// Resolve model name.
	resolution := s.resolver.Resolve(req.Model)
	modelID := resolution.InternalID

	// Truncation recovery: check for truncated tool results and content.
	if s.config.TruncationRecovery {
		req.Messages = s.applyOpenAITruncationRecovery(req.Messages)
	}

	// Convert to unified format, then build Kiro payload.
	converted, err := converter.ConvertOpenAIRequest(req, s.config)
	if err != nil {
		log.Error().Err(err).Msg("Conversion error")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		w.Write(gwerrors.OpenAIErrorResponse(err.Error(), "invalid_request_error", "conversion_error"))
		s.debugLogger.FlushOnError(http.StatusBadRequest, err.Error())
		return
	}

	// Derive a stable conversation ID for multi-turn continuity / caching.
	conversationID := deriveConversationID(r.Header.Get("X-Kiro-Conversation-Id"), converted.SystemPrompt, converted.Messages)

	// Determine profile ARN.
	profileARN := s.auth.ProfileARN()

	// Fast-fail tool-name limit validation before tokenizing and building the
	// actual — possibly history-trimmed — payload inside completeWithSizeRecovery.
	if err := converter.ValidateToolNames(converted.Tools); err != nil {
		log.Error().Err(err).Msg("Payload build error")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		w.Write(gwerrors.OpenAIErrorResponse(err.Error(), "invalid_request_error", "conversion_error"))
		s.debugLogger.FlushOnError(http.StatusBadRequest, err.Error())
		return
	}

	// Build Kiro API URL and stream options.
	kiroURL := s.auth.APIHost() + "/generateAssistantResponse"
	maxInputTokens := s.cache.GetMaxInputTokens(modelID)
	streamOpts := streaming.DefaultStreamOptions(s.config)

	// Tokens reserved for the completion (OpenAI max_tokens is optional).
	reserveTokens := 0
	if req.MaxTokens != nil {
		reserveTokens = *req.MaxTokens
	}

	model := req.Model
	stream := req.Stream
	req = models.ChatCompletionRequest{}
	streamCtx, cancelStream := context.WithCancel(r.Context())
	defer cancelStream()

	effort := ""
	if converter.ValidEffort(converted.ReasoningEffort) {
		effort = converted.ReasoningEffort
	}

	// Build the payload within an input-token budget and send it: trims oldest
	// history proactively and retries on CONTENT_LENGTH_EXCEEDS_THRESHOLD.
	events, inputTokens, err := s.completeWithSizeRecovery(streamCtx, sizeRecoveryParams{
		Messages:       converted.Messages,
		SystemPrompt:   converted.SystemPrompt,
		Tools:          converted.Tools,
		ToolChoice:     converted.ToolChoice,
		ModelID:        modelID,
		ConversationID: conversationID,
		ProfileARN:     profileARN,
		InjectThinking: true,
		Effort:         effort,
		Model:          model,
		KiroURL:        kiroURL,
		Stream:         stream,
		StreamOpts:     streamOpts,
		MaxInputTokens: maxInputTokens,
		ReserveTokens:  reserveTokens,
	})
	// Release converted request structures before streaming begins.
	converted = nil
	if err != nil {
		s.writeOpenAIUpstreamError(w, err, start)
		return
	}

	if stream {
		s.handleOpenAIStreaming(w, events, model, maxInputTokens, inputTokens, streamOpts, start)
	} else {
		s.handleOpenAINonStreaming(w, events, model, maxInputTokens, inputTokens, streamOpts, start)
	}
}

// writeOpenAIUpstreamError writes an OpenAI-format error response for a failed
// upstream request. It forwards the upstream status for *HTTPError and returns
// 502 for transport-level errors, matching the previous behaviour.
func (s *Server) writeOpenAIUpstreamError(w http.ResponseWriter, err error, start time.Time) {
	var buildErr *payloadBuildError
	if errors.As(err, &buildErr) {
		log.Error().Err(buildErr).Msg("Payload build error")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		w.Write(gwerrors.OpenAIErrorResponse(buildErr.Error(), "invalid_request_error", "conversion_error"))
		s.debugLogger.FlushOnError(http.StatusBadRequest, buildErr.Error())
		return
	}
	duration := time.Since(start)
	var httpErr *backendpkg.HTTPError
	if errors.As(err, &httpErr) {
		log.Warn().Int("status", httpErr.StatusCode).Dur("duration", duration).Str("error", truncateString(httpErr.Body, 100)).Msg("POST /v1/chat/completions - upstream error")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(httpErr.StatusCode)
		w.Write(gwerrors.OpenAIErrorResponse(httpErr.Body, "api_error", httpErr.StatusCode))
		s.debugLogger.FlushOnError(httpErr.StatusCode, httpErr.Body)
		return
	}
	log.Error().Err(err).Dur("duration", duration).Msg("HTTP 502 - POST /v1/chat/completions")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadGateway)
	w.Write(gwerrors.OpenAIErrorResponse(err.Error(), "api_error", http.StatusBadGateway))
	s.debugLogger.FlushOnError(http.StatusBadGateway, err.Error())
}

// handleOpenAIStreaming streams the given Kiro events to the client in OpenAI
// SSE format. The upstream request has already been sent by
// completeWithSizeRecovery.
func (s *Server) handleOpenAIStreaming(
	w http.ResponseWriter,
	events <-chan streaming.KiroEvent,
	model string,
	maxInputTokens int,
	inputTokens int,
	streamOpts streaming.StreamOptions,
	start time.Time,
) {
	openAIOpts := streaming.OpenAIStreamOptions{
		Model:                model,
		ThinkingHandlingMode: streamOpts.ThinkingHandlingMode,
		MaxInputTokens:       maxInputTokens,
		InputTokens:          inputTokens,
	}

	truncatedCalls := streaming.StreamToOpenAI(w, events, openAIOpts)

	if s.config.TruncationRecovery {
		for _, tc := range truncatedCalls {
			s.truncState.SaveToolTruncation(tc.ID, tc.Name, map[string]any{
				"size_bytes": len(tc.Arguments),
				"reason":     "upstream_truncation",
			})
		}
	}

	duration := time.Since(start)
	log.Info().
		Int("status", http.StatusOK).
		Str("method", "POST").
		Str("path", "/v1/chat/completions").
		Dur("duration", duration).
		Msg("HTTP 200 - POST /v1/chat/completions (streaming) - completed")

	s.debugLogger.DiscardBuffers()
}

// handleOpenAINonStreaming collects the given Kiro events into a single OpenAI
// response. The upstream request has already been sent by
// completeWithSizeRecovery.
func (s *Server) handleOpenAINonStreaming(
	w http.ResponseWriter,
	events <-chan streaming.KiroEvent,
	model string,
	maxInputTokens int,
	inputTokens int,
	streamOpts streaming.StreamOptions,
	start time.Time,
) {
	collected := streaming.CollectFullResponse(events)

	// An upstream error (e.g. a refusal) must not be reported as an empty
	// success response — surface it so callers can react.
	if collected.Err != nil {
		s.writeOpenAIUpstreamError(w, collected.Err, start)
		return
	}

	openAIResp := streaming.BuildOpenAIResponse(collected, streaming.OpenAINonStreamOptions{
		Model:                model,
		ThinkingHandlingMode: streamOpts.ThinkingHandlingMode,
		MaxInputTokens:       maxInputTokens,
		InputTokens:          inputTokens,
	})

	if s.config.TruncationRecovery {
		for _, tc := range collected.TruncatedToolCalls {
			s.truncState.SaveToolTruncation(tc.ID, tc.Name, map[string]any{
				"size_bytes": len(tc.Arguments),
				"reason":     "upstream_truncation",
			})
		}
	}

	duration := time.Since(start)
	log.Info().
		Int("status", http.StatusOK).
		Str("method", "POST").
		Str("path", "/v1/chat/completions").
		Dur("duration", duration).
		Msg("HTTP 200 - POST /v1/chat/completions (non-streaming) - completed")

	// Log the response for debug and mark request as successful.
	if s.debugLogger.Enabled() {
		if respBody, err := json.Marshal(openAIResp); err == nil {
			s.debugLogger.LogModifiedChunk(respBody)
		}
	}
	s.debugLogger.DiscardBuffers()

	writeJSON(w, http.StatusOK, openAIResp)
}

// ---------------------------------------------------------------------------
// Truncation recovery for OpenAI messages
// ---------------------------------------------------------------------------

// applyOpenAITruncationRecovery checks messages for truncated tool results
// and content, injecting recovery notices where needed.
func (s *Server) applyOpenAITruncationRecovery(messages []models.ChatMessage) []models.ChatMessage {
	var result []models.ChatMessage
	toolResultsModified := 0
	contentNoticesAdded := 0

	for _, msg := range messages {
		// Check tool messages for truncated tool calls.
		if msg.Role == "tool" && msg.ToolCallID != "" {
			info := s.truncState.GetToolTruncation(msg.ToolCallID)
			if info != nil {
				originalContent := extractStringContent(msg.Content)
				modified := truncation.PrependToolResultNotice(originalContent)
				msg.Content = modified
				result = append(result, msg)
				toolResultsModified++
				log.Debug().Str("tool_call_id", msg.ToolCallID).Msg("Modified tool_result with truncation notice")
				continue
			}
		}

		// Check assistant messages for truncated content.
		if msg.Role == "assistant" {
			textContent := extractStringContent(msg.Content)
			if textContent != "" {
				info := s.truncState.GetContentTruncation(textContent)
				if info != nil {
					result = append(result, msg)
					// Inject synthetic user message about truncation.
					result = append(result, models.ChatMessage{
						Role:    "user",
						Content: truncation.GenerateTruncationUserMessage(),
					})
					contentNoticesAdded++
					log.Debug().Str("hash", info.MessageHash).Msg("Added truncation notice after assistant message")
					continue
				}
			}
		}

		result = append(result, msg)
	}

	if toolResultsModified > 0 || contentNoticesAdded > 0 {
		log.Info().
			Int("tool_results_modified", toolResultsModified).
			Int("content_notices_added", contentNoticesAdded).
			Msg("Truncation recovery applied")
	}

	return result
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// extractStringContent extracts a string from content that may be a string
// or another type. Returns "" for non-string content.
func extractStringContent(content any) string {
	if s, ok := content.(string); ok {
		return s
	}
	return ""
}

// truncateString truncates a string to maxLen characters, appending "..."
// if truncated.
func truncateString(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}
