// Package server — payload size recovery.
//
// This file implements two complementary defences against the Kiro API's
// CONTENT_LENGTH_EXCEEDS_THRESHOLD rejection (which stops the calling agent):
//
//  1. Proactive: computeInputBudget derives a per-request input-token budget
//     from the model's context window, and completeWithSizeRecovery trims the
//     oldest history (via converter.FitMessagesByCost) before sending.
//
//  2. Reactive: when the API still returns a content-length rejection (the
//     token estimate is approximate), completeWithSizeRecovery shrinks the
//     budget and retries up to config.PayloadSizeMaxRetries times before
//     surfacing the error — so a single oversized turn no longer hard-fails
//     the agent.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/rs/zerolog/log"

	backendpkg "github.com/chasedputnam/go-kiro-gateway/gateway/internal/backend"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/converter"
	gwerrors "github.com/chasedputnam/go-kiro-gateway/gateway/internal/errors"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/streaming"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/tokenizer"
)

// contentLengthReason is the Kiro API ValidationException reason code returned
// when the request exceeds the model's context-length threshold.
const contentLengthReason = "CONTENT_LENGTH_EXCEEDS_THRESHOLD"

// historyTrimNotice is appended to the system prompt when older history is
// dropped, reusing the [System Notice] convention the TruncationRecovery
// system-prompt block already legitimises for the model.
const historyTrimNotice = "\n\n[System Notice] Older conversation history was trimmed to fit the model's context window."

// sizeRecoveryParams bundles everything completeWithSizeRecovery needs to
// (re)build and send a Kiro payload across retries.
type sizeRecoveryParams struct {
	// Fields needed to rebuild the payload on each attempt.
	Messages       []converter.UnifiedMessage
	SystemPrompt   string
	Tools          []converter.UnifiedTool
	ToolChoice     converter.ToolChoice
	ModelID        string
	ConversationID string
	ProfileARN     string
	InjectThinking bool
	Thinking       *converter.ThinkingConfig
	Effort         string // native effort level (low|medium|high|xhigh|max)

	// Fields needed to send the request.
	Model          string // public model name for the backend request
	KiroURL        string
	Stream         bool
	StreamOpts     streaming.StreamOptions
	MaxInputTokens int // model context window (tokens)
	ReserveTokens  int // tokens reserved for the completion (client max_tokens)
}

// computeInputBudget derives the input-token budget for a request: a fraction
// (InputTokenBudgetRatio) of the model context window, minus the tokens
// reserved for the completion, floored at MinInputTokenBudget so we never trim
// the conversation into uselessness.
func (s *Server) computeInputBudget(maxInputTokens, reserveTokens int) int {
	if maxInputTokens <= 0 {
		maxInputTokens = s.config.DefaultMaxInputTokens
	}
	if reserveTokens < 0 {
		reserveTokens = 0
	}
	ratioBudget := int(float64(maxInputTokens) * s.config.InputTokenBudgetRatio)
	budget := ratioBudget
	if reserveTokens > 0 {
		if reserveBudget := maxInputTokens - reserveTokens; reserveBudget < budget {
			budget = reserveBudget
		}
	}
	if budget < s.config.MinInputTokenBudget {
		budget = s.config.MinInputTokenBudget
	}
	return budget
}

// payloadBuildError wraps errors returned by converter.BuildKiroPayload so
// route handlers can return HTTP 400 instead of treating them as 502 upstream
// errors.
type payloadBuildError struct {
	err error
}

func (e *payloadBuildError) Error() string { return e.err.Error() }
func (e *payloadBuildError) Unwrap() error { return e.err }

// isContentLengthError reports whether err is a Kiro API rejection caused by
// the request exceeding the content-length threshold.
func isContentLengthError(err error) bool {
	var httpErr *backendpkg.HTTPError
	if !errors.As(err, &httpErr) {
		return false
	}
	var body map[string]any
	if json.Unmarshal([]byte(httpErr.Body), &body) != nil {
		return false
	}
	return gwerrors.EnhanceKiroError(body).Reason == contentLengthReason
}

func isAdditionalFieldsUnsupportedError(err error) bool {
	var httpErr *backendpkg.HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusBadRequest {
		return false
	}
	lower := strings.ToLower(httpErr.Body)
	return strings.Contains(lower, "additionalmodelrequestfields") && strings.Contains(lower, "not supported")
}

func isCachePointUnsupportedError(err error) bool {
	var httpErr *backendpkg.HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusBadRequest {
		return false
	}
	return strings.Contains(strings.ToLower(httpErr.Body), "cachepoint")
}

// completeWithSizeRecovery builds the Kiro payload within an input-token
// budget, sends it, retries without additionalModelRequestFields or cachePoint
// when a model rejects them with HTTP 400, and shrinks the budget on
// content-length rejections. It returns the backend event channel and the
// estimated input tokens for the payload that was ultimately sent.
//
// The returned error preserves the underlying *backend.HTTPError (or transport
// error), so callers can forward the upstream status to the client exactly as
// before when recovery is exhausted.
func (s *Server) completeWithSizeRecovery(
	ctx context.Context,
	p sizeRecoveryParams,
) (<-chan streaming.KiroEvent, int, error) {
	reserveTokens := p.ReserveTokens
	enablePromptCaching := s.config.PromptCaching
	if s.cache != nil {
		if info := s.cache.Get(p.ModelID); info != nil {
			if info.MaxOutputTokens > 0 && reserveTokens > info.MaxOutputTokens {
				reserveTokens = info.MaxOutputTokens
			}
			if info.PromptCaching != nil && !info.PromptCaching.SupportsPromptCaching {
				enablePromptCaching = false
			}
		}
	}
	suppressAdditional := s.cache != nil && !s.cache.SupportsAdditionalFields(p.ModelID)
	budget := s.computeInputBudget(p.MaxInputTokens, reserveTokens)
	maxAttempts := s.config.PayloadSizeMaxRetries + 1

	// Precompute per-message raw token costs and fixed overhead once so
	// history trimming and retries avoid O(N*K) re-tokenization.
	msgRawCosts := make([]int, len(p.Messages))
	for i, msg := range p.Messages {
		msgRawCosts[i] = tokenizer.CountSingleMessageRawTokens(msg)
	}
	toolsTokens := tokenizer.CountToolsTokens(p.Tools)
	baseSysTokens := tokenizer.ApplyClaudeCorrectionFactor(tokenizer.CountTokens(p.SystemPrompt))
	var (
		trimmedSysPrompt     string
		trimmedSysTokens     int
		trimmedSysCalculated bool
	)
	totalFromSum := func(rawSum int) int {
		return toolsTokens + baseSysTokens + tokenizer.ApplyClaudeCorrectionFactor(rawSum+3)
	}

	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		messages, dropped, inputTokens := converter.FitMessagesByCost(
			p.Messages, msgRawCosts, budget, totalFromSum,
		)
		systemPrompt := p.SystemPrompt

		if dropped {
			if !trimmedSysCalculated {
				trimmedSysPrompt = appendHistoryTrimNotice(p.SystemPrompt)
				trimmedSysTokens = tokenizer.ApplyClaudeCorrectionFactor(tokenizer.CountTokens(trimmedSysPrompt))
				trimmedSysCalculated = true
			}
			systemPrompt = trimmedSysPrompt
			inputTokens = inputTokens - baseSysTokens + trimmedSysTokens
			log.Warn().
				Int("attempt", attempt).
				Int("budget_tokens", budget).
				Int("kept_messages", len(messages)).
				Int("original_messages", len(p.Messages)).
				Msg("trimmed conversation history to fit input-token budget")
		}

		payloadResult, err := converter.BuildKiroPayload(converter.BuildKiroPayloadOptions{
			Messages:                 messages,
			SystemPrompt:             systemPrompt,
			ModelID:                  p.ModelID,
			Tools:                    p.Tools,
			ToolChoice:               p.ToolChoice,
			ConversationID:           p.ConversationID,
			ProfileARN:               p.ProfileARN,
			InjectThinking:           p.InjectThinking,
			Thinking:                 p.Thinking,
			Effort:                   p.Effort,
			SuppressAdditionalFields: suppressAdditional,
			EnablePromptCaching:      enablePromptCaching,
			Cfg:                      s.config,
		})
		if err != nil {
			return nil, 0, &payloadBuildError{err: err}
		}

		// Log the payload that is actually being sent (post-trim) when debug logging is enabled.
		if s.debugLogger != nil && s.debugLogger.Enabled() {
			if kiroBody, mErr := json.Marshal(payloadResult.Payload); mErr == nil {
				s.debugLogger.LogKiroRequestBody(kiroBody)
			}
		}

		events, err := s.backend.Complete(ctx, &backendpkg.Request{
			Payload:        payloadResult.Payload,
			Model:          p.Model,
			Stream:         p.Stream,
			ProfileARN:     p.ProfileARN,
			ConversationID: p.ConversationID,
			KiroURL:        p.KiroURL,
			MaxInputTokens: p.MaxInputTokens,
			StreamOpts:     p.StreamOpts,
		})
		if err == nil {
			return events, inputTokens, nil
		}

		lastErr = err

		// Retry immediately without consuming a size-recovery attempt when an
		// older model rejects additionalModelRequestFields.
		if isAdditionalFieldsUnsupportedError(err) && !suppressAdditional {
			log.Warn().Str("model", p.ModelID).Msg("model rejected additionalModelRequestFields; caching as unsupported and retrying without it")
			if s.cache != nil {
				s.cache.MarkAdditionalFieldsUnsupported(p.ModelID)
			}
			suppressAdditional = true
			attempt--
			continue
		}

		// Retry once without cachePoint if upstream rejects prompt caching.
		if isCachePointUnsupportedError(err) && enablePromptCaching {
			log.Warn().Str("model", p.ModelID).Msg("model rejected cachePoint; retrying without prompt caching")
			enablePromptCaching = false
			attempt--
			continue
		}

		// Only retry on content-length rejections, and only if attempts remain.
		if !isContentLengthError(err) || attempt == maxAttempts-1 {
			return nil, 0, err
		}

		// Shrink the budget ~30% so FitMessagesByCost drops more next time.
		newBudget := budget * 7 / 10
		if newBudget < s.config.MinInputTokenBudget {
			newBudget = s.config.MinInputTokenBudget
		}
		if len(messages) <= 1 || newBudget >= budget {
			return nil, 0, err
		}
		log.Warn().
			Int("attempt", attempt).
			Int("old_budget", budget).
			Int("new_budget", newBudget).
			Msg("content-length rejection from Kiro API; shrinking payload and retrying")
		budget = newBudget
	}

	return nil, 0, lastErr
}

// appendHistoryTrimNotice appends the history-trim [System Notice] to the
// system prompt, handling the empty-prompt case.
func appendHistoryTrimNotice(systemPrompt string) string {
	if systemPrompt == "" {
		return strings.TrimSpace(historyTrimNotice)
	}
	return systemPrompt + historyTrimNotice
}
