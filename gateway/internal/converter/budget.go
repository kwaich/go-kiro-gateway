// Package converter — input-token budgeting.
//
// FitMessagesToBudget proactively trims the oldest conversation history so the
// estimated input-token count stays within a caller-supplied budget. This is
// the primary defence against the Kiro API's CONTENT_LENGTH_EXCEEDS_THRESHOLD
// rejection, which is enforced against the entire conversationState (history +
// current message + tools + system prompt), not against any single item.
//
// The trimming strategy mirrors the Kiro CLI's own behaviour of dropping the
// oldest messages first while always preserving the most recent turn.
package converter

import "sort"

// TokenEstimator estimates the input-token cost of a set of messages, tools,
// and system prompt. The tokenizer package provides the concrete
// implementation; it is injected here to avoid an import cycle (tokenizer
// imports converter for its types).
type TokenEstimator func(messages []UnifiedMessage, tools []UnifiedTool, systemPrompt string) int

// FitMessagesToBudget drops the oldest messages until the estimated input
// token count is within budgetTokens. It always preserves at least the final
// (most recent) message, and never drops the tools or system prompt — those
// are considered fixed overhead for the request.
//
// Parameters:
//   - messages:    the full ordered conversation (oldest first, current last)
//   - tools:       tool definitions sent with the request (fixed overhead)
//   - systemPrompt: the assembled system prompt (fixed overhead)
//   - budgetTokens: the maximum allowed estimated input tokens
//   - estimate:    the token-estimation function (must be monotonically
//     non-increasing as oldest messages are dropped)
//
// Returns the (possibly shortened) message slice and a bool indicating whether
// any messages were dropped. When budgetTokens <= 0, or when there is at most
// one message, the input is returned unchanged. The returned slice is a
// re-slice of the input (no copy) when messages are dropped, so callers should
// treat the input as consumed.
func FitMessagesToBudget(
	messages []UnifiedMessage,
	tools []UnifiedTool,
	systemPrompt string,
	budgetTokens int,
	estimate TokenEstimator,
) ([]UnifiedMessage, bool) {
	if estimate == nil || budgetTokens <= 0 || len(messages) <= 1 {
		return messages, false
	}

	if estimate(messages, tools, systemPrompt) <= budgetTokens {
		return messages, false
	}

	// Binary search for the smallest number of dropped oldest messages (start
	// in [1, len(messages)-1]) that fits within budgetTokens. The final
	// message (the current turn) is always kept.
	idx := sort.Search(len(messages)-1, func(i int) bool {
		return estimate(messages[i+1:], tools, systemPrompt) <= budgetTokens
	})
	start := idx + 1
	if start >= len(messages) {
		start = len(messages) - 1
	}
	return messages[start:], true
}

// FitMessagesByCost drops the oldest messages in O(N) time using precomputed
// per-message costs. If totalFromSum is non-nil it converts the sum of kept
// message costs into the total request token count (allowing callers to apply
// fixed overhead and correction factors without re-tokenizing).
//
// Always preserves at least the final message when len(messages) > 0, and
// returns the kept slice, whether any messages were dropped, and the final
// computed token count.
func FitMessagesByCost(
	messages []UnifiedMessage,
	msgCosts []int,
	budgetTokens int,
	totalFromSum func(keptSum int) int,
) ([]UnifiedMessage, bool, int) {
	if len(messages) == 0 {
		return messages, false, 0
	}
	if len(msgCosts) != len(messages) {
		return messages, false, 0
	}

	rawSum := 0
	for _, c := range msgCosts {
		rawSum += c
	}

	eval := func(s int) int {
		if totalFromSum != nil {
			return totalFromSum(s)
		}
		return s
	}

	if budgetTokens <= 0 || len(messages) <= 1 {
		return messages, false, eval(rawSum)
	}

	start := 0
	for start < len(messages)-1 && eval(rawSum) > budgetTokens {
		rawSum -= msgCosts[start]
		start++
	}
	return messages[start:], start > 0, eval(rawSum)
}
