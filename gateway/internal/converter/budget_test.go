package converter

import (
	"strings"
	"testing"
)

// charEstimate is a deterministic TokenEstimator for tests: it counts the
// total number of content characters across all messages plus the system
// prompt. Tools are ignored.
func charEstimate(messages []UnifiedMessage, _ []UnifiedTool, systemPrompt string) int {
	total := len(systemPrompt)
	for _, m := range messages {
		total += len(m.Content)
	}
	return total
}

func msgs(contents ...string) []UnifiedMessage {
	out := make([]UnifiedMessage, 0, len(contents))
	for i, c := range contents {
		role := "user"
		if i%2 == 1 {
			role = "assistant"
		}
		out = append(out, UnifiedMessage{Role: role, Content: c})
	}
	return out
}

func TestFitMessagesToBudget_DropsOldestWhenOverBudget(t *testing.T) {
	in := msgs("aaaaaaaaaa", "bbbbbbbbbb", "cccccccccc") // 10 + 10 + 10 = 30
	out, dropped := FitMessagesToBudget(in, nil, "", 15, charEstimate)

	if !dropped {
		t.Fatalf("expected dropped=true")
	}
	if len(out) != 1 {
		t.Fatalf("expected 1 message kept, got %d", len(out))
	}
	// The most recent message must always be preserved.
	if out[len(out)-1].Content != "cccccccccc" {
		t.Errorf("expected last message preserved, got %q", out[len(out)-1].Content)
	}
}

func TestFitMessagesToBudget_KeepsAllWhenUnderBudget(t *testing.T) {
	in := msgs("aa", "bb", "cc")
	out, dropped := FitMessagesToBudget(in, nil, "", 1000, charEstimate)

	if dropped {
		t.Fatalf("expected dropped=false when under budget")
	}
	if len(out) != 3 {
		t.Fatalf("expected all 3 messages kept, got %d", len(out))
	}
}

func TestFitMessagesToBudget_AlwaysKeepsFinalMessage(t *testing.T) {
	// The final message alone exceeds the budget; it must still be kept.
	in := msgs("hugehistorymessage", "x") // 18 + 1
	out, dropped := FitMessagesToBudget(in, nil, "", 0+1, charEstimate)

	if !dropped {
		t.Fatalf("expected dropped=true")
	}
	if len(out) != 1 || out[0].Content != "x" {
		t.Fatalf("expected only final message kept, got %+v", out)
	}
}

func TestFitMessagesToBudget_NoOpForZeroBudget(t *testing.T) {
	in := msgs("aa", "bb", "cc")
	out, dropped := FitMessagesToBudget(in, nil, "", 0, charEstimate)

	if dropped || len(out) != 3 {
		t.Fatalf("expected no-op for budget<=0, got dropped=%v len=%d", dropped, len(out))
	}
}

func TestFitMessagesToBudget_NoOpForSingleMessage(t *testing.T) {
	in := msgs("this single message is very large")
	out, dropped := FitMessagesToBudget(in, nil, "", 1, charEstimate)

	if dropped || len(out) != 1 {
		t.Fatalf("expected no-op for single message, got dropped=%v len=%d", dropped, len(out))
	}
}

func TestFitMessagesToBudget_NilEstimatorIsNoOp(t *testing.T) {
	in := msgs("aa", "bb", "cc")
	out, dropped := FitMessagesToBudget(in, nil, "", 1, nil)

	if dropped || len(out) != 3 {
		t.Fatalf("expected no-op for nil estimator, got dropped=%v len=%d", dropped, len(out))
	}
}

func TestFitMessagesToBudget_SystemPromptCountsTowardBudget(t *testing.T) {
	// System prompt is fixed overhead: a large prompt forces more trimming.
	in := msgs("aaaaa", "bbbbb", "ccccc") // 5 + 5 + 5 = 15
	// Budget 12 with a 10-char system prompt: total starts 25, must drop to
	// fit prompt(10)+messages <=12 → keep only final message (10+5=15>12 →
	// keep final only, 10+5=15 still >12 but len==1 stops).
	out, dropped := FitMessagesToBudget(in, nil, "1234567890", 12, charEstimate)

	if !dropped {
		t.Fatalf("expected dropped=true")
	}
	if len(out) != 1 || out[0].Content != "ccccc" {
		t.Fatalf("expected only final message kept, got %+v", out)
	}
}

func TestFitMessagesToBudget_LogarithmicEstimatorCalls(t *testing.T) {
	in := make([]UnifiedMessage, 300)
	for i := range in {
		in[i] = UnifiedMessage{Role: "user", Content: strings.Repeat("x", 10)}
	}
	calls := 0
	est := func(messages []UnifiedMessage, _ []UnifiedTool, _ string) int {
		calls++
		return len(messages) * 10
	}

	// 300 * 10 = 3000; budget 1500 should keep the last 150 messages.
	out, dropped := FitMessagesToBudget(in, nil, "", 1500, est)
	if !dropped {
		t.Fatalf("expected dropped=true")
	}
	if len(out) != 150 {
		t.Fatalf("expected 150 messages kept, got %d", len(out))
	}
	if calls > 15 {
		t.Fatalf("expected O(log N) <= 15 estimator calls, got %d", calls)
	}
}

func TestFitMessagesByCost_EdgeCasesAndParity(t *testing.T) {
	// Empty slice.
	out, dropped, total := FitMessagesByCost(nil, nil, 10, nil)
	if dropped || len(out) != 0 || total != 0 {
		t.Fatalf("empty: got len=%d dropped=%v total=%d", len(out), dropped, total)
	}

	// Length mismatch guard.
	in := msgs("aa", "bb")
	out, dropped, total = FitMessagesByCost(in, []int{2}, 10, nil)
	if dropped || len(out) != 2 || total != 0 {
		t.Fatalf("mismatch: got len=%d dropped=%v total=%d", len(out), dropped, total)
	}

	// Under budget.
	in = msgs("aa", "bb", "cc")
	out, dropped, total = FitMessagesByCost(in, []int{2, 2, 2}, 10, nil)
	if dropped || len(out) != 3 || total != 6 {
		t.Fatalf("under budget: got len=%d dropped=%v total=%d", len(out), dropped, total)
	}

	// Zero budget.
	out, dropped, total = FitMessagesByCost(in, []int{2, 2, 2}, 0, nil)
	if dropped || len(out) != 3 || total != 6 {
		t.Fatalf("zero budget: got len=%d dropped=%v total=%d", len(out), dropped, total)
	}

	// Single message.
	single := msgs("this is large")
	out, dropped, total = FitMessagesByCost(single, []int{13}, 1, nil)
	if dropped || len(out) != 1 || total != 13 {
		t.Fatalf("single: got len=%d dropped=%v total=%d", len(out), dropped, total)
	}

	// Huge final message is always kept.
	in = msgs("old", "huge")
	out, dropped, total = FitMessagesByCost(in, []int{3, 4}, 2, nil)
	if !dropped || len(out) != 1 || out[0].Content != "huge" || total != 4 {
		t.Fatalf("huge final: got len=%d dropped=%v total=%d", len(out), dropped, total)
	}

	// Parity with FitMessagesToBudget using overhead + correction factor.
	in = msgs("12345", "123456", "1234567", "12345678", "12345")
	costs := []int{5, 6, 7, 8, 5}
	totalFn := func(sum int) int {
		return 10 + int(float64(sum+3)*1.15)
	}
	est := func(messages []UnifiedMessage, _ []UnifiedTool, _ string) int {
		s := 0
		for _, m := range messages {
			s += len(m.Content)
		}
		return totalFn(s)
	}

	wantOut, wantDropped := FitMessagesToBudget(in, nil, "", 35, est)
	gotOut, gotDropped, gotTotal := FitMessagesByCost(in, costs, 35, totalFn)
	if gotDropped != wantDropped || len(gotOut) != len(wantOut) {
		t.Fatalf("parity mismatch: got len=%d dropped=%v, want len=%d dropped=%v",
			len(gotOut), gotDropped, len(wantOut), wantDropped)
	}
	wantTotal := est(wantOut, nil, "")
	if gotTotal != wantTotal {
		t.Fatalf("total mismatch: got %d, want %d", gotTotal, wantTotal)
	}
}
