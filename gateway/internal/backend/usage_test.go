package backend

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
)

type stubKiroClient struct {
	fn func(ctx context.Context, method, url string, payload any, stream bool) (*http.Response, error)
}

func (s *stubKiroClient) RequestWithRetry(ctx context.Context, method, url string, payload any, stream bool) (*http.Response, error) {
	return s.fn(ctx, method, url, payload, stream)
}

func TestHTTPBackend_GetUsageLimits_SuccessAndParams(t *testing.T) {
	var gotMethod, gotURL string
	b := NewHTTPBackend(&stubKiroClient{
		fn: func(_ context.Context, method, rawURL string, _ any, stream bool) (*http.Response, error) {
			gotMethod = method
			gotURL = rawURL
			if stream {
				t.Error("expected non-streaming request")
			}
			body := `{
				"nextDateReset": 1767225600,
				"subscriptionInfo": {"subscriptionTitle": "KIRO PRO", "type": "Q_DEVELOPER_STANDALONE_PRO"},
				"userInfo": {"email": "dev@example.com"},
				"usageBreakdownList": [{
					"resourceType": "CREDIT",
					"displayName": "Credits",
					"currentUsage": 12,
					"usageLimit": 500,
					"currentUsageWithPrecision": 12.5,
					"usageLimitWithPrecision": 500.0,
					"overageCap": 100.0,
					"currentOverages": 0.0,
					"unit": "INVOCATIONS"
				}]
			}`
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(body)),
			}, nil
		},
	})

	limits, err := b.GetUsageLimits(context.Background(), "https://q.us-east-1.amazonaws.com", "arn:aws:codewhisperer:us-east-1:123:profile/abc")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gotMethod != http.MethodGet {
		t.Errorf("method = %q, want GET", gotMethod)
	}
	for _, want := range []string{
		"/getUsageLimits",
		"origin=AI_EDITOR",
		"resourceType=AGENTIC_REQUEST",
		"isEmailRequired=true",
		"profileArn=arn%3Aaws%3Acodewhisperer",
	} {
		if !strings.Contains(gotURL, want) {
			t.Errorf("URL %q missing %q", gotURL, want)
		}
	}
	if limits.SubscriptionTitle != "KIRO PRO" || limits.Email != "dev@example.com" {
		t.Fatalf("unexpected limits metadata: %+v", limits)
	}
	if len(limits.UsageBreakdowns) != 1 || limits.UsageBreakdowns[0].ResourceType != "CREDIT" {
		t.Fatalf("unexpected breakdowns: %+v", limits.UsageBreakdowns)
	}
	if limits.UsageBreakdowns[0].CurrentUsageWithPrecision == nil || *limits.UsageBreakdowns[0].CurrentUsageWithPrecision != 12.5 {
		t.Errorf("currentUsageWithPrecision = %v, want 12.5", limits.UsageBreakdowns[0].CurrentUsageWithPrecision)
	}
}

func TestHTTPBackend_GetUsageLimits_OmitsEmptyProfileAndPropagatesHTTPError(t *testing.T) {
	var gotURL string
	b := NewHTTPBackend(&stubKiroClient{
		fn: func(_ context.Context, _, rawURL string, _ any, _ bool) (*http.Response, error) {
			gotURL = rawURL
			return &http.Response{
				StatusCode: http.StatusForbidden,
				Body:       io.NopCloser(strings.NewReader(`{"message":"denied"}`)),
			}, nil
		},
	})

	_, err := b.GetUsageLimits(context.Background(), "https://q.us-east-1.amazonaws.com", "")
	if strings.Contains(gotURL, "profileArn=") {
		t.Errorf("expected empty profileArn to be omitted, got %q", gotURL)
	}
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusForbidden {
		t.Fatalf("expected HTTPError 403, got %v", err)
	}
}
