package backend

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
)

// UsageLimits holds account subscription, reset, and quota details from Kiro's
// /getUsageLimits endpoint.
type UsageLimits struct {
	SubscriptionTitle string           `json:"subscriptionTitle,omitempty"`
	SubscriptionType  string           `json:"subscriptionType,omitempty"`
	Email             string           `json:"email,omitempty"`
	NextDateReset     *float64         `json:"nextDateReset,omitempty"`
	UsageBreakdowns   []UsageBreakdown `json:"usageBreakdowns"`
}

// UsageBreakdown describes quota consumption for one Kiro resource type.
type UsageBreakdown struct {
	ResourceType              string   `json:"resourceType"`
	DisplayName               string   `json:"displayName,omitempty"`
	CurrentUsage              float64  `json:"currentUsage"`
	UsageLimit                float64  `json:"usageLimit"`
	CurrentUsageWithPrecision *float64 `json:"currentUsageWithPrecision,omitempty"`
	UsageLimitWithPrecision   *float64 `json:"usageLimitWithPrecision,omitempty"`
	OverageCap                *float64 `json:"overageCap,omitempty"`
	CurrentOverages           *float64 `json:"currentOverages,omitempty"`
	NextDateReset             *float64 `json:"nextDateReset,omitempty"`
	Unit                      string   `json:"unit,omitempty"`
}

// GetUsageLimits fetches account quota and credit usage from Kiro's
// /getUsageLimits endpoint without consuming credits.
func (b *HTTPBackend) GetUsageLimits(ctx context.Context, qHost, profileARN string) (*UsageLimits, error) {
	u, err := url.Parse(qHost + "/getUsageLimits")
	if err != nil {
		return nil, fmt.Errorf("parse usage limits URL: %w", err)
	}
	q := u.Query()
	q.Set("origin", "AI_EDITOR")
	q.Set("resourceType", "AGENTIC_REQUEST")
	q.Set("isEmailRequired", "true")
	if profileARN != "" {
		q.Set("profileArn", profileARN)
	}
	u.RawQuery = q.Encode()

	resp, err := b.kiroClient.RequestWithRetry(ctx, http.MethodGet, u.String(), nil, false)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, &HTTPError{StatusCode: resp.StatusCode, Body: string(body)}
	}

	var raw struct {
		NextDateReset    *float64 `json:"nextDateReset"`
		SubscriptionInfo struct {
			SubscriptionTitle string `json:"subscriptionTitle"`
			Type              string `json:"type"`
		} `json:"subscriptionInfo"`
		UserInfo struct {
			Email string `json:"email"`
		} `json:"userInfo"`
		UsageBreakdownList []UsageBreakdown `json:"usageBreakdownList"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return nil, fmt.Errorf("decode usage limits response: %w", err)
	}

	breakdowns := raw.UsageBreakdownList
	if breakdowns == nil {
		breakdowns = []UsageBreakdown{}
	}
	return &UsageLimits{
		SubscriptionTitle: raw.SubscriptionInfo.SubscriptionTitle,
		SubscriptionType:  raw.SubscriptionInfo.Type,
		Email:             raw.UserInfo.Email,
		NextDateReset:     raw.NextDateReset,
		UsageBreakdowns:   breakdowns,
	}, nil
}
