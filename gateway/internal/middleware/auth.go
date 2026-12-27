package middleware

import (
	"crypto/subtle"
	"net/http"
	"strings"

	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/errors"
)

// apiKeyRoute describes how to extract and validate the API key for a
// specific route, and which error format to use on failure.
type apiKeyRoute struct {
	// acceptXAPIKey indicates whether the x-api-key header is accepted
	// as an alternative to Authorization: Bearer.
	acceptXAPIKey bool
	// useAnthropicError selects Anthropic error format when true,
	// OpenAI error format when false.
	useAnthropicError bool
}

// protectedRoutes maps URL paths to their API key validation rules.
var protectedRoutes = map[string]apiKeyRoute{
	"/v1/models":                {acceptXAPIKey: false, useAnthropicError: false},
	"/v1/usage":                 {acceptXAPIKey: false, useAnthropicError: false},
	"/v1/chat/completions":      {acceptXAPIKey: false, useAnthropicError: false},
	"/v1/messages":              {acceptXAPIKey: true, useAnthropicError: true},
	"/v1/messages/count_tokens": {acceptXAPIKey: true, useAnthropicError: true},
	"/v1/responses":             {acceptXAPIKey: false, useAnthropicError: false},
	"/v1/web_search":            {acceptXAPIKey: false, useAnthropicError: false},
	"/v1/mcp/tools":             {acceptXAPIKey: false, useAnthropicError: false},
}

// Auth returns a chi-compatible middleware that validates the API key on
// protected endpoints. Unprotected paths (e.g. /, /health) pass through
// without any check. Any /v1/* route not listed in protectedRoutes requires
// Authorization: Bearer authentication by default.
//
// For OpenAI, usage, and MCP endpoints (/v1/models, /v1/usage,
// /v1/chat/completions, /v1/responses, /v1/web_search,
// /v1/mcp/tools) the key must be provided via the Authorization: Bearer header.
//
// For Anthropic endpoints (/v1/messages, /v1/messages/count_tokens) the key
// may be provided via either Authorization: Bearer or x-api-key.
//
// On failure the middleware returns HTTP 401 with a format-appropriate
// JSON error body (OpenAI or Anthropic format).
func Auth(proxyAPIKey string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			route, protected := protectedRoutes[r.URL.Path]
			if !protected && strings.HasPrefix(r.URL.Path, "/v1/") {
				// Protect any /v1/* route by default with OpenAI Bearer auth.
				protected = true
				route = apiKeyRoute{}
			}
			if !protected {
				next.ServeHTTP(w, r)
				return
			}

			// Fail closed if the configured proxy API key is empty.
			if proxyAPIKey == "" {
				writeAuthError(w, route.useAnthropicError)
				return
			}

			// Extract the API key from the request.
			key := extractBearerToken(r)
			if key == "" && route.acceptXAPIKey {
				key = strings.TrimSpace(r.Header.Get("x-api-key"))
			}

			if subtle.ConstantTimeCompare([]byte(key), []byte(proxyAPIKey)) != 1 {
				writeAuthError(w, route.useAnthropicError)
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}

// extractBearerToken extracts the token from an Authorization: Bearer header.
// Returns an empty string when the header is missing or malformed.
func extractBearerToken(r *http.Request) string {
	auth := r.Header.Get("Authorization")
	if auth == "" {
		return ""
	}
	const prefix = "Bearer "
	if len(auth) < len(prefix) || !strings.EqualFold(auth[:len(prefix)], prefix) {
		return ""
	}
	return strings.TrimSpace(auth[len(prefix):])
}

// writeAuthError writes a 401 Unauthorized response in the appropriate
// error format (OpenAI or Anthropic).
func writeAuthError(w http.ResponseWriter, anthropicFormat bool) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusUnauthorized)

	if anthropicFormat {
		body := errors.AnthropicErrorResponse("Invalid API Key", "authentication_error")
		_, _ = w.Write(body)
	} else {
		body := errors.OpenAIErrorResponse("Invalid API Key", "authentication_error", "invalid_api_key")
		_, _ = w.Write(body)
	}
}
