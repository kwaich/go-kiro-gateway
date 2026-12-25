// Package server — web search route handler.
//
// This file implements POST /v1/web_search, which runs a query with Kiro's
// web search for clients that supply their own search tool.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/rs/zerolog/log"

	backendpkg "github.com/chasedputnam/go-kiro-gateway/gateway/internal/backend"
	gwerrors "github.com/chasedputnam/go-kiro-gateway/gateway/internal/errors"
)

// webSearchTimeout bounds a search, retries included, so a stalled upstream
// does not hold the client for the HTTP client's much longer timeout.
const webSearchTimeout = 20 * time.Second

// webSearcher is implemented by backends that can search the web. The ACP
// backend does not.
type webSearcher interface {
	WebSearch(ctx context.Context, qHost, profileARN, query string) ([]backendpkg.SearchResult, error)
}

func (s *Server) handleWebSearch(w http.ResponseWriter, r *http.Request) {
	fail := func(status int, message, errType string) {
		writeJSON(w, status, json.RawMessage(gwerrors.OpenAIErrorResponse(message, errType, errType)))
	}

	searcher, ok := s.backend.(webSearcher)
	if !ok {
		fail(http.StatusNotImplemented, "Web search is not supported by the ACP backend", "invalid_request_error")
		return
	}

	body, err := s.readRequestBody(w, r)
	if err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			log.Warn().Int64("limit_bytes", maxBytesErr.Limit).Msg("Request body exceeded limit")
			fail(http.StatusRequestEntityTooLarge, "Request body too large", "invalid_request_error")
			return
		}
		fail(http.StatusBadRequest, "Failed to read request body", "invalid_request_error")
		return
	}

	var req struct {
		Query string `json:"query"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		fail(http.StatusBadRequest, "Invalid JSON: "+err.Error(), "invalid_request_error")
		return
	}
	if strings.TrimSpace(req.Query) == "" {
		fail(http.StatusBadRequest, "query: field required", "invalid_request_error")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), webSearchTimeout)
	defer cancel()

	results, err := searcher.WebSearch(ctx, s.auth.QHost(), s.auth.ProfileARN(), req.Query)
	if err != nil {
		log.Warn().Err(err).Msg("POST /v1/web_search - upstream error")
		status := http.StatusBadGateway
		var httpErr *backendpkg.HTTPError
		if errors.As(err, &httpErr) {
			status = httpErr.StatusCode
		}
		fail(status, err.Error(), "api_error")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"results": results})
}
