// Package server — Kiro MCP route handlers (web_search, tools/list).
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

// webSearchTimeout bounds an MCP call, retries included, so a stalled upstream
// does not hold the client for the HTTP client's much longer timeout.
const webSearchTimeout = 20 * time.Second

// webSearcher is implemented by backends that can search the web. The ACP
// backend does not.
type webSearcher interface {
	WebSearch(ctx context.Context, qHost, profileARN, query string) ([]backendpkg.SearchResult, error)
}

type mcpToolLister interface {
	ListMCPTools(ctx context.Context, qHost, profileARN string) ([]backendpkg.MCPTool, error)
}

func writeMCPError(w http.ResponseWriter, status int, message, errType string) {
	writeJSON(w, status, json.RawMessage(gwerrors.OpenAIErrorResponse(message, errType, errType)))
}

func (s *Server) handleWebSearch(w http.ResponseWriter, r *http.Request) {
	searcher, ok := s.backend.(webSearcher)
	if !ok {
		writeMCPError(w, http.StatusNotImplemented, "Web search is not supported by the ACP backend", "invalid_request_error")
		return
	}

	body, err := s.readRequestBody(w, r)
	if err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			log.Warn().Int64("limit_bytes", maxBytesErr.Limit).Msg("Request body exceeded limit")
			writeMCPError(w, http.StatusRequestEntityTooLarge, "Request body too large", "invalid_request_error")
			return
		}
		writeMCPError(w, http.StatusBadRequest, "Failed to read request body", "invalid_request_error")
		return
	}

	var req struct {
		Query string `json:"query"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		writeMCPError(w, http.StatusBadRequest, "Invalid JSON: "+err.Error(), "invalid_request_error")
		return
	}
	if strings.TrimSpace(req.Query) == "" {
		writeMCPError(w, http.StatusBadRequest, "query: field required", "invalid_request_error")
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
		writeMCPError(w, status, err.Error(), "api_error")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"results": results})
}

func (s *Server) handleListMCPTools(w http.ResponseWriter, r *http.Request) {
	lister, ok := s.backend.(mcpToolLister)
	if !ok {
		writeMCPError(w, http.StatusNotImplemented, "MCP tool listing is not supported by the ACP backend", "invalid_request_error")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), webSearchTimeout)
	defer cancel()

	tools, err := lister.ListMCPTools(ctx, s.auth.QHost(), s.auth.ProfileARN())
	if err != nil {
		log.Warn().Err(err).Msg("GET /v1/mcp/tools - upstream error")
		status := http.StatusBadGateway
		var httpErr *backendpkg.HTTPError
		if errors.As(err, &httpErr) {
			status = httpErr.StatusCode
		}
		writeMCPError(w, status, err.Error(), "api_error")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"tools": tools})
}
