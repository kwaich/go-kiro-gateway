package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/rs/zerolog/log"

	backendpkg "github.com/chasedputnam/go-kiro-gateway/gateway/internal/backend"
	gwerrors "github.com/chasedputnam/go-kiro-gateway/gateway/internal/errors"
)

const usageTimeout = 15 * time.Second

type usageFetcher interface {
	GetUsageLimits(ctx context.Context, qHost, profileARN string) (*backendpkg.UsageLimits, error)
}

func (s *Server) handleUsage(w http.ResponseWriter, r *http.Request) {
	fail := func(status int, message, errType string) {
		writeJSON(w, status, json.RawMessage(gwerrors.OpenAIErrorResponse(message, errType, errType)))
	}

	fetcher, ok := s.backend.(usageFetcher)
	if !ok {
		fail(http.StatusNotImplemented, "Usage limits are not supported by the ACP backend", "invalid_request_error")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), usageTimeout)
	defer cancel()

	limits, err := fetcher.GetUsageLimits(ctx, s.auth.QHost(), s.auth.ProfileARN())
	if err != nil {
		log.Warn().Err(err).Msg("GET /v1/usage - upstream error")
		status := http.StatusBadGateway
		var httpErr *backendpkg.HTTPError
		if errors.As(err, &httpErr) {
			status = httpErr.StatusCode
		}
		fail(status, err.Error(), "api_error")
		return
	}
	writeJSON(w, http.StatusOK, limits)
}
