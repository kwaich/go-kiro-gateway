// Package server wires the chi router, registers middleware, mounts route
// handlers, and manages the HTTP server lifecycle for Kiro Gateway.
package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/auth"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/backend"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/cache"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/config"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/debug"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/middleware"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/models"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/resolver"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/truncation"
	"github.com/go-chi/chi/v5"
)

// defaultMaxRequestBodyBytes caps inbound request bodies to avoid unbounded
// memory usage on oversized requests.
const defaultMaxRequestBodyBytes int64 = 32 << 20 // 32 MiB

// Server holds all dependencies and the chi router for the gateway.
type Server struct {
	config              *config.Config
	router              chi.Router
	auth                auth.AuthManager
	cache               cache.ModelCache
	resolver            resolver.Resolver
	backend             backend.Backend
	debugLogger         debug.DebugLogger
	truncState          *truncation.State
	maxRequestBodyBytes int64

	modelRefresher   func(ctx context.Context) ([]models.ModelInfo, error)
	refreshingModels atomic.Bool

	mu         sync.Mutex
	httpServer *http.Server
}

// SetModelRefresher registers a callback invoked asynchronously when
// /v1/models is requested and the model cache is stale.
func (s *Server) SetModelRefresher(fn func(ctx context.Context) ([]models.ModelInfo, error)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.modelRefresher = fn
}

func (s *Server) getModelRefresher() func(ctx context.Context) ([]models.ModelInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.modelRefresher
}

func (s *Server) maxBodyBytes() int64 {
	if s.maxRequestBodyBytes > 0 {
		return s.maxRequestBodyBytes
	}
	return defaultMaxRequestBodyBytes
}

func (s *Server) readRequestBody(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	r.Body = http.MaxBytesReader(w, r.Body, s.maxBodyBytes())
	return io.ReadAll(r.Body)
}

func (s *Server) limitRequestBody(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil {
			r.Body = http.MaxBytesReader(w, r.Body, s.maxBodyBytes())
		}
		next.ServeHTTP(w, r)
	})
}

// New creates a Server with all dependencies injected, wires the chi
// router with the middleware stack (CORS → Auth → BodyLimit → Debug), and
// registers all route groups.
func New(
	cfg *config.Config,
	authMgr auth.AuthManager,
	modelCache cache.ModelCache,
	modelResolver resolver.Resolver,
	b backend.Backend,
	debugLogger debug.DebugLogger,
	truncState *truncation.State,
) *Server {
	s := &Server{
		config:      cfg,
		auth:        authMgr,
		cache:       modelCache,
		resolver:    modelResolver,
		backend:     b,
		debugLogger: debugLogger,
		truncState:  truncState,
	}

	s.router = s.buildRouter()
	return s
}

// Router returns the underlying chi.Router. Useful for testing.
func (s *Server) Router() chi.Router {
	return s.router
}

// Start creates and starts the HTTP server. It blocks until the server
// is shut down. Callers should use Shutdown() for graceful termination.
func (s *Server) Start() error {
	addr := fmt.Sprintf("%s:%d", s.config.Host, s.config.Port)
	srv := &http.Server{
		Addr:              addr,
		Handler:           s.router,
		ReadHeaderTimeout: 10 * time.Second,
	}

	s.mu.Lock()
	s.httpServer = srv
	s.mu.Unlock()

	return srv.ListenAndServe()
}

// Shutdown gracefully shuts down the HTTP server, waiting for in-flight
// requests to complete within the given timeout.
func (s *Server) Shutdown(timeout time.Duration) error {
	s.mu.Lock()
	srv := s.httpServer
	s.mu.Unlock()

	if srv == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return srv.Shutdown(ctx)
}

// ---------------------------------------------------------------------------
// Router construction
// ---------------------------------------------------------------------------

// buildRouter creates the chi router with middleware and routes.
func (s *Server) buildRouter() chi.Router {
	r := chi.NewRouter()

	// Global middleware stack: CORS → Auth → BodyLimit → Debug.
	r.Use(middleware.CORS())
	r.Use(middleware.Auth(s.config.ProxyAPIKey))
	r.Use(s.limitRequestBody)
	r.Use(debug.Middleware(s.debugLogger))

	// Health routes pass through Auth without validation because they are
	// outside /v1/* and not in protectedRoutes.
	r.Get("/", s.handleRoot)
	r.Get("/health", s.handleHealth)

	// OpenAI-compatible API routes.
	r.Get("/v1/models", s.handleListModels)
	r.Get("/v1/usage", s.handleUsage)
	r.Post("/v1/chat/completions", s.handleChatCompletions)
	r.Post("/v1/responses", s.handleResponses)
	r.Post("/v1/web_search", s.handleWebSearch)
	r.Get("/v1/mcp/tools", s.handleListMCPTools)

	// Anthropic-compatible API routes.
	r.Post("/v1/messages", s.handleMessages)
	r.Post("/v1/messages/count_tokens", s.handleCountTokens)

	return r
}

// ---------------------------------------------------------------------------
// Health route handlers
// ---------------------------------------------------------------------------

// handleRoot serves GET / with a JSON status response.
func (s *Server) handleRoot(w http.ResponseWriter, _ *http.Request) {
	resp := map[string]string{
		"status":  "ok",
		"message": s.config.Description,
		"version": s.config.Version,
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleHealth serves GET /health with a JSON health check response
// including a timestamp.
func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	resp := map[string]any{
		"status":    "healthy",
		"timestamp": time.Now().UTC().Format(time.RFC3339),
		"version":   s.config.Version,
	}
	writeJSON(w, http.StatusOK, resp)
}

// ---------------------------------------------------------------------------
// Response helpers
// ---------------------------------------------------------------------------

// writeJSON marshals v as JSON and writes it to w with the given status code.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
