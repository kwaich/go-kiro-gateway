// Kiro Gateway - Go implementation
//
// Entry point for the gateway binary. Handles configuration loading,
// dependency injection wiring, startup model loading, and graceful
// lifecycle management (SIGINT/SIGTERM).
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/auth"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/backend"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/cache"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/client"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/config"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/debug"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/logging"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/models"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/resolver"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/server"
	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/truncation"
)

// version is set at compile time via ldflags:
//
//	go build -ldflags "-X main.version=1.0.0" ./cmd/gateway
var version = "dev"

// shutdownTimeout is the maximum time to wait for in-flight requests
// to complete during graceful shutdown.
const shutdownTimeout = 30 * time.Second

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "fatal: %v\n", err)
		os.Exit(1)
	}
}

// run contains the full application lifecycle. It returns an error on
// fatal startup failures; graceful shutdown returns nil.
func run() error {
	// 1. Load configuration.
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}
	cfg.Version = version
	client.SetKiroIDEVersion(cfg.KiroIDEVersion)
	client.SetKiroAgentMode(cfg.KiroAgentMode)

	// 2. Initialize structured logging.
	logging.Init(cfg.LogLevel, nil)

	log.Info().Str("version", version).Msg("Kiro Gateway starting")
	log.Info().Str("openai_api_mode", cfg.OpenAIAPIMode).Msg("OpenAI API mode")
	if cfg.ProxyAPIKey == "my-super-secret-password-123" {
		log.Warn().Str("host", cfg.Host).Msg("Using default PROXY_API_KEY; set a strong PROXY_API_KEY before exposing the gateway")
	}

	// 3. Initialize auth manager (skipped in ACP mode).
	var authMgr auth.AuthManager
	if cfg.BackendMode != "acp" {
		authMgr, err = auth.NewAuthManager(cfg)
		if err != nil {
			return fmt.Errorf("auth: %w", err)
		}
	} else {
		authMgr = &noopAuthManager{region: cfg.Region}
	}

	// 4. Initialize model cache and load models from Kiro API.
	modelCache := cache.NewWithDefault(cfg.ModelCacheTTL, cfg.DefaultMaxInputTokens)
	loadModelsAtStartup(cfg, authMgr, modelCache)

	// Add hidden models to cache.
	for displayName, internalID := range cfg.HiddenModels {
		modelCache.AddHiddenModel(displayName, internalID)
	}

	// 5. Initialize model resolver.
	modelResolver := resolver.New(modelCache, resolver.Config{
		HiddenModels:   cfg.HiddenModels,
		Aliases:        cfg.ModelAliases,
		HiddenFromList: cfg.HiddenFromList,
	})

	// 6. Initialize HTTP client.
	kiroClient := client.NewKiroClient(authMgr, cfg)

	// 7. Initialize debug logger.
	debugLogger := debug.NewDebugLogger(cfg.DebugMode, cfg.DebugDir)

	// Log the startup model fetch for debug visibility.
	logStartupModels(debugLogger, modelCache)

	// Initialize truncation state.
	truncState := truncation.NewState()

	// Select and initialize backend.
	var b backend.Backend
	if cfg.BackendMode == "acp" {
		acpBackend, err := backend.NewACPBackend(cfg)
		if err != nil {
			return fmt.Errorf("acp backend: %w", err)
		}
		b = acpBackend
		discCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if acpModels, discErr := acpBackend.AvailableModels(discCtx); discErr != nil {
			log.Warn().Err(discErr).Msg("ACP model discovery failed, keeping fallback model list")
		} else if len(acpModels) > 0 {
			modelCache.Update(acpModels)
			log.Info().Int("count", len(acpModels)).Msg("Loaded models from ACP backend")
		}
		cancel()
	} else {
		b = backend.NewHTTPBackend(kiroClient)
		log.Info().Msg("Backend: HTTP (Kiro API)")
	}
	defer b.Close()

	// Create server with all dependencies.
	srv := server.New(cfg, authMgr, modelCache, modelResolver, b, debugLogger, truncState)
	if cfg.BackendMode != "acp" {
		srv.SetModelRefresher(func(ctx context.Context) ([]models.ModelInfo, error) {
			return fetchModelsFromKiro(ctx, cfg, authMgr)
		})
	}

	// Print startup banner.
	printBanner(cfg)

	// Start server with graceful shutdown.
	return startWithGracefulShutdown(srv, cfg)
}

// loadModelsAtStartup attempts to load models from the Kiro
// ListAvailableModels API. On failure it falls back to the hardcoded
// fallback model list from config, logging enough detail for operators
// to diagnose the failure.
func loadModelsAtStartup(cfg *config.Config, authMgr auth.AuthManager, modelCache cache.ModelCache) {
	loadFallback := func() {
		fallbackIDs := make([]string, 0, len(cfg.FallbackModels))
		fallback := make([]models.ModelInfo, 0, len(cfg.FallbackModels))
		for _, fm := range cfg.FallbackModels {
			fallback = append(fallback, models.ModelInfo{
				ModelID:        fm.ModelID,
				MaxInputTokens: cfg.DefaultMaxInputTokens,
				DisplayName:    fm.ModelID,
			})
			fallbackIDs = append(fallbackIDs, fm.ModelID)
		}
		modelCache.Update(fallback)

		log.Info().
			Int("count", len(fallback)).
			Strs("models", fallbackIDs).
			Msg("Loaded fallback models")
	}

	if cfg.BackendMode == "acp" {
		log.Info().Msg("ACP backend mode: skipping Kiro ListAvailableModels API call")
		loadFallback()
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	log.Info().Str("host", authMgr.QHost()).Msg("Fetching models from Kiro API")

	modelList, err := fetchModelsFromKiro(ctx, cfg, authMgr)
	if err != nil {
		log.Warn().Err(err).Msg("Failed to load models from Kiro API, using fallback list")
		loadFallback()
		return
	}

	loadedIDs := make([]string, 0, len(modelList))
	for _, m := range modelList {
		loadedIDs = append(loadedIDs, m.ModelID)
	}
	modelCache.Update(modelList)

	log.Info().
		Int("count", len(modelList)).
		Strs("models", loadedIDs).
		Msg("Loaded models from Kiro API")
}

// fetchModelsFromKiro calls the Kiro ListAvailableModels API and returns
// the parsed model list. This is a best-effort call at startup. Each step
// is logged so operators can pinpoint failures from the console output.
func fetchModelsFromKiro(ctx context.Context, cfg *config.Config, authMgr auth.AuthManager) ([]models.ModelInfo, error) {
	apiURL := fmt.Sprintf("%s/ListAvailableModels", authMgr.QHost())
	log.Debug().Str("url", apiURL).Msg("Requesting model list from Kiro API")

	httpClient := &http.Client{
		Transport: client.BuildTransport(cfg),
		Timeout:   15 * time.Second,
	}

	var resp *http.Response
	for attempt := 0; attempt < 2; attempt++ {
		token, err := authMgr.GetAccessToken(ctx)
		if err != nil {
			log.Error().Err(err).Msg("Failed to obtain access token for model fetch")
			return nil, fmt.Errorf("get access token: %w", err)
		}
		log.Debug().Msg("Access token obtained for model fetch")

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, apiURL, nil)
		if err != nil {
			log.Error().Err(err).Str("url", apiURL).Msg("Failed to create model list request")
			return nil, fmt.Errorf("create request: %w", err)
		}
		profileARN := authMgr.ProfileARN()
		client.SetKiroHeaders(req, token, authMgr.Fingerprint(), profileARN)

		// The Kiro API expects origin on every request, and profileArn for
		// Kiro Desktop auth (omit when empty for AWS SSO OIDC).
		q := req.URL.Query()
		if profileARN != "" {
			q.Set("profileArn", profileARN)
		}
		q.Set("origin", "AI_EDITOR")
		req.URL.RawQuery = q.Encode()

		log.Debug().
			Str("url", req.URL.String()).
			Str("profileArn", profileARN).
			Int("attempt", attempt+1).
			Msg("Sending ListAvailableModels request")

		resp, err = httpClient.Do(req)
		if err != nil {
			log.Error().Err(err).Str("url", apiURL).Msg("HTTP request to Kiro API failed")
			return nil, fmt.Errorf("HTTP request to %s: %w", apiURL, err)
		}

		if (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden) && attempt == 0 {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			log.Warn().Int("status", resp.StatusCode).Msg("ListAvailableModels auth rejected, refreshing token and retrying")
			if refreshErr := authMgr.ForceRefresh(ctx); refreshErr != nil {
				log.Warn().Err(refreshErr).Msg("Token refresh failed during model fetch")
				return nil, fmt.Errorf("refresh token after HTTP %d: %w", resp.StatusCode, refreshErr)
			}
			continue
		}
		break
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		// Read the response body for diagnostic detail.
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		log.Error().
			Int("status", resp.StatusCode).
			Str("url", apiURL).
			Str("body", string(errBody)).
			Msg("Kiro API returned non-200 status for model list")
		return nil, fmt.Errorf("ListAvailableModels returned status %d: %s", resp.StatusCode, string(errBody))
	}

	// Parse the response. The Kiro API returns a JSON object with a
	// "models" array. Limits live inside "tokenLimits" (with flat
	// "maxInputTokens" supported for backward compatibility).
	type kiroTokenLimits struct {
		MaxInputTokens  int `json:"maxInputTokens"`
		MaxOutputTokens int `json:"maxOutputTokens"`
	}
	type kiroModel struct {
		ModelID             string                    `json:"modelId"`
		ModelName           string                    `json:"modelName"`
		Description         string                    `json:"description"`
		RateMultiplier      *float64                  `json:"rateMultiplier"`
		RateUnit            string                    `json:"rateUnit"`
		PromptCaching       *models.PromptCachingInfo `json:"promptCaching"`
		MaxInputTokens      int                       `json:"maxInputTokens"`
		TokenLimits         *kiroTokenLimits          `json:"tokenLimits"`
		SupportedInputTypes []string                  `json:"supportedInputTypes"`
	}
	type listModelsResponse struct {
		Models []kiroModel `json:"models"`
	}

	var body listModelsResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		log.Error().Err(err).Str("url", apiURL).Msg("Failed to decode model list response")
		return nil, fmt.Errorf("decode response: %w", err)
	}

	result := make([]models.ModelInfo, 0, len(body.Models))
	for _, m := range body.Models {
		maxInput := 0
		maxOutput := 0
		if m.TokenLimits != nil {
			if m.TokenLimits.MaxInputTokens > 0 {
				maxInput = m.TokenLimits.MaxInputTokens
			}
			if m.TokenLimits.MaxOutputTokens > 0 {
				maxOutput = m.TokenLimits.MaxOutputTokens
			}
		}
		if maxInput <= 0 && m.MaxInputTokens > 0 {
			maxInput = m.MaxInputTokens
		}
		if maxInput <= 0 {
			maxInput = cfg.DefaultMaxInputTokens
		}
		displayName := m.ModelName
		if displayName == "" {
			displayName = m.ModelID
		}
		result = append(result, models.ModelInfo{
			ModelID:             m.ModelID,
			ModelName:           m.ModelName,
			Description:         m.Description,
			RateMultiplier:      m.RateMultiplier,
			RateUnit:            m.RateUnit,
			PromptCaching:       m.PromptCaching,
			MaxInputTokens:      maxInput,
			MaxOutputTokens:     maxOutput,
			SupportedInputTypes: m.SupportedInputTypes,
			DisplayName:         displayName,
		})
	}

	return result, nil
}

// logStartupModels writes the loaded model list to the debug log directory
// so operators can verify which models were discovered at startup. This runs
// after the debug logger is initialised and the model cache is populated.
func logStartupModels(dl debug.DebugLogger, modelCache cache.ModelCache) {
	modelIDs := modelCache.GetAllModelIDs()
	if len(modelIDs) == 0 {
		return
	}

	info := map[string]any{
		"event":     "startup_models_loaded",
		"model_ids": modelIDs,
		"count":     len(modelIDs),
		"timestamp": time.Now().UTC().Format(time.RFC3339),
	}
	data, err := json.MarshalIndent(info, "", "  ")
	if err != nil {
		return
	}
	dl.LogAppMessage(fmt.Sprintf("[startup] Loaded %d models: %s", len(modelIDs), string(data)))
}

// printBanner prints the startup banner with server URL and useful paths.
func printBanner(cfg *config.Config) {
	addr := fmt.Sprintf("http://%s:%d", cfg.Host, cfg.Port)
	if cfg.Host == "0.0.0.0" {
		addr = fmt.Sprintf("http://localhost:%d", cfg.Port)
	}

	fmt.Println()
	fmt.Println("╔══════════════════════════════════════════════════════╗")
	fmt.Println("║                  Go Kiro Gateway                     ║")
	fmt.Printf("║  Version: %-42s ║\n", cfg.Version)
	fmt.Println("╠══════════════════════════════════════════════════════╣")
	fmt.Printf("║  Server:  %-42s ║\n", addr)
	fmt.Printf("║  Health:  %-42s ║\n", addr+"/health")
	fmt.Printf("║  Models:  %-42s ║\n", addr+"/v1/models")
	fmt.Println("╚══════════════════════════════════════════════════════╝")
	fmt.Println()
}

// startWithGracefulShutdown starts the HTTP server and handles SIGINT/SIGTERM
// for graceful shutdown. It waits for in-flight requests to complete within
// the shutdown timeout.
func startWithGracefulShutdown(srv *server.Server, cfg *config.Config) error {
	// Create a context that is cancelled on SIGINT or SIGTERM.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	addr := fmt.Sprintf("%s:%d", cfg.Host, cfg.Port)

	// Start the server in a goroutine.
	errCh := make(chan error, 1)
	go func() {
		if err := srv.Start(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
		close(errCh)
	}()

	// Give the server a moment to bind, then verify it's reachable.
	// This catches "address already in use" and similar errors early.
	select {
	case err := <-errCh:
		if err != nil {
			return fmt.Errorf("server failed to start on %s: %w", addr, err)
		}
	case <-time.After(250 * time.Millisecond):
		// Server goroutine hasn't errored — verify with a health check.
		healthURL := fmt.Sprintf("http://127.0.0.1:%d/health", cfg.Port)
		healthResp, err := http.Get(healthURL)
		if err != nil {
			log.Warn().Err(err).Str("url", healthURL).Msg("Server started but health check failed — verify the listening address")
		} else {
			healthResp.Body.Close()
			log.Info().
				Str("addr", addr).
				Int("port", cfg.Port).
				Str("anthropic_base_url", fmt.Sprintf("http://localhost:%d", cfg.Port)).
				Str("openai_base_url", fmt.Sprintf("http://localhost:%d/v1", cfg.Port)).
				Msg("Server listening and healthy")
		}
	}

	// Wait for shutdown signal or server error.
	select {
	case err := <-errCh:
		if err != nil {
			return fmt.Errorf("server: %w", err)
		}
	case <-ctx.Done():
		log.Info().Msg("Shutdown signal received, draining connections...")

		if err := srv.Shutdown(shutdownTimeout); err != nil {
			log.Error().Err(err).Msg("Shutdown error")
			return fmt.Errorf("shutdown: %w", err)
		}

		log.Info().Msg("Server stopped gracefully")
	}

	return nil
}

// noopAuthManager satisfies auth.AuthManager for ACP mode where credentials
// are managed by kiro-cli, not the gateway.
type noopAuthManager struct{ region string }

func (n *noopAuthManager) GetAccessToken(_ context.Context) (string, error) { return "", nil }
func (n *noopAuthManager) ForceRefresh(_ context.Context) error             { return nil }
func (n *noopAuthManager) AuthType() auth.AuthType                          { return auth.AuthTypeKiroDesktop }
func (n *noopAuthManager) ProfileARN() string                               { return "" }
func (n *noopAuthManager) Fingerprint() string                              { return "acp-noop" }
func (n *noopAuthManager) APIHost() string                                  { return fmt.Sprintf("https://kiro.%s.api.aws", n.region) }
func (n *noopAuthManager) QHost() string                                    { return fmt.Sprintf("https://q.%s.api.aws", n.region) }
