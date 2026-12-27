// Package cache provides thread-safe model metadata storage for Kiro Gateway.
//
// The ModelCache stores model information fetched from the Kiro
// ListAvailableModels API. It supports configurable TTL for staleness
// detection, hidden model injection, and per-model maxInputTokens
// lookups used for context usage percentage calculations.
//
// All read operations use sync.RWMutex.RLock for concurrent access,
// and write operations use sync.RWMutex.Lock for exclusive access.
package cache

import (
	"sync"
	"time"

	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/models"
)

// DefaultTTL is the default cache time-to-live (1 hour).
const DefaultTTL = time.Hour

// defaultMaxInputTokens is the fallback value when a model does not
// specify maxInputTokens. Matches the config default of 200000.
const defaultMaxInputTokens = 200000

// ModelCache defines the interface for model metadata storage.
// Implementations must be safe for concurrent use by multiple goroutines.
type ModelCache interface {
	// Update replaces the cache with new model data.
	Update(models []models.ModelInfo)

	// Get returns model info by ID, or nil if not found.
	Get(modelID string) *models.ModelInfo

	// IsValidModel checks if a model exists in the cache.
	IsValidModel(modelID string) bool

	// GetMaxInputTokens returns max input tokens for a model.
	// Returns the default (200000) when the model is not found or
	// has no maxInputTokens set.
	GetMaxInputTokens(modelID string) int

	// GetAllModelIDs returns all cached model IDs.
	GetAllModelIDs() []string

	// AddHiddenModel adds a hidden model to the cache. Hidden models
	// are not returned by the Kiro ListAvailableModels API but are
	// still functional. displayName is the model ID exposed to clients,
	// internalID is the Kiro-internal identifier.
	AddHiddenModel(displayName, internalID string)

	// IsStale reports whether cached model metadata is older than TTL.
	IsStale() bool

	// MarkAdditionalFieldsUnsupported records that a model rejected
	// additionalModelRequestFields with HTTP 400.
	MarkAdditionalFieldsUnsupported(modelID string)

	// SupportsAdditionalFields reports whether additionalModelRequestFields
	// should be sent for modelID. Defaults to true.
	SupportsAdditionalFields(modelID string) bool
}

// modelInfoCache is the concrete implementation of ModelCache.
type modelInfoCache struct {
	mu                          sync.RWMutex
	models                      map[string]models.ModelInfo
	aliases                     map[string]string // internalID -> displayName for hidden models
	hiddenModels                map[string]string // displayName -> internalID for re-application on Update
	unsupportedAdditionalFields map[string]bool
	lastUpdate                  time.Time
	ttl                         time.Duration
	defaultMaxInputTokens       int
}

// New creates a new ModelCache with the given TTL. If ttl is zero,
// DefaultTTL (1 hour) is used.
func New(ttl time.Duration) ModelCache {
	return NewWithDefault(ttl, defaultMaxInputTokens)
}

// NewWithDefault creates a new ModelCache with the given TTL and fallback
// maxInputTokens value for unknown or zero-limit models. If defaultMax <= 0,
// defaultMaxInputTokens (200000) is used.
func NewWithDefault(ttl time.Duration, defaultMax int) ModelCache {
	if ttl == 0 {
		ttl = DefaultTTL
	}
	if defaultMax <= 0 {
		defaultMax = defaultMaxInputTokens
	}
	return &modelInfoCache{
		models:                      make(map[string]models.ModelInfo),
		aliases:                     make(map[string]string),
		hiddenModels:                make(map[string]string),
		unsupportedAdditionalFields: make(map[string]bool),
		ttl:                         ttl,
		defaultMaxInputTokens:       defaultMax,
	}
}

// Update replaces all cached models with the provided slice and re-applies
// configured hidden models that are absent from modelList. It records the
// current time as the last update timestamp.
func (c *modelInfoCache) Update(modelList []models.ModelInfo) {
	c.mu.Lock()
	defer c.mu.Unlock()

	newModels := make(map[string]models.ModelInfo, len(modelList)+len(c.hiddenModels))
	for _, m := range modelList {
		newModels[m.ModelID] = m
	}
	for displayName := range c.hiddenModels {
		if _, exists := newModels[displayName]; !exists {
			newModels[displayName] = models.ModelInfo{
				ModelID:        displayName,
				MaxInputTokens: c.defaultMaxInputTokens,
				DisplayName:    displayName,
			}
		}
	}
	c.models = newModels
	c.lastUpdate = time.Now()
}

// Get returns a pointer to the ModelInfo for the given ID, or nil if
// the model is not in the cache. The returned pointer is to a copy,
// so callers cannot mutate cache state.
func (c *modelInfoCache) Get(modelID string) *models.ModelInfo {
	c.mu.RLock()
	defer c.mu.RUnlock()

	m, ok := c.models[modelID]
	if !ok {
		if displayName, aliased := c.aliases[modelID]; aliased {
			m, ok = c.models[displayName]
		}
		if !ok {
			return nil
		}
	}
	// Return a copy so callers cannot mutate cache contents.
	copy := m
	return &copy
}

// IsValidModel reports whether the given model ID exists in the cache.
func (c *modelInfoCache) IsValidModel(modelID string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	_, ok := c.models[modelID]
	return ok
}

// GetMaxInputTokens returns the maxInputTokens value for the given model.
// If the model is not found or its MaxInputTokens is zero, the configured
// default value is returned.
func (c *modelInfoCache) GetMaxInputTokens(modelID string) int {
	c.mu.RLock()
	defer c.mu.RUnlock()

	m, ok := c.models[modelID]
	if !ok {
		if displayName, aliased := c.aliases[modelID]; aliased {
			m, ok = c.models[displayName]
		}
	}
	if !ok || m.MaxInputTokens <= 0 {
		return c.defaultMaxInputTokens
	}
	return m.MaxInputTokens
}

// GetAllModelIDs returns a slice of all model IDs currently in the cache.
// The order is non-deterministic.
func (c *modelInfoCache) GetAllModelIDs() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	ids := make([]string, 0, len(c.models))
	for id := range c.models {
		ids = append(ids, id)
	}
	return ids
}

// AddHiddenModel inserts a hidden model into the cache under displayName, and
// records an alias from internalID to displayName (when non-empty and distinct)
// so lookups by internalID succeed without leaking internalID into
// GetAllModelIDs. Existing entries are not overwritten.
func (c *modelInfoCache) AddHiddenModel(displayName, internalID string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.hiddenModels[displayName] = internalID
	if _, exists := c.models[displayName]; !exists {
		c.models[displayName] = models.ModelInfo{
			ModelID:        displayName,
			MaxInputTokens: c.defaultMaxInputTokens,
			DisplayName:    displayName,
		}
	}
	if internalID != "" && internalID != displayName {
		if _, exists := c.aliases[internalID]; !exists {
			c.aliases[internalID] = displayName
		}
	}
}

// MarkAdditionalFieldsUnsupported marks modelID (and any resolved hidden-model
// alias) as rejecting additionalModelRequestFields.
func (c *modelInfoCache) MarkAdditionalFieldsUnsupported(modelID string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.unsupportedAdditionalFields[modelID] = true
	if displayName, aliased := c.aliases[modelID]; aliased {
		c.unsupportedAdditionalFields[displayName] = true
	}
	if internalID, ok := c.hiddenModels[modelID]; ok && internalID != "" {
		c.unsupportedAdditionalFields[internalID] = true
	}
}

// SupportsAdditionalFields reports whether modelID accepts
// additionalModelRequestFields. Defaults to true.
func (c *modelInfoCache) SupportsAdditionalFields(modelID string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.unsupportedAdditionalFields[modelID] {
		return false
	}
	if displayName, aliased := c.aliases[modelID]; aliased && c.unsupportedAdditionalFields[displayName] {
		return false
	}
	if internalID, ok := c.hiddenModels[modelID]; ok && internalID != "" && c.unsupportedAdditionalFields[internalID] {
		return false
	}
	return true
}

// IsStale reports whether the cache data is older than the configured TTL,
// or has never been updated.
func (c *modelInfoCache) IsStale() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.lastUpdate.IsZero() {
		return true
	}
	return time.Since(c.lastUpdate) > c.ttl
}

// LastUpdate returns the time of the most recent Update call. Returns
// the zero time if the cache has never been updated.
func (c *modelInfoCache) LastUpdate() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.lastUpdate
}

// Size returns the number of models in the cache.
func (c *modelInfoCache) Size() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.models)
}
