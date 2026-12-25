// Package tokenizer provides approximate token counting for usage reporting.
//
// It uses go-tiktoken with the cl100k_base encoding (GPT-4/ChatGPT), which is
// close enough to Claude's tokenisation for estimation purposes. Anthropic does
// not publish their tokeniser, so a correction factor is applied.
//
// The correction factor CLAUDE_CORRECTION_FACTOR = 1.15 is based on empirical
// observations: Claude tokenises text approximately 15 % more than GPT-4
// (cl100k_base). This is due to differences in BPE vocabularies.
package tokenizer

import (
	"encoding/json"
	"hash/maphash"
	"sync"
	"unicode/utf8"

	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/converter"
	tiktoken "github.com/pkoukk/tiktoken-go"
	"github.com/rs/zerolog/log"
)

// ClaudeCorrectionFactor is the empirical multiplier applied to raw token
// counts to approximate Claude's tokenisation. Claude tokenises text roughly
// 15 % more than GPT-4 (cl100k_base).
const ClaudeCorrectionFactor = 1.15

// encodingName is the tiktoken encoding used for all token counts.
const encodingName = "cl100k_base"

// Chunking and cache bounds:
//   - maxEncodeChunkBytes caps the input length passed to tiktoken-go's
//     EncodeOrdinary so its O(L^2) bytePairMerge cannot blow up on long
//     unbroken runs (base64, CJK, minified JSON, separator lines).
//   - chunkSplitWindow is the trailing window searched for ASCII whitespace
//     before falling back to a UTF-8 rune boundary.
//   - minCacheTextLen avoids caching very short strings where lookup costs
//     nearly as much as encoding.
//   - maxTokenCacheGenSize bounds each generation of the two-generation cache.
const (
	maxEncodeChunkBytes  = 1024
	chunkSplitWindow     = 128
	minCacheTextLen      = 32
	maxTokenCacheGenSize = 4096
)

type tokenCacheKey struct {
	h1     uint64
	h2     uint64
	length int
}

var (
	cacheSeed1 = maphash.MakeSeed()
	cacheSeed2 = maphash.MakeSeed()
	tokenCache tokenCountCache
)

type tokenCountCache struct {
	mu   sync.RWMutex
	curr map[tokenCacheKey]int
	prev map[tokenCacheKey]int
}

func makeTokenCacheKey(text string) tokenCacheKey {
	return tokenCacheKey{
		h1:     maphash.String(cacheSeed1, text),
		h2:     maphash.String(cacheSeed2, text),
		length: len(text),
	}
}

func (c *tokenCountCache) get(k tokenCacheKey) (int, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if n, ok := c.curr[k]; ok {
		return n, true
	}
	if n, ok := c.prev[k]; ok {
		return n, true
	}
	return 0, false
}

func (c *tokenCountCache) set(k tokenCacheKey, count int) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.curr == nil {
		c.curr = make(map[tokenCacheKey]int, 256)
	}
	if len(c.curr) >= maxTokenCacheGenSize {
		c.prev = c.curr
		c.curr = make(map[tokenCacheKey]int, 256)
	}
	c.curr[k] = count
}

// ---------------------------------------------------------------------------
// Lazy-initialised singleton encoding
// ---------------------------------------------------------------------------

var (
	encOnce sync.Once
	enc     *tiktoken.Tiktoken
	encErr  error
)

// getEncoding returns the lazily-initialised cl100k_base encoding.
// If initialisation fails the error is logged once and nil is returned.
func getEncoding() *tiktoken.Tiktoken {
	encOnce.Do(func() {
		enc, encErr = tiktoken.GetEncoding(encodingName)
		if encErr != nil {
			log.Error().Err(encErr).Str("encoding", encodingName).Msg("[Tokenizer] Failed to initialise tiktoken")
		} else {
			log.Info().Str("encoding", encodingName).Msg("[Tokenizer] Initialised tiktoken")
		}
	})
	return enc
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

// encodeOrdinaryChunked tokenizes text using EncodeOrdinary while bounding
// each piece to maxEncodeChunkBytes so tiktoken-go's O(L^2) bytePairMerge
// cannot spike on long unbroken runs. Strings <= maxEncodeChunkBytes are
// encoded in a single exact call.
func encodeOrdinaryChunked(e *tiktoken.Tiktoken, text string) int {
	if len(text) <= maxEncodeChunkBytes {
		return len(e.EncodeOrdinary(text))
	}

	total := 0
	for pos := 0; pos < len(text); {
		end := pos + maxEncodeChunkBytes
		if end >= len(text) {
			end = len(text)
		} else {
			minSplit := end - chunkSplitWindow
			if minSplit < pos {
				minSplit = pos
			}
			split := -1
			for i := end - 1; i >= minSplit; i-- {
				switch text[i] {
				case ' ', '\n', '\r', '\t':
					if i > pos {
						split = i
					} else {
						split = i + 1
					}
				}
				if split != -1 {
					break
				}
			}
			if split != -1 {
				end = split
			} else {
				origEnd := end
				minUTF8 := end - (utf8.UTFMax - 1)
				if minUTF8 < pos {
					minUTF8 = pos
				}
				for end > minUTF8 && !utf8.RuneStart(text[end]) {
					end--
				}
				if !utf8.RuneStart(text[end]) {
					end = origEnd
				}
			}
		}

		total += len(e.EncodeOrdinary(text[pos:end]))
		pos = end
	}
	return total
}

// CountTokens returns the approximate number of tokens in text using the
// cl100k_base encoding. If the encoding is unavailable a rough character-
// based estimate is returned instead (~4 chars per token).
func CountTokens(text string) int {
	if text == "" {
		return 0
	}

	e := getEncoding()
	if e == nil {
		// Fallback: ~4 characters per token for English.
		return len(text)/4 + 1
	}

	if len(text) >= minCacheTextLen {
		key := makeTokenCacheKey(text)
		if n, ok := tokenCache.get(key); ok {
			return n
		}
		n := encodeOrdinaryChunked(e, text)
		tokenCache.set(key, n)
		return n
	}

	return encodeOrdinaryChunked(e, text)
}

// ApplyClaudeCorrectionFactor multiplies rawTokens by the Claude correction
// factor (1.15) and returns the result as an integer.
func ApplyClaudeCorrectionFactor(rawTokens int) int {
	return int(float64(rawTokens) * ClaudeCorrectionFactor)
}

// CalculatePromptTokens derives prompt tokens from the context usage
// percentage reported by the Kiro API.
//
//	totalTokens = maxInputTokens * contextUsagePercentage
//	promptTokens = totalTokens - completionTokens
//
// If the result would be negative, 0 is returned.
func CalculatePromptTokens(completionTokens int, contextUsagePercentage float64, maxInputTokens int) int {
	if contextUsagePercentage <= 0 || maxInputTokens <= 0 {
		return 0
	}

	totalTokens := int(float64(maxInputTokens) * contextUsagePercentage)
	promptTokens := totalTokens - completionTokens
	if promptTokens < 0 {
		return 0
	}
	return promptTokens
}

// EstimatePromptTokensFromMessages estimates prompt tokens by counting
// tokens in the original request messages and tool definitions. This is the
// fallback used when context usage percentage is not available from the API.
func EstimatePromptTokensFromMessages(messages []converter.UnifiedMessage, tools []converter.UnifiedTool) int {
	return CountMessageTokens(messages) + CountToolsTokens(tools)
}

// CountSingleMessageRawTokens counts the approximate raw (pre-correction)
// tokens in a single unified message, including its per-message role and
// delimiter overhead.
func CountSingleMessageRawTokens(msg converter.UnifiedMessage) int {
	// ~4 tokens per message for role and delimiters.
	total := 4

	// Role token (short string, no correction).
	total += CountTokens(msg.Role)

	// Content tokens.
	total += CountTokens(msg.Content)

	// Tool calls.
	for _, tc := range msg.ToolCalls {
		total += 4 // service tokens per tool call
		if funcMap, ok := tc["function"].(map[string]any); ok {
			if name, ok := funcMap["name"].(string); ok {
				total += CountTokens(name)
			}
			if args := funcMap["arguments"]; args != nil {
				switch v := args.(type) {
				case string:
					total += CountTokens(v)
				default:
					if b, err := json.Marshal(v); err == nil {
						total += CountTokens(string(b))
					}
				}
			}
		}
	}

	// Tool results.
	for _, tr := range msg.ToolResults {
		if id, ok := tr["tool_use_id"].(string); ok {
			total += CountTokens(id)
		}
		if content := tr["content"]; content != nil {
			switch v := content.(type) {
			case string:
				total += CountTokens(v)
			default:
				if b, err := json.Marshal(v); err == nil {
					total += CountTokens(string(b))
				}
			}
		}
	}

	// Images: ~100 tokens each (average estimate).
	total += len(msg.Images) * 100

	return total
}

// CountMessageTokens counts the approximate number of tokens in a slice of
// unified messages. It accounts for per-message overhead (role, delimiters)
// and applies the Claude correction factor to the total.
func CountMessageTokens(messages []converter.UnifiedMessage) int {
	if len(messages) == 0 {
		return 0
	}

	total := 0
	for _, msg := range messages {
		total += CountSingleMessageRawTokens(msg)
	}

	// Final service tokens.
	total += 3

	return ApplyClaudeCorrectionFactor(total)
}

// CountToolsTokens counts the approximate number of tokens in a slice of
// unified tool definitions. It accounts for per-tool overhead and applies
// the Claude correction factor to the total.
func CountToolsTokens(tools []converter.UnifiedTool) int {
	if len(tools) == 0 {
		return 0
	}

	total := 0

	for _, tool := range tools {
		// ~4 service tokens per tool definition.
		total += 4

		total += CountTokens(tool.Name)
		total += CountTokens(tool.Description)

		// Parameters (JSON schema).
		if len(tool.InputSchema) > 0 {
			schemaBytes, err := json.Marshal(tool.InputSchema)
			if err == nil {
				total += CountTokens(string(schemaBytes))
			}
		}
	}

	return ApplyClaudeCorrectionFactor(total)
}
