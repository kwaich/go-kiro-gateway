# Changelog

All notable changes to go-kiro-gateway are documented here.

Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Versions follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

### Added
- Native extended thinking and effort via top-level `additionalModelRequestFields`: accepts OpenAI `reasoning_effort`, Anthropic `output_config.effort`, `thinking.type: "adaptive"`, and effort derived from `thinking.budget_tokens` (`thinking.type: "disabled"` suppresses defaults)
- `KIRO_DEFAULT_EFFORT` configuration option (`low`, `medium`, `high`, `xhigh`, `max`) to apply a default native effort when clients omit one
- `POST /v1/web_search`, which searches with Kiro web search (HTTP backend only)
- `GET /v1/usage` and `GET /v1/mcp/tools` backed by Kiro's `/getUsageLimits` and `/mcp` endpoints (HTTP backend only; return HTTP 501 on ACP)
- `POST /v1/messages/count_tokens` for local Anthropic input token estimation without calling Kiro
- Transparent bounded server-side web search loop (up to 3 rounds) for Anthropic `web_search*` and OpenAI Responses `web_search*` tool definitions
- Extended `/v1/models` metadata (`display_name`, `description`, `rate_multiplier`, `rate_unit`, `prompt_caching`) and background refresh when `MODEL_CACHE_TTL` expires, preserving hidden models
- `tool_choice` support (`none`, `auto`, `required`/`any`, specific tool), Anthropic/OpenAI `is_error` tool status propagation to Kiro `status: "error"`, deterministic `conversationId` derivation, opt-in `KIRO_PROMPT_CACHING`, and configurable `KIRO_AGENT_MODE`
- Event stream parsing for `invalidStateEvent` (surfaced as errors), `supplementaryWebLinks` (emitted as Responses `url_citation` annotations), and `references` (`codeReferenceEvent`)
- Model-aware HTTP 400 fallback that retries and caches models rejecting `additionalModelRequestFields`
- ACP backend parity: `agent_thought_chunk`, `usage_update` and `_kiro.dev/metadata`, tool call `rawInput`, vision image blocks, multi-turn history formatting, dynamic model discovery from `session/new`, and `session/set_config_option` with fallback to `/model`
- OpenCode plugin `plugins/opencode-kiro-websearch` that makes OpenCode's `websearch` tool use that route
- OpenCode TUI plugin `plugins/opencode-kiro-usage` that displays Kiro credit quota in the sidebar (`sidebar.content`) and registers `/kiro-usage` via `GET /v1/usage` (zero LLM credits)
- 32 MiB inbound request body limit (returning HTTP 413 when exceeded), enforced ahead of debug middleware

### Changed
- Protect all `/v1/*` routes by default with Bearer auth, fail closed when `PROXY_API_KEY` is empty, use constant-time key comparison, and trim `x-api-key` whitespace
- Use `EncodeOrdinary` with UTF-8-safe chunking and a bounded token count cache; precompute per-message costs for O(N) history trimming and skip disabled debug body buffering
- Reuse a dedicated streaming HTTP transport, marshal retry payloads once, cap error drain reads at 4 KiB, bound `truncation.State` caches (1024 entries each), and release request buffers early
- Update `README.md` (fixes broken anchors, ACP details, HTTP 501 for disabled `/v1/responses`, Claude Code JSON example, plugins, native thinking/effort, and env var docs) and sync root and `gateway/` `.env.example` files (fixing `FAKE_REASONING` default and adding missing options)

### Fixed
- Send current `KiroIDE` version headers so upstream requests are not rejected as unsupported
- Preserve HTTP/2 on the streaming transport (`ForceAttemptHTTP2: true`)
- Surface `CONTENT_FILTERED` refusals as errors instead of empty HTTP 200 responses
- Parse `{"name", "stop": true}` frames as tool stops instead of duplicate tool starts
- Preserve full `Write` tool inputs in Kiro conversation history instead of replacing file content with a synthetic `File written` message
- Stream tool-call arguments incrementally in bounded SSE deltas for both OpenAI and Anthropic clients, including large file writes
- Treat tool-call activity as the first streamed token so long-running writes do not trigger a false first-token timeout
- Fix token accounting, input-token budgeting (`min(ratio * maxInputTokens, maxInputTokens - reserveTokens)`), hidden model cache alias lookups, and auth token lifecycle/region validation (including deduplicating concurrent 401/403 refreshes)
- Guard HTTP and ACP backend event sends on `ctx.Done()`, delete ACP notification channels before bounded `sessionCancel`, and fix the `ctx.Done`/`promptDone` select race

---

## [2.0.0] - 2025-05-28

### Added
- OpenAI-compatible `/v1/chat/completions` endpoint
- Anthropic-compatible `/v1/messages` endpoint
- Full SSE streaming support
- Tool / function calling support
- Vision (image) support
- Extended thinking / reasoning support
- Four credential modes: JSON credentials file, environment variables, AWS SSO cache, kiro-cli SQLite database
- Automatic token refresh before expiration
- Smart model name normalization (handles `-`, `.`, and versioned suffixes)
- Payload size management — auto-compacts Write tool history and caps oversized tool results
- Retry logic with backoff on 403, 429, and 5xx responses
- HTTP/SOCKS5 proxy support via `PROXY_URL`
- Docker image published to GitHub Container Registry (`ghcr.io/chasedputnam/go-kiro-gateway`)
- Multi-platform Docker builds: `linux/amd64`, `linux/arm64`
- Cross-compiled release binaries: Linux, macOS (Intel + Apple Silicon), Windows
- Debug logging modes: `errors`, `full`, `full-pretty`
- `DEBUG_SAVE_FILES=true` to persist request/response payloads to `debug_logs/`
- Dependabot for Go modules and Docker base image updates
- GitHub Actions: release workflow, Docker build/push workflow, CI lint+test workflow

### Models supported at launch
- Claude Opus 4.x
- Claude Sonnet 4.x
- Claude Haiku 4.x
- DeepSeek v3.2
- MiniMax M2.1
- Qwen3-Coder-Next

---

[Unreleased]: https://github.com/chasedputnam/go-kiro-gateway/compare/HEAD...HEAD
[2.0.0]: https://github.com/chasedputnam/go-kiro-gateway/releases/tag/v2.0.0
