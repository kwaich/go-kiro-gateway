# Go Kiro Gateway

Go Kiro Gateway translates OpenAI and Anthropic API requests to the upstream Kiro API through an HTTP backend or a local `kiro-cli` ACP backend. It builds as a single static binary without CGO.

## Commands

The Go module lives in `gateway/`, not the repository root. Run all Go and `make` commands from `gateway/`.

```bash
# Run from gateway/
make build
make test
make lint
go mod tidy

# Run a single test from gateway/
go test -race -run TestName ./internal/server

# Check the Pi and OMP models plugin with Node 22.19.0 or newer
cd plugins/go-kiro-gateway-models && npm ci && npm run check

# Test the OpenCode web search plugin
cd plugins/opencode-kiro-websearch && node --test index.test.ts

# Test the OpenCode usage plugin
cd plugins/opencode-kiro-usage && node --test usage.test.ts

# Regenerate .claude/agents/*.md from .agents/personas/*.md
./.agents/sync-agents.sh
```

`make test` runs `go test -race -count=1 ./...` and `make lint` runs `go vet ./...`.

## Architecture

The gateway uses a shared core with thin API format adapters. Read `docs/ARCHITECTURE.md` for design rationale and `CONTRIBUTING.md` for pull request expectations.

- `gateway/cmd/gateway/main.go` owns startup configuration loading, model discovery, dependency wiring, and graceful shutdown.
- `gateway/internal/server/` builds the `chi` router with CORS, auth, a 32 MiB body limit, and debug middleware. It serves `/v1/models`, `/v1/chat/completions`, `/v1/responses`, `/v1/web_search`, and `/v1/messages`, plus payload size recovery.
- `gateway/internal/converter/` builds Kiro payloads from `UnifiedMessage` in `core.go`, manages input-token budgets in `budget.go`, and adapts formats in `openai.go`, `anthropic.go`, and `responses.go`.
- `gateway/internal/streaming/` parses `KiroEvent` streams with first-token retries in `core.go`, formats SSE responses in `openai.go`, `anthropic.go`, and `responses.go`, and collects non-streaming responses in `collect.go`.
- `gateway/internal/backend/` defines the `Backend` interface and implements `HTTPBackend` for the Kiro HTTP API and `ACPBackend` for `kiro-cli` over JSON-RPC stdio.
- `gateway/internal/` also contains `auth`, `cache`, `client`, `config`, `debug`, `errors`, `logging`, `middleware`, `models`, `parser`, `resolver`, `thinking`, `tokenizer`, and `truncation`.
- `plugins/` holds the TypeScript plugins `go-kiro-gateway-models`, `opencode-kiro-websearch`, and `opencode-kiro-usage`.

## Conventions and gotchas

- Keep builds pure Go with `CGO_ENABLED=0`. SQLite uses `modernc.org/sqlite`, so do not add CGO dependencies.
- Avoid global mutable state. Put interfaces at I/O boundaries, wire dependencies in `gateway/cmd/gateway/main.go`, and pass `context.Context` through handlers, HTTP calls, and token refreshes.
- Use `zerolog` from `github.com/rs/zerolog/log` for production logs. Do not use `fmt.Println` or the standard `log` package.
- Terminate streaming error paths cleanly so clients do not see abrupt disconnects. Emit `[DONE]` for OpenAI streams and `message_stop` for Anthropic streams.
- Run `gofmt`, `go vet ./...`, `go test -race ./...`, and `go mod tidy` in `gateway/` before finishing Go changes. CI fails if `go mod tidy` changes `go.mod` or `go.sum`.
- Keep root and `gateway/` copies of `docker-compose.yml` and `.env.example` in sync. The root `Dockerfile` is the single canonical Dockerfile (used with repo-root build context by both Compose files and `gateway/Makefile`).
- Do not edit `.claude/agents/*.md` directly. Edit `.agents/personas/*.md` and run `./.agents/sync-agents.sh`. `AGENTS.md` is a symlink to `CLAUDE.md`.
- Use Conventional Commits with prefixes such as `feat:`, `fix:`, `docs:`, `chore:`, and `perf:`. Name branches with `feat/`, `fix/`, `docs/`, or `chore/`.

## Workflow

For non-trivial features, refactors, or bug fixes with design impact, recommend `/spec` before writing code. If the user declines and asks to proceed directly, proceed without asking again.

The repository skill chain runs `/spec` to write `specs/{feature}/requirements.md`, `design.md`, and `tasks.md`. Next, `/dev` implements tasks and marks checkboxes. Last, `/code-review` reviews the diff against the spec. Read `AI_SDLC.md` and `.claude/skills/` for the full rules.
