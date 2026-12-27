# opencode-kiro-usage

Shows Kiro account credit usage in OpenCode's sidebar (`sidebar.content`) by calling the gateway's `GET /v1/usage` endpoint. It also registers `/kiro-usage` (and `Ctrl+P` -> **Refresh Kiro usage**) for an on-demand refresh with a toast. Because it runs client-side without invoking the model, checking usage consumes zero Kiro credits.

Requires the default HTTP backend; the ACP backend returns HTTP 501.

Because this is a TUI-only plugin, add it to `~/.config/opencode/cli.json` (OpenCode v2 ignores TUI-only entries in `opencode.json`), with the path to this directory:

```json
{
  "$schema": "https://opencode.ai/v2/cli.json",
  "plugins": [
    {
      "package": "/path/to/go-kiro-gateway/plugins/opencode-kiro-usage",
      "options": { "baseURL": "http://127.0.0.1:8001" }
    }
  ]
}
```

Options:
- `baseURL` — gateway base URL (defaults to `http://127.0.0.1:8000`).
- `apiKey` — overrides `PROXY_API_KEY` from OpenCode's environment.
- `refreshIntervalMs` — background polling interval in milliseconds (defaults to `60000`; set `0` to disable). Clicking the sidebar widget refreshes immediately.

Test with `npm test`.
