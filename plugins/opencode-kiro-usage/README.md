# opencode-kiro-usage

Adds a `/kiro-usage` slash command (and `Ctrl+P` palette command) to OpenCode's TUI that calls the gateway's `GET /v1/usage` endpoint and shows remaining Kiro credits in a toast notification. Because it runs client-side without invoking the model, checking usage consumes zero Kiro credits.

Requires the default HTTP backend; the ACP backend returns HTTP 501.

Add to `opencode.json`, with the path to this directory:

```json
{
  "plugins": [
    {
      "package": "/path/to/go-kiro-gateway/plugins/opencode-kiro-usage",
      "options": { "baseURL": "http://127.0.0.1:8001" }
    }
  ]
}
```

The plugin sends `PROXY_API_KEY` from OpenCode's environment. Set the `apiKey` option to override it. `baseURL` defaults to `http://127.0.0.1:8000`, the gateway's default port.

Test with `npm test`.
