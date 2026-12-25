# opencode-kiro-websearch

Makes OpenCode's `websearch` tool use Kiro web search, through the gateway's `POST /v1/web_search` route. It needs the default HTTP backend; the ACP backend returns 501.

Add to `opencode.json`, with the path to this directory:

```json
{
  "plugins": [
    {
      "package": "/path/to/go-kiro-gateway/plugins/opencode-kiro-websearch",
      "options": { "baseURL": "http://127.0.0.1:8001", "fallback": "tavily" }
    }
  ],
  "websearch": { "provider": "kiro" }
}
```

The plugin sends `PROXY_API_KEY` from OpenCode's environment. Set the `apiKey` option to override it. `baseURL` defaults to `http://127.0.0.1:8000`, the gateway's default port.

Set `fallback` to another OpenCode search provider ID to use it when a Kiro search fails. That provider must already be connected. Without `fallback`, the Kiro error is returned. The plugin gives up on Kiro after 20 seconds. OpenCode records fallback results under the `kiro` provider.

Kiro accepts queries up to 200 characters, so the gateway cuts longer ones.

Test with `npm test`.
