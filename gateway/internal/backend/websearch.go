// Package backend — MCP tool calls (web_search, tools/list) through Kiro's MCP endpoint.
package backend

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/google/uuid"
)

// maxSearchQueryRunes is the query length limit of Kiro's web_search tool.
const maxSearchQueryRunes = 200

// SearchResult is one web search hit.
type SearchResult struct {
	Title         string `json:"title"`
	URL           string `json:"url"`
	Snippet       string `json:"snippet"`
	PublishedDate int64  `json:"publishedDate,omitempty"` // Unix milliseconds
}

// MCPTool describes a tool advertised by Kiro's /mcp endpoint.
type MCPTool struct {
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	InputSchema map[string]any `json:"inputSchema,omitempty"`
}

func (b *HTTPBackend) callMCP(ctx context.Context, qHost, profileARN, method string, params any) (json.RawMessage, error) {
	payload := map[string]any{
		"id":      uuid.NewString(),
		"jsonrpc": "2.0",
		"method":  method,
	}
	if params != nil {
		payload["params"] = params
	}
	if profileARN != "" {
		payload["profileArn"] = profileARN
	}

	resp, err := b.kiroClient.RequestWithRetry(ctx, http.MethodPost, qHost+"/mcp", payload, false)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, &HTTPError{StatusCode: resp.StatusCode, Body: string(body)}
	}

	var rpc struct {
		Error  json.RawMessage `json:"error"`
		Result json.RawMessage `json:"result"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&rpc); err != nil {
		return nil, fmt.Errorf("decode mcp %s response: %w", method, err)
	}
	if len(rpc.Error) > 0 && string(rpc.Error) != "null" {
		return nil, fmt.Errorf("mcp %s failed: %s", method, rpc.Error)
	}
	return rpc.Result, nil
}

// ListMCPTools retrieves the tool catalog advertised by Kiro's /mcp endpoint.
func (b *HTTPBackend) ListMCPTools(ctx context.Context, qHost, profileARN string) ([]MCPTool, error) {
	raw, err := b.callMCP(ctx, qHost, profileARN, "tools/list", map[string]any{})
	if err != nil {
		return nil, err
	}
	var out struct {
		Tools []MCPTool `json:"tools"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("decode mcp tools/list result: %w", err)
	}
	if out.Tools == nil {
		out.Tools = []MCPTool{}
	}
	return out.Tools, nil
}

// CallMCPTool invokes a named tool on Kiro's /mcp endpoint and returns the
// concatenated text blocks from the result.
func (b *HTTPBackend) CallMCPTool(ctx context.Context, qHost, profileARN, name string, args map[string]any) (string, error) {
	raw, err := b.callMCP(ctx, qHost, profileARN, "tools/call", map[string]any{
		"name":      name,
		"arguments": args,
	})
	if err != nil {
		return "", err
	}

	var res struct {
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
		IsError bool `json:"isError"`
	}
	if err := json.Unmarshal(raw, &res); err != nil {
		return "", fmt.Errorf("decode %s result: %w", name, err)
	}
	if len(res.Content) == 0 {
		return "", fmt.Errorf("%s returned no content", name)
	}
	parts := make([]string, 0, len(res.Content))
	for _, c := range res.Content {
		parts = append(parts, c.Text)
	}
	text := strings.Join(parts, "\n")
	if res.IsError {
		return "", fmt.Errorf("%s failed: %s", name, text)
	}
	return text, nil
}

// WebSearch runs query with the web_search tool of Kiro's MCP endpoint.
func (b *HTTPBackend) WebSearch(ctx context.Context, qHost, profileARN, query string) ([]SearchResult, error) {
	if runes := []rune(query); len(runes) > maxSearchQueryRunes {
		query = string(runes[:maxSearchQueryRunes])
	}

	text, err := b.CallMCPTool(ctx, qHost, profileARN, "web_search", map[string]any{"query": query})
	if err != nil {
		return nil, err
	}

	// The tool returns its results as a JSON string inside the text block.
	var out struct {
		Results []SearchResult `json:"results"`
	}
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		return nil, fmt.Errorf("decode web search results: %w", err)
	}
	if out.Results == nil {
		return nil, fmt.Errorf("web search returned no results field: %s", text)
	}
	return out.Results, nil
}
