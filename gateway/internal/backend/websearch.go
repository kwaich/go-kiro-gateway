// Package backend — web search through Kiro's MCP endpoint.
package backend

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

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

// WebSearch runs query with the web_search tool of Kiro's MCP endpoint.
func (b *HTTPBackend) WebSearch(ctx context.Context, qHost, profileARN, query string) ([]SearchResult, error) {
	if runes := []rune(query); len(runes) > maxSearchQueryRunes {
		query = string(runes[:maxSearchQueryRunes])
	}

	payload := map[string]any{
		"id":      uuid.NewString(),
		"jsonrpc": "2.0",
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "web_search",
			"arguments": map[string]any{"query": query},
		},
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
		Result struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
			IsError bool `json:"isError"`
		} `json:"result"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&rpc); err != nil {
		return nil, fmt.Errorf("decode web search response: %w", err)
	}
	if len(rpc.Error) > 0 && string(rpc.Error) != "null" {
		return nil, fmt.Errorf("web search failed: %s", rpc.Error)
	}
	if len(rpc.Result.Content) == 0 {
		return nil, errors.New("web search returned no content")
	}
	text := rpc.Result.Content[0].Text
	if rpc.Result.IsError {
		return nil, fmt.Errorf("web search failed: %s", text)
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
