package backend

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
)

type searchClient struct {
	status  int
	body    string
	url     string
	payload map[string]any
}

func (c *searchClient) RequestWithRetry(_ context.Context, _, url string, payload any, _ bool) (*http.Response, error) {
	c.url = url
	c.payload, _ = payload.(map[string]any)
	return &http.Response{StatusCode: c.status, Body: io.NopCloser(strings.NewReader(c.body))}, nil
}

func TestWebSearch_ReturnsResults(t *testing.T) {
	client := &searchClient{status: 200, body: `{"error":null,"id":"1","jsonrpc":"2.0","result":{"content":[{"type":"text","text":"{\"results\":[{\"title\":\"T\",\"url\":\"https://e.com\",\"snippet\":\"S\",\"publishedDate\":1787097600000}]}"}],"isError":false}}`}

	got, err := NewHTTPBackend(client).WebSearch(context.Background(), "https://q.test", "arn:test", strings.Repeat("é", 250))
	if err != nil {
		t.Fatal(err)
	}

	want := SearchResult{Title: "T", URL: "https://e.com", Snippet: "S", PublishedDate: 1787097600000}
	if len(got) != 1 || got[0] != want {
		t.Fatalf("results = %+v, want [%+v]", got, want)
	}
	if client.url != "https://q.test/mcp" {
		t.Errorf("url = %q", client.url)
	}
	if client.payload["profileArn"] != "arn:test" {
		t.Errorf("profileArn = %v", client.payload["profileArn"])
	}
	params := client.payload["params"].(map[string]any)
	if params["name"] != "web_search" {
		t.Errorf("tool = %v", params["name"])
	}
	query := params["arguments"].(map[string]any)["query"].(string)
	if query != strings.Repeat("é", 200) {
		t.Errorf("query not cut to 200 characters: %d bytes", len(query))
	}
}

func TestWebSearch_Errors(t *testing.T) {
	for name, tc := range map[string]struct {
		status int
		body   string
	}{
		"http status": {400, `{"message":"nope"}`},
		"rpc error":   {200, `{"error":{"code":-1,"message":"nope"}}`},
		"tool error":  {200, `{"result":{"content":[{"type":"text","text":"nope"}],"isError":true}}`},
		"no content":  {200, `{"result":{"content":[]}}`},
		"no results":  {200, `{"result":{"content":[{"type":"text","text":"{\"message\":\"nope\"}"}]}}`},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := NewHTTPBackend(&searchClient{status: tc.status, body: tc.body}).WebSearch(context.Background(), "https://q.test", "", "go")
			if err == nil {
				t.Fatal("expected an error")
			}
			var httpErr *HTTPError
			if tc.status != 200 && (!errors.As(err, &httpErr) || httpErr.StatusCode != tc.status) {
				t.Errorf("err = %v, want HTTPError %d", err, tc.status)
			}
		})
	}
}

func TestWebSearch_EmptyResultsIsNotAnError(t *testing.T) {
	client := &searchClient{status: 200, body: `{"result":{"content":[{"type":"text","text":"{\"results\":[]}"}]}}`}

	got, err := NewHTTPBackend(client).WebSearch(context.Background(), "https://q.test", "", "go")
	if err != nil || len(got) != 0 {
		t.Fatalf("got %+v, %v; want no results and no error", got, err)
	}
}

func TestListMCPTools_ReturnsTools(t *testing.T) {
	client := &searchClient{
		status: 200,
		body:   `{"jsonrpc":"2.0","id":"1","result":{"tools":[{"name":"web_search","description":"Search"}]}}`,
	}
	got, err := NewHTTPBackend(client).ListMCPTools(context.Background(), "https://q.test", "arn:test")
	if err != nil {
		t.Fatal(err)
	}
	if client.payload["method"] != "tools/list" {
		t.Errorf("method = %v, want tools/list", client.payload["method"])
	}
	if len(got) != 1 || got[0].Name != "web_search" {
		t.Fatalf("unexpected tools: %+v", got)
	}
}

func TestCallMCPTool_InvokesNamedTool(t *testing.T) {
	client := &searchClient{
		status: 200,
		body:   `{"jsonrpc":"2.0","id":"1","result":{"content":[{"type":"text","text":"tool output"}],"isError":false}}`,
	}
	got, err := NewHTTPBackend(client).CallMCPTool(context.Background(), "https://q.test", "", "custom_tool", map[string]any{"q": "hello"})
	if err != nil {
		t.Fatal(err)
	}
	if got != "tool output" {
		t.Fatalf("output = %q, want %q", got, "tool output")
	}
	params := client.payload["params"].(map[string]any)
	if params["name"] != "custom_tool" {
		t.Errorf("tool = %v, want custom_tool", params["name"])
	}
	args := params["arguments"].(map[string]any)
	if args["q"] != "hello" {
		t.Errorf("unexpected args: %+v", args)
	}
}
