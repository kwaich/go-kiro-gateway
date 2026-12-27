package streaming

import (
	"context"
	"strings"
	"testing"

	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/parser"
)

func TestParseKiroStream_InvalidStateBecomesError(t *testing.T) {
	input := `{"invalidStateEvent":{"reason":"BAD_STATE","message":"conversation broken"}}`
	events := ParseKiroStream(context.Background(), strings.NewReader(input), StreamOptions{})
	var gotErr error
	for evt := range events {
		if evt.Type == EventTypeError {
			gotErr = evt.Error
		}
	}
	if gotErr == nil || !strings.Contains(gotErr.Error(), "BAD_STATE") {
		t.Fatalf("expected error containing BAD_STATE, got %v", gotErr)
	}
}

func TestBuildResponsesResponse_IncludesWebLinkAnnotations(t *testing.T) {
	resp := BuildResponsesResponse(&CollectedResponse{
		Content: "See Go docs.",
		WebLinks: []parser.WebLink{
			{URL: "https://go.dev/doc", Title: "Go Docs"},
		},
	}, ResponsesNonStreamOptions{Model: "claude-sonnet-5.5"})

	if len(resp.Output) != 1 || len(resp.Output[0].Content) != 1 {
		t.Fatalf("unexpected output: %+v", resp.Output)
	}
	anns := resp.Output[0].Content[0].Annotations
	if len(anns) != 1 {
		t.Fatalf("expected 1 annotation, got %+v", anns)
	}
	ann, ok := anns[0].(map[string]any)
	if !ok || ann["type"] != "url_citation" || ann["url"] != "https://go.dev/doc" || ann["title"] != "Go Docs" {
		t.Fatalf("unexpected annotation: %+v", anns[0])
	}
}
