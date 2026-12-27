package parser

import "testing"

func TestParseEventStream_ExtraFrames(t *testing.T) {
	// Nested invalidStateEvent.
	evts, rem := ParseEventStream([]byte(`{"invalidStateEvent":{"reason":"INVALID_MODEL_ID","message":"model missing"}}`))
	if len(rem) != 0 || len(evts) != 1 || evts[0].Type != EventInvalidState || evts[0].InvalidReason != "INVALID_MODEL_ID" || evts[0].InvalidMessage != "model missing" {
		t.Fatalf("unexpected invalidStateEvent parse: evts=%+v rem=%q", evts, rem)
	}

	// Bare {"reason":...} with uppercase code + message matches.
	evts, _ = ParseEventStream([]byte(`{"reason":"CONTENT_LENGTH_EXCEEDS_THRESHOLD","message":"too long"}`))
	if len(evts) != 1 || evts[0].Type != EventInvalidState {
		t.Fatalf("expected EventInvalidState, got %+v", evts)
	}

	// Bare {"reason":...} without uppercase code / message is ignored (no false positive).
	evts, _ = ParseEventStream([]byte(`{"reason":"just a lowercase note"}`))
	if len(evts) != 0 {
		t.Fatalf("expected false-positive guard to skip bare reason, got %+v", evts)
	}

	// supplementaryWebLinks.
	evts, _ = ParseEventStream([]byte(`{"supplementaryWebLinks":[{"url":"https://go.dev","title":"Go","snippet":"docs"}]}`))
	if len(evts) != 1 || evts[0].Type != EventWebLinks || len(evts[0].WebLinks) != 1 || evts[0].WebLinks[0].URL != "https://go.dev" {
		t.Fatalf("unexpected web links parse: %+v", evts)
	}

	// codeReferenceEvent references.
	evts, _ = ParseEventStream([]byte(`{"references":[{"repository":"org/repo","licenseName":"MIT","url":"https://github.com/org/repo"}]}`))
	if len(evts) != 1 || evts[0].Type != EventCodeReference || len(evts[0].CodeReferences) != 1 || evts[0].CodeReferences[0].LicenseName != "MIT" {
		t.Fatalf("unexpected code reference parse: %+v", evts)
	}

	// Unrelated {"references":...} objects without repository/licenseName/url are ignored.
	evts, _ = ParseEventStream([]byte(`{"references":[{"foo":"bar"}]}`))
	if len(evts) != 0 {
		t.Fatalf("expected unrelated references frame to be skipped, got %+v", evts)
	}
}
