// Package parser provides parsers for Kiro API response formats.
//
// This file implements the AWS event stream parser that extracts
// structured events from Kiro's binary response format. The Kiro API
// returns responses as a stream of bytes containing embedded JSON
// objects. Each JSON object represents a different event type: content
// (text response data), tool start (tool name and ID), tool input
// (accumulated JSON arguments), tool stop (end of tool call), usage
// (credit consumption), and context usage percentage (for token
// calculation).
//
// The parser scans a byte buffer for known JSON patterns, extracts
// complete JSON objects using brace-matching, and returns a slice of
// typed KiroStreamEvent values. It deduplicates consecutive identical
// content events and detects truncated tool call arguments.
package parser

import (
	"bytes"
	"encoding/json"
)

// Event type constants identify the kind of each parsed event.
const (
	EventContent       = "content"
	EventReasoning     = "reasoning"
	EventToolStart     = "tool_start"
	EventToolInput     = "tool_input"
	EventToolStop      = "tool_stop"
	EventUsage         = "usage"
	EventContextUsage  = "context_usage"
	EventRefusal       = "refusal"
	EventInvalidState  = "invalid_state"
	EventWebLinks      = "web_links"
	EventCodeReference = "code_reference"
)

// WebLink holds one supplementary web link / citation emitted by Kiro.
type WebLink struct {
	URL     string `json:"url"`
	Title   string `json:"title,omitempty"`
	Snippet string `json:"snippet,omitempty"`
}

// CodeReference holds one open-source reference match emitted by Kiro.
type CodeReference struct {
	Repository  string `json:"repository,omitempty"`
	URL         string `json:"url,omitempty"`
	LicenseName string `json:"licenseName,omitempty"`
}

// KiroStreamEvent represents a single parsed event from the Kiro API
// event stream. The Type field indicates which other fields are
// populated:
//
//   - EventContent: Content is set
//   - EventReasoning: Content is set (reasoning delta text)
//   - EventToolStart: ToolName and ToolUseID are set
//   - EventToolInput: ToolInput is set (partial JSON fragment)
//   - EventToolStop: no additional fields
//   - EventUsage: Usage is set
//   - EventContextUsage: ContextUsagePercentage is set
//   - EventRefusal: StopReason, StopCategory, and StopExplanation are set
//   - EventInvalidState: InvalidReason and InvalidMessage are set
//   - EventWebLinks: WebLinks is set
//   - EventCodeReference: CodeReferences is set
type KiroStreamEvent struct {
	Type                   string
	Content                string
	ToolName               string
	ToolUseID              string
	ToolInput              string
	Usage                  *UsageData
	ContextUsagePercentage float64

	// Set for EventRefusal: the upstream stop reason plus the refusal
	// category and explanation.
	StopReason      string
	StopCategory    string
	StopExplanation string

	// Set for EventInvalidState.
	InvalidReason  string
	InvalidMessage string

	// Set for EventWebLinks / EventCodeReference.
	WebLinks       []WebLink
	CodeReferences []CodeReference
}

// UsageData holds credit consumption information from a usage event.
type UsageData struct {
	Credits float64 `json:"credits"`
}

// eventPattern maps a JSON prefix to its event type for scanning.
type eventPattern struct {
	prefix    []byte
	eventType string
}

// knownPatterns lists the JSON prefixes the parser scans for, ordered
// by specificity. The parser finds the earliest match in the buffer
// on each iteration.
var knownPatterns = []eventPattern{
	{[]byte(`{"content":`), EventContent},
	{[]byte(`{"text":`), EventReasoning},
	{[]byte(`{"name":`), EventToolStart},
	{[]byte(`{"input":`), EventToolInput},
	{[]byte(`{"stop":`), EventToolStop},
	{[]byte(`{"usage":`), EventUsage},
	{[]byte(`{"contextUsagePercentage":`), EventContextUsage},
	{[]byte(`{"stopDetails":`), EventRefusal},
	{[]byte(`{"invalidStateEvent":`), EventInvalidState},
	{[]byte(`{"reason":`), EventInvalidState},
	{[]byte(`{"supplementaryWebLinks":`), EventWebLinks},
	{[]byte(`{"references":`), EventCodeReference},
}

// ParseEventStream parses raw bytes from a Kiro API response into a
// slice of structured events. It scans the data for known JSON
// patterns, extracts complete JSON objects, and converts them into
// KiroStreamEvent values.
//
// Consecutive identical content events are deduplicated (only the
// first occurrence is kept). If a JSON object is incomplete at the
// end of the data (straddles a read boundary), the unparsed bytes
// are returned as the second value so the caller can prepend them to
// the next read buffer. The returned remainder aliases data's backing
// array (with cap == len so appending is safe); callers that reuse
// data must copy it before overwriting data.
func ParseEventStream(data []byte) ([]KiroStreamEvent, []byte) {
	var events []KiroStreamEvent
	var lastContent string
	hasLastContent := false

	for {
		// Find the earliest known pattern in the remaining bytes.
		earliestPos := -1
		var earliestType string

		for _, p := range knownPatterns {
			pos := bytes.Index(data, p.prefix)
			if pos != -1 && (earliestPos == -1 || pos < earliestPos) {
				earliestPos = pos
				earliestType = p.eventType
			}
		}

		if earliestPos == -1 {
			break
		}

		// Extract the complete JSON object starting at earliestPos.
		jsonEnd := findMatchingBrace(data, earliestPos)
		if jsonEnd == -1 {
			// Incomplete JSON — return the unparsed remainder to the caller
			// so it can be prepended to the next read buffer. Use a full slice
			// expression so appends by callers cannot overwrite beyond len(data).
			return events, data[earliestPos:len(data):len(data)]
		}

		jsonBytes := data[earliestPos : jsonEnd+1]
		data = data[jsonEnd+1:]

		// Parse the JSON into a generic map.
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(jsonBytes, &raw); err != nil {
			continue
		}

		evt := processRawEvent(raw, earliestType)
		if evt == nil {
			continue
		}

		// Deduplicate consecutive identical content events.
		if evt.Type == EventContent {
			if hasLastContent && evt.Content == lastContent {
				continue
			}
			lastContent = evt.Content
			hasLastContent = true
		}

		events = append(events, *evt)
	}

	return events, nil
}

// IsToolCallTruncated checks whether a tool call argument string
// appears to be truncated. It detects unbalanced braces, unbalanced
// brackets, and unclosed string literals.
//
// This is used to diagnose upstream truncation from the Kiro API,
// where large tool call arguments may be cut off mid-stream.
func IsToolCallTruncated(args string) bool {
	if args == "" || args == "{}" {
		return false
	}

	info := diagnoseJSONTruncation(args)
	return info.IsTruncated
}

// TruncationInfo holds diagnostic information about a potentially
// truncated JSON string.
type TruncationInfo struct {
	IsTruncated bool
	Reason      string
	SizeBytes   int
}

// diagnoseJSONTruncation analyzes a malformed JSON string to determine
// if it was truncated by the upstream API. It checks for unbalanced
// braces, unbalanced brackets, and unclosed string literals.
func diagnoseJSONTruncation(s string) TruncationInfo {
	sizeBytes := len(s)
	stripped := trimSpace(s)

	if stripped == "" {
		return TruncationInfo{IsTruncated: false, Reason: "empty string", SizeBytes: sizeBytes}
	}

	// Count braces and brackets outside of strings.
	openBraces, closeBraces := 0, 0
	openBrackets, closeBrackets := 0, 0
	inString := false
	escapeNext := false

	for i := 0; i < len(stripped); i++ {
		ch := stripped[i]

		if escapeNext {
			escapeNext = false
			continue
		}
		if ch == '\\' && inString {
			escapeNext = true
			continue
		}
		if ch == '"' {
			inString = !inString
			continue
		}
		if !inString {
			switch ch {
			case '{':
				openBraces++
			case '}':
				closeBraces++
			case '[':
				openBrackets++
			case ']':
				closeBrackets++
			}
		}
	}

	// Check for unclosed string literal.
	if inString {
		return TruncationInfo{
			IsTruncated: true,
			Reason:      "unclosed string literal",
			SizeBytes:   sizeBytes,
		}
	}

	// Check for unbalanced braces.
	if openBraces != closeBraces {
		return TruncationInfo{
			IsTruncated: true,
			Reason:      "unbalanced braces",
			SizeBytes:   sizeBytes,
		}
	}

	// Check for unbalanced brackets.
	if openBrackets != closeBrackets {
		return TruncationInfo{
			IsTruncated: true,
			Reason:      "unbalanced brackets",
			SizeBytes:   sizeBytes,
		}
	}

	return TruncationInfo{IsTruncated: false, Reason: "well-formed", SizeBytes: sizeBytes}
}

// processRawEvent converts a parsed JSON map into a KiroStreamEvent
// based on the detected event type. Returns nil if the event should
// be skipped (e.g., followupPrompt content).
func processRawEvent(raw map[string]json.RawMessage, eventType string) *KiroStreamEvent {
	switch eventType {
	case EventContent:
		return processContentEvent(raw)
	case EventReasoning:
		return processReasoningEvent(raw)
	case EventToolStart:
		return processToolStartEvent(raw)
	case EventToolInput:
		return processToolInputEvent(raw)
	case EventToolStop:
		return processToolStopEvent(raw)
	case EventUsage:
		return processUsageEvent(raw)
	case EventContextUsage:
		return processContextUsageEvent(raw)
	case EventRefusal:
		return processRefusalEvent(raw)
	case EventInvalidState:
		return processInvalidStateEvent(raw)
	case EventWebLinks:
		return processWebLinksEvent(raw)
	case EventCodeReference:
		return processCodeReferenceEvent(raw)
	default:
		return nil
	}
}

func isUpperReasonCode(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_') {
			return false
		}
	}
	return true
}

func processInvalidStateEvent(raw map[string]json.RawMessage) *KiroStreamEvent {
	src := raw
	if nested, ok := raw["invalidStateEvent"]; ok {
		var inner map[string]json.RawMessage
		if json.Unmarshal(nested, &inner) != nil {
			return nil
		}
		src = inner
	}
	var reason, msg string
	if v, ok := src["reason"]; ok {
		_ = json.Unmarshal(v, &reason)
	}
	if v, ok := src["message"]; ok {
		_ = json.Unmarshal(v, &msg)
	}
	if _, hasNested := raw["invalidStateEvent"]; !hasNested {
		// Guard bare {"reason": ...} frames against false matches.
		if msg == "" || !isUpperReasonCode(reason) {
			return nil
		}
	}
	if reason == "" && msg == "" {
		return nil
	}
	return &KiroStreamEvent{
		Type:           EventInvalidState,
		InvalidReason:  reason,
		InvalidMessage: msg,
	}
}

func processWebLinksEvent(raw map[string]json.RawMessage) *KiroStreamEvent {
	v, ok := raw["supplementaryWebLinks"]
	if !ok {
		return nil
	}
	var links []WebLink
	if json.Unmarshal(v, &links) != nil || len(links) == 0 {
		return nil
	}
	valid := make([]WebLink, 0, len(links))
	for _, l := range links {
		if l.URL != "" {
			valid = append(valid, l)
		}
	}
	if len(valid) == 0 {
		return nil
	}
	return &KiroStreamEvent{
		Type:     EventWebLinks,
		WebLinks: valid,
	}
}

func processCodeReferenceEvent(raw map[string]json.RawMessage) *KiroStreamEvent {
	v, ok := raw["references"]
	if !ok {
		return nil
	}
	var refs []CodeReference
	if json.Unmarshal(v, &refs) != nil || len(refs) == 0 {
		return nil
	}
	valid := make([]CodeReference, 0, len(refs))
	for _, r := range refs {
		if r.Repository != "" || r.LicenseName != "" || r.URL != "" {
			valid = append(valid, r)
		}
	}
	if len(valid) == 0 {
		return nil
	}
	return &KiroStreamEvent{
		Type:           EventCodeReference,
		CodeReferences: valid,
	}
}

// processRefusalEvent extracts the stop reason and refusal details from a
// stopDetails event. Events without refusal details are skipped.
func processRefusalEvent(raw map[string]json.RawMessage) *KiroStreamEvent {
	evt := &KiroStreamEvent{Type: EventRefusal}
	if v, ok := raw["stopReason"]; ok {
		if err := json.Unmarshal(v, &evt.StopReason); err != nil {
			evt.StopReason = string(v)
		}
	}

	var details struct {
		Refusal struct {
			Category    string `json:"category"`
			Explanation string `json:"explanation"`
		} `json:"refusal"`
	}
	if v, ok := raw["stopDetails"]; ok {
		if err := json.Unmarshal(v, &details); err != nil {
			return nil
		}
	}
	evt.StopCategory = details.Refusal.Category
	evt.StopExplanation = details.Refusal.Explanation
	if evt.StopCategory == "" && evt.StopExplanation == "" {
		return nil
	}
	return evt
}

// processContentEvent extracts text content from a content event.
// Events with a followupPrompt field are skipped.
func processContentEvent(raw map[string]json.RawMessage) *KiroStreamEvent {
	// Skip followupPrompt events.
	if _, ok := raw["followupPrompt"]; ok {
		return nil
	}

	var content string
	if v, ok := raw["content"]; ok {
		_ = json.Unmarshal(v, &content)
	}

	return &KiroStreamEvent{
		Type:    EventContent,
		Content: content,
	}
}

// processReasoningEvent extracts a reasoningContentEvent text fragment.
// These arrive as deltas and carry no role; empty fragments are skipped.
func processReasoningEvent(raw map[string]json.RawMessage) *KiroStreamEvent {
	var text string
	if v, ok := raw["text"]; ok {
		_ = json.Unmarshal(v, &text)
	}
	if text == "" {
		return nil
	}

	return &KiroStreamEvent{
		Type:    EventReasoning,
		Content: text,
	}
}

// processToolStartEvent extracts the tool name and use ID from a
// tool start event.
func processToolStartEvent(raw map[string]json.RawMessage) *KiroStreamEvent {
	var name, toolUseID string
	if v, ok := raw["name"]; ok {
		_ = json.Unmarshal(v, &name)
	}
	if v, ok := raw["toolUseId"]; ok {
		_ = json.Unmarshal(v, &toolUseID)
	}

	// The terminal toolUseEvent carries both "name" and "stop": true. It is
	// matched by the {"name": pattern before {"stop":, so it must be
	// classified here or it would be re-emitted as a duplicate tool start.
	var stop bool
	if v, ok := raw["stop"]; ok {
		_ = json.Unmarshal(v, &stop)
	}
	if stop {
		return &KiroStreamEvent{
			Type:      EventToolStop,
			ToolName:  name,
			ToolUseID: toolUseID,
		}
	}

	return &KiroStreamEvent{
		Type:      EventToolStart,
		ToolName:  name,
		ToolUseID: toolUseID,
	}
}

// processToolInputEvent extracts the partial input fragment from a
// tool input event. The input may be a string or a JSON object; both
// are normalized to a string representation.
func processToolInputEvent(raw map[string]json.RawMessage) *KiroStreamEvent {
	var input string
	if v, ok := raw["input"]; ok {
		// Try as string first.
		if err := json.Unmarshal(v, &input); err != nil {
			// Not a string — use the raw JSON representation.
			input = string(v)
		}
	}

	return &KiroStreamEvent{
		Type:      EventToolInput,
		ToolInput: input,
	}
}

// processToolStopEvent creates a tool stop event. The stop field
// value is not inspected — its presence is sufficient.
func processToolStopEvent(_ map[string]json.RawMessage) *KiroStreamEvent {
	return &KiroStreamEvent{
		Type: EventToolStop,
	}
}

// processUsageEvent extracts credit consumption data from a usage
// event.
func processUsageEvent(raw map[string]json.RawMessage) *KiroStreamEvent {
	evt := &KiroStreamEvent{Type: EventUsage}

	if v, ok := raw["usage"]; ok {
		var usage UsageData
		if err := json.Unmarshal(v, &usage); err == nil {
			evt.Usage = &usage
		}
	}

	return evt
}

// processContextUsageEvent extracts the context usage percentage
// from a context usage event.
func processContextUsageEvent(raw map[string]json.RawMessage) *KiroStreamEvent {
	evt := &KiroStreamEvent{Type: EventContextUsage}

	if v, ok := raw["contextUsagePercentage"]; ok {
		_ = json.Unmarshal(v, &evt.ContextUsagePercentage)
	}

	return evt
}

// findMatchingBrace finds the position of the closing brace that
// matches the opening brace at startPos. It correctly handles nested
// braces and quoted strings with escape sequences.
//
// Returns -1 if no matching brace is found (incomplete JSON).
func findMatchingBrace[S ~string | ~[]byte](data S, startPos int) int {
	if startPos >= len(data) || data[startPos] != '{' {
		return -1
	}

	braceCount := 0
	inString := false
	escapeNext := false

	for i := startPos; i < len(data); i++ {
		ch := data[i]

		if escapeNext {
			escapeNext = false
			continue
		}

		if ch == '\\' && inString {
			escapeNext = true
			continue
		}

		if ch == '"' {
			inString = !inString
			continue
		}

		if !inString {
			switch ch {
			case '{':
				braceCount++
			case '}':
				braceCount--
				if braceCount == 0 {
					return i
				}
			}
		}
	}

	return -1
}

// trimSpace removes leading and trailing ASCII whitespace from s.
func trimSpace(s string) string {
	start := 0
	for start < len(s) && isSpace(s[start]) {
		start++
	}
	end := len(s)
	for end > start && isSpace(s[end-1]) {
		end--
	}
	return s[start:end]
}

// isSpace returns true for ASCII whitespace characters.
func isSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r'
}
