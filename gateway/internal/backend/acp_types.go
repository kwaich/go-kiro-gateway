// Package backend — ACP session update types (Agent Client Protocol v1).
//
// These structs represent the update payloads delivered inside session/update
// notifications from kiro-cli. Updates are discriminated by the "sessionUpdate"
// field (snake_case), and content is carried in nested content blocks.
// ParseUpdate decodes the discriminator and returns the concrete type.
package backend

import (
	"encoding/json"
	"fmt"
)

// ---------------------------------------------------------------------------
// Content block
// ---------------------------------------------------------------------------

// ContentBlock is an ACP content block (text/image/resource). The gateway only
// consumes the text variant.
type ContentBlock struct {
	Type string `json:"type"` // "text" | "image" | "resource" | ...
	Text string `json:"text"`
}

// ---------------------------------------------------------------------------
// Notification update types
// ---------------------------------------------------------------------------

// AgentMessageChunk is a streaming text chunk from the agent.
// sessionUpdate == "agent_message_chunk".
type AgentMessageChunk struct {
	SessionUpdate string       `json:"sessionUpdate"`
	Content       ContentBlock `json:"content"`
	MessageID     string       `json:"messageId,omitempty"`
}

// AgentThoughtChunk is a streaming reasoning/thinking chunk from the agent.
// sessionUpdate == "agent_thought_chunk".
type AgentThoughtChunk struct {
	SessionUpdate string       `json:"sessionUpdate"`
	Content       ContentBlock `json:"content"`
}

// UsageUpdate carries credit and/or context usage updates.
// sessionUpdate == "usage_update".
type UsageUpdate struct {
	SessionUpdate          string  `json:"sessionUpdate"`
	Credits                float64 `json:"credits,omitempty"`
	ContextUsagePercentage float64 `json:"contextUsagePercentage,omitempty"`
	Used                   float64 `json:"used,omitempty"`
	Size                   float64 `json:"size,omitempty"`
	Usage                  *struct {
		Credits float64 `json:"credits,omitempty"`
	} `json:"usage,omitempty"`
}

func (u *UsageUpdate) resolvedCredits() float64 {
	if u.Credits > 0 {
		return u.Credits
	}
	if u.Usage != nil && u.Usage.Credits > 0 {
		return u.Usage.Credits
	}
	return 0
}

func (u *UsageUpdate) resolvedContextPct() float64 {
	if u.ContextUsagePercentage > 0 {
		return u.ContextUsagePercentage
	}
	if u.Size > 0 && u.Used > 0 {
		return (u.Used / u.Size) * 100
	}
	return 0
}

// KiroMetadataNotification represents a _kiro.dev/metadata JSON-RPC notification.
type KiroMetadataNotification struct {
	SessionID              string  `json:"sessionId"`
	ContextUsagePercentage float64 `json:"contextUsagePercentage,omitempty"`
	Credits                float64 `json:"credits,omitempty"`
	Meterings              []struct {
		Usage float64 `json:"usage,omitempty"`
	} `json:"meterings,omitempty"`
}

// ToolCallNotification signals a new tool invocation.
// sessionUpdate == "tool_call".
type ToolCallNotification struct {
	SessionUpdate string          `json:"sessionUpdate"`
	ToolCallID    string          `json:"toolCallId"`
	Title         string          `json:"title"`
	Name          string          `json:"name,omitempty"`
	Kind          string          `json:"kind"`
	Status        string          `json:"status"` // pending | in_progress | completed | failed
	RawInput      json.RawMessage `json:"rawInput,omitempty"`
}

// ToolCallUpdate carries a progress update for an existing tool call.
// sessionUpdate == "tool_call_update".
type ToolCallUpdate struct {
	SessionUpdate string          `json:"sessionUpdate"`
	ToolCallID    string          `json:"toolCallId"`
	Title         string          `json:"title,omitempty"`
	Name          string          `json:"name,omitempty"`
	Status        string          `json:"status"`
	RawInput      json.RawMessage `json:"rawInput,omitempty"`
}

// ACPConfigOption describes a configurable option advertised by session/new.
type ACPConfigOption struct {
	ID      string `json:"id"`
	Name    string `json:"name,omitempty"`
	Type    string `json:"type,omitempty"`
	Options []struct {
		Value string `json:"value"`
		Name  string `json:"name,omitempty"`
	} `json:"options,omitempty"`
}

// SessionNewResult represents the subset of session/new output consumed by the gateway.
type SessionNewResult struct {
	SessionID     string            `json:"sessionId"`
	ConfigOptions []ACPConfigOption `json:"configOptions,omitempty"`
	Models        *struct {
		AvailableModels []struct {
			ModelID     string `json:"modelId"`
			ID          string `json:"id"`
			Name        string `json:"name,omitempty"`
			Description string `json:"description,omitempty"`
		} `json:"availableModels,omitempty"`
	} `json:"models,omitempty"`
}

// SessionNotification is the params payload of a session/update message.
type SessionNotification struct {
	SessionID string          `json:"sessionId"`
	Update    json.RawMessage `json:"update"`
}

// PromptResponse is the result of a session/prompt request. Its stopReason —
// not a notification — is the turn-completion signal in ACP.
type PromptResponse struct {
	StopReason string `json:"stopReason"` // end_turn | max_tokens | max_turn_requests | refusal | cancelled
}

// ---------------------------------------------------------------------------
// ParseUpdate
// ---------------------------------------------------------------------------

// updateDiscriminator peeks at the "sessionUpdate" field before full decode.
type updateDiscriminator struct {
	SessionUpdate string `json:"sessionUpdate"`
}

// ParseUpdate decodes the "sessionUpdate" discriminator in raw and returns the
// concrete update type. Unknown or unhandled variants return (nil, nil) so the
// stream skips them gracefully rather than erroring.
func ParseUpdate(raw json.RawMessage) (any, error) {
	var d updateDiscriminator
	if err := json.Unmarshal(raw, &d); err != nil {
		return nil, fmt.Errorf("acp: decode update discriminator: %w", err)
	}

	switch d.SessionUpdate {
	case "agent_message_chunk":
		var v AgentMessageChunk
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, fmt.Errorf("acp: decode agent_message_chunk: %w", err)
		}
		return &v, nil

	case "agent_thought_chunk":
		var v AgentThoughtChunk
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, fmt.Errorf("acp: decode agent_thought_chunk: %w", err)
		}
		return &v, nil

	case "usage_update":
		var v UsageUpdate
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, fmt.Errorf("acp: decode usage_update: %w", err)
		}
		return &v, nil

	case "tool_call":
		var v ToolCallNotification
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, fmt.Errorf("acp: decode tool_call: %w", err)
		}
		return &v, nil

	case "tool_call_update":
		var v ToolCallUpdate
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, fmt.Errorf("acp: decode tool_call_update: %w", err)
		}
		return &v, nil

	default:
		// Unhandled variant — skip without error.
		return nil, nil
	}
}
