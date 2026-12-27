package server

import (
	"strings"

	"github.com/google/uuid"

	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/converter"
)

var conversationNamespace = uuid.MustParse("3f5a9f7e-2e8c-4c3b-9b5f-1e0d7a6c4b21")

// deriveConversationID returns a stable UUID for a conversation when an
// explicit session ID or conversation prefix (system prompt + first user
// message) is available, falling back to a random UUID otherwise.
func deriveConversationID(explicitID, systemPrompt string, messages []converter.UnifiedMessage) string {
	if trimmed := strings.TrimSpace(explicitID); trimmed != "" {
		return uuid.NewSHA1(conversationNamespace, []byte("explicit:"+trimmed)).String()
	}
	for _, msg := range messages {
		if msg.Role != "user" {
			continue
		}
		if len(messages) > 1 || systemPrompt != "" || msg.Content != "" {
			return uuid.NewSHA1(conversationNamespace, []byte(systemPrompt+"\x00"+msg.Content)).String()
		}
		break
	}
	return uuid.NewString()
}
