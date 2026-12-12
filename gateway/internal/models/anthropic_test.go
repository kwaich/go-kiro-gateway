package models

import (
	"encoding/json"
	"testing"
)

func TestAnthropicMessagesRequest_OutputConfigEffort(t *testing.T) {
	var req AnthropicMessagesRequest
	body := `{"model":"m","max_tokens":10,"messages":[],"output_config":{"effort":"high"}}`
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if req.OutputConfig == nil || req.OutputConfig.Effort != "high" {
		t.Errorf("OutputConfig = %+v, want effort=high", req.OutputConfig)
	}
}
