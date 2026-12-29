package chain

import (
	"encoding/json"
	"math"
	"strings"

	"opencode2api/internal/keyless"
)

// minReasoningMaxTokens is the smallest output budget handed to a reasoning
// model when the client asks for fewer tokens, so the model still has room to
// think before its answer.
const minReasoningMaxTokens = 512

// estimatePromptTokens gives a conservative token count of the request prompt
// and tools. It deliberately over-counts a little (3 bytes per token) because
// it is only used to skip fallback models whose context window is too small.
func estimatePromptTokens(payload map[string]any) int {
	total := 0
	for _, field := range []string{"system", "instructions", "messages", "input", "tools"} {
		if value, ok := payload[field]; ok {
			total += estimateValueTokens(value)
		}
	}
	if total > 0 {
		total += 64
	}
	return total
}

func estimateValueTokens(value any) int {
	switch typed := value.(type) {
	case nil:
		return 0
	case string:
		if strings.HasPrefix(typed, "data:image/") {
			// A data-URL image is sent as base64 bytes, but the model sees one
			// image. Count it as a fixed budget instead of megabytes of text.
			return 1024
		}
		if typed == "" {
			return 0
		}
		return len(typed)/3 + 1
	case []any:
		total := 0
		for _, item := range typed {
			total += estimateValueTokens(item)
		}
		return total
	case map[string]any:
		total := 0
		for key, item := range typed {
			if key == "image_url" || key == "url" || key == "data" {
				if text, ok := item.(string); ok && strings.HasPrefix(text, "data:image/") {
					total += 1024
					continue
				}
			}
			total += estimateValueTokens(item)
		}
		return total
	case float64, int, int64, bool:
		return 1
	default:
		encoded, err := json.Marshal(typed)
		if err != nil {
			return 0
		}
		return len(encoded)/3 + 1
	}
}

func requestedOutputTokens(payload map[string]any) int {
	for _, field := range []string{"max_completion_tokens", "max_tokens", "max_output_tokens"} {
		if value, ok := intValue(payload[field]); ok && value > 0 {
			return value
		}
	}
	return 0
}

func intValue(value any) (int, bool) {
	switch typed := value.(type) {
	case float64:
		if math.IsNaN(typed) || math.IsInf(typed, 0) {
			return 0, false
		}
		return int(typed), true
	case int:
		return typed, true
	case int64:
		return int(typed), true
	case json.Number:
		parsed, err := typed.Int64()
		return int(parsed), err == nil
	default:
		return 0, false
	}
}

// clampRequestMaxTokens caps max_tokens/max_completion_tokens/max_output_tokens
// to the target model's output limit and gives a reasoning model at least a
// small thinking budget. The client body is cloned by PrepareRequest, so the
// original request stays untouched.
func clampRequestMaxTokens(payload map[string]any, model keyless.Model) {
	if model.MaxTokens <= 0 {
		return
	}
	for _, field := range []string{"max_tokens", "max_completion_tokens", "max_output_tokens"} {
		value, ok := intValue(payload[field])
		if !ok || value <= 0 {
			continue
		}
		wanted := value
		if model.Reasoning && wanted < minReasoningMaxTokens {
			wanted = minReasoningMaxTokens
		}
		if wanted > model.MaxTokens {
			wanted = model.MaxTokens
		}
		if wanted != value {
			payload[field] = wanted
		}
	}
}

// modelFitsContext reports whether the estimated prompt plus the requested
// output fits the model's context window. A candidate that does not fit is
// skipped before another request is spent on it.
func modelFitsContext(model keyless.Model, payload map[string]any) bool {
	if model.ContextWindow <= 0 {
		return true
	}
	prompt := estimatePromptTokens(payload)
	if prompt > model.ContextWindow {
		return false
	}
	output := requestedOutputTokens(payload)
	if model.MaxTokens > 0 && (output <= 0 || output > model.MaxTokens) && output > 0 {
		output = model.MaxTokens
	}
	if model.Reasoning && output > 0 && output < minReasoningMaxTokens {
		output = minReasoningMaxTokens
	}
	if model.MaxTokens > 0 && output > model.MaxTokens {
		output = model.MaxTokens
	}
	return prompt+output <= model.ContextWindow
}
