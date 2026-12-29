package chain

import (
	"encoding/json"
	"strings"
	"testing"

	"opencode2api/internal/keyless"
)

func decodeJSON(t *testing.T, body string) map[string]any {
	t.Helper()
	var payload map[string]any
	if err := json.Unmarshal([]byte(body), &payload); err != nil {
		t.Fatalf("invalid test JSON: %v", err)
	}
	return payload
}

func TestEstimatePromptTokensGrowsWithContent(t *testing.T) {
	small := decodeJSON(t, `{"messages":[{"role":"user","content":"hi"}]}`)
	large := decodeJSON(t, `{"messages":[{"role":"user","content":"`+strings.Repeat("a", 3000)+`"}]}`)
	if got := estimatePromptTokens(small); got <= 0 {
		t.Fatalf("small prompt estimate = %d, want > 0", got)
	}
	if got, prev := estimatePromptTokens(large), estimatePromptTokens(small); got <= prev {
		t.Fatalf("large prompt estimate = %d, want > %d", got, prev)
	}
}

func TestEstimatePromptTokensCountsImageDataURLsAsText(t *testing.T) {
	payload := map[string]any{
		"messages": []any{
			map[string]any{
				"role": "user",
				"content": []any{
					map[string]any{
						"type": "image_url",
						"image_url": map[string]any{
							"url": "data:image/png;base64," + strings.Repeat("b", 100000),
						},
					},
				},
			},
		},
	}
	got := estimatePromptTokens(payload)
	if got > 4096 {
		t.Fatalf("image prompt estimate = %d, want a fixed image budget", got)
	}
	if got < 1024 {
		t.Fatalf("image prompt estimate = %d, want at least one image budget", got)
	}
}

func TestClampRequestMaxTokens(t *testing.T) {
	// Reasoning model: small max_tokens -> 512 unless the model cap is lower.
	reasoning := keyless.Model{MaxTokens: 4096, Reasoning: true}
	payload := map[string]any{"max_tokens": float64(100)}
	clampRequestMaxTokens(payload, reasoning)
	if got, _ := payload["max_tokens"].(int); got != 512 {
		t.Fatalf("reasoning max_tokens = %v, want 512", payload["max_tokens"])
	}

	// Non-reasoning model: clamp to the model cap.
	plain := keyless.Model{MaxTokens: 256}
	payload = map[string]any{"max_completion_tokens": float64(1000)}
	clampRequestMaxTokens(payload, plain)
	if got, _ := payload["max_completion_tokens"].(int); got != 256 {
		t.Fatalf("clamped max_completion_tokens = %v, want 256", payload["max_completion_tokens"])
	}

	// Model without a known cap leaves the field alone.
	payload = map[string]any{"max_output_tokens": float64(1000)}
	clampRequestMaxTokens(payload, keyless.Model{})
	if got, _ := payload["max_output_tokens"].(float64); got != 1000 {
		t.Fatalf("unknown-cap max_output_tokens = %v, want 1000", payload["max_output_tokens"])
	}
}

func TestModelFitsContext(t *testing.T) {
	payload := decodeJSON(t, `{"messages":[{"role":"user","content":"`+strings.Repeat("a", 9000)+`"}],"max_tokens":1000}`)
	small := keyless.Model{ContextWindow: 512, MaxTokens: 512}
	if modelFitsContext(small, payload) {
		t.Fatal("small context window should not fit a 9000-byte prompt")
	}
	large := keyless.Model{ContextWindow: 8192, MaxTokens: 1024}
	if !modelFitsContext(large, payload) {
		t.Fatal("large context window should fit the prompt and output")
	}
	// Unknown context window accepts everything.
	if !modelFitsContext(keyless.Model{}, payload) {
		t.Fatal("unknown context window must accept the request")
	}
}
