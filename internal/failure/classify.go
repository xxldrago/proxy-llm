// Package failure classifies upstream HTTP failures shared by the OpenCode
// gateway, the keyless providers and the egress pools. The distinctions matter
// because an IP block is scoped to the egress, a quota/rate limit is scoped to
// the exit or credential, and a deterministic request rejection will fail the
// same way on every exit and key.
package failure

import (
	"net/http"
	"strings"
)

// IsNetworkAbuseBlock reports whether status and body are a free-tier IP abuse
// rejection. These responses name the egress network rather than the request
// or the credential, so retrying from the same IP only extends the penalty.
// Request-shape 403s (for example "free tier can only be used from within
// OpenCode") deliberately do not match: another lane or a corrected body can
// still succeed.
func IsNetworkAbuseBlock(status int, body []byte) bool {
	if status != http.StatusForbidden {
		return false
	}
	text := strings.ToLower(string(body))
	if strings.Contains(text, "abusive traffic") ||
		strings.Contains(text, "abuse traffic") ||
		strings.Contains(text, "abuse of traffic") {
		return true
	}
	return strings.Contains(text, "free models aren't available") &&
		strings.Contains(text, "from your current network")
}

// deterministicMarkers are the error types and codes an upstream uses for a
// request that will fail identically on every credential and egress. The
// status must also be 400 or 422: a 401, 403 or 429 can be scoped to the
// credential, the exit IP or the moment.
var deterministicMarkers = []string{
	"invalid_request_error",
	"invalid_request",
	"context_length_exceeded",
	"maximum context length",
	"string_above_max_length",
	"prompt is too long",
}

// IsMissingModel reports whether the upstream answered that the selected model
// does not exist anymore. A model that keeps answering this way is dead for
// the whole catalog, so the keyless registry hides it after a few failures.
func IsMissingModel(status int, body []byte) bool {
	if status == http.StatusNotFound || status == http.StatusGone {
		return true
	}
	if status != http.StatusBadRequest && status != http.StatusUnprocessableEntity {
		return false
	}
	text := strings.ToLower(string(body))
	for _, marker := range []string{
		"model_not_found",
		"model not found",
		"unknown model",
		"unknown_model",
		"no such model",
		"no such model id",
		"model does not exist",
		"model is not available",
	} {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}

// capabilityMarkers describe a request feature (tools or image input) that the
// selected model does not support. Another model in the chain can still serve
// the same request, so this is a failover reason rather than a client error.
var capabilityMarkers = []string{
	"does not support tools",
	"doesn't support tools",
	"not support tools",
	"tools are not supported",
	"tool use is not supported",
	"support tool use",
	"function calling is not supported",
	"does not support function",
	"does not support vision",
	"doesn't support vision",
	"not support vision",
	"does not support image",
	"doesn't support image",
	"image input is not supported",
	"images are not supported",
	"multimodal is not supported",
}

// IsCapabilityMismatch reports whether status and body say the model lacks a
// capability the request needs (tools or vision). The same request can succeed
// on a different model.
func IsCapabilityMismatch(status int, body []byte) bool {
	if status != http.StatusBadRequest && status != http.StatusUnprocessableEntity && status != http.StatusNotImplemented {
		return false
	}
	text := strings.ToLower(string(body))
	for _, marker := range capabilityMarkers {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}

// contextLengthMarkers describe a request that exceeds the context window of
// the selected model. The originally requested model must report it to the
// client, but a smaller fallback candidate is simply skipped.
var contextLengthMarkers = []string{
	"context_length_exceeded",
	"maximum context length",
	"context length exceeded",
	"context window exceeded",
	"context window is too small",
	"prompt is too long",
	"exceeds the context",
}

// IsContextLengthExceeded reports whether status and body describe a request
// over the model's context window.
func IsContextLengthExceeded(status int, body []byte) bool {
	if status != http.StatusBadRequest && status != http.StatusRequestEntityTooLarge && status != http.StatusUnprocessableEntity {
		return false
	}
	text := strings.ToLower(string(body))
	for _, marker := range contextLengthMarkers {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}

// IsDeterministicClientResponse reports whether status and body describe a
// request-level rejection rather than a credential, egress or availability
// problem.
func IsDeterministicClientResponse(status int, body []byte) bool {
	if status != http.StatusBadRequest && status != http.StatusUnprocessableEntity {
		return false
	}
	text := strings.ToLower(string(body))
	for _, marker := range deterministicMarkers {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}

// IsQuotaOrRateLimit reports whether status and body describe a quota or rate
// limit scoped to the exit IP or API key. A 402 payment-required response and
// free-tier rate-limit wording are treated the same way because retrying the
// same scope repeats the rejection.
func IsQuotaOrRateLimit(status int, body []byte) bool {
	if status == http.StatusTooManyRequests || status == http.StatusPaymentRequired {
		return true
	}
	text := strings.ToLower(string(body))
	for _, marker := range []string{
		"quota",
		"rate limit",
		"rate_limit",
		"free usage limit",
		"usage limit",
		"too many requests",
		"credit",
	} {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}
