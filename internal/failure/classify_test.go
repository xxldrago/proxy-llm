package failure

import (
	"net/http"
	"testing"
)

func TestIsNetworkAbuseBlock(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		want   bool
	}{
		{"abusive traffic", http.StatusForbidden, `{"error":"abusive traffic detected"}`, true},
		{"abuse of traffic", http.StatusForbidden, `{"error":"abuse of traffic from this IP"}`, true},
		{"network quota", http.StatusForbidden, `{"error":"free models aren't available from your current network"}`, true},
		{"shape 403", http.StatusForbidden, `{"error":"free tier can only be used from within OpenCode"}`, false},
		{"429 is not an IP block", http.StatusTooManyRequests, `{"error":"abusive traffic"}`, false},
	}
	for _, tc := range cases {
		if got := IsNetworkAbuseBlock(tc.status, []byte(tc.body)); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestIsDeterministicClientResponse(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		want   bool
	}{
		{"invalid request 400", http.StatusBadRequest, `{"error":{"type":"invalid_request_error","message":"bad"}}`, true},
		{"context length 400", http.StatusBadRequest, `{"error":"maximum context length exceeded"}`, true},
		{"prompt too long 422", http.StatusUnprocessableEntity, `{"error":"prompt is too long"}`, true},
		{"429 is not deterministic", http.StatusTooManyRequests, `{"error":"invalid_request_error"}`, false},
		{"shape 403 is not deterministic", http.StatusForbidden, `{"error":"invalid_request_error"}`, false},
	}
	for _, tc := range cases {
		if got := IsDeterministicClientResponse(tc.status, []byte(tc.body)); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestIsMissingModelCapabilityAndContextLength(t *testing.T) {
	if !IsMissingModel(http.StatusNotFound, nil) || !IsMissingModel(http.StatusGone, nil) {
		t.Error("404/410 must classify as a missing model")
	}
	if !IsMissingModel(http.StatusBadRequest, []byte(`{"error":"unknown model: foo"}`)) {
		t.Error("400 unknown model must classify as missing")
	}
	if IsMissingModel(http.StatusBadRequest, []byte(`{"error":{"type":"invalid_request_error"}}`)) {
		t.Error("plain invalid request is not a missing model")
	}

	if !IsCapabilityMismatch(http.StatusBadRequest, []byte(`{"error":"model does not support tools"}`)) {
		t.Error("tools capability error must classify as capability mismatch")
	}
	if !IsCapabilityMismatch(http.StatusUnprocessableEntity, []byte(`{"error":"image input is not supported"}`)) {
		t.Error("vision capability error must classify as capability mismatch")
	}
	if IsCapabilityMismatch(http.StatusTooManyRequests, []byte(`{"error":"does not support tools"}`)) {
		t.Error("429 must not be a capability mismatch")
	}

	if !IsContextLengthExceeded(http.StatusBadRequest, []byte(`{"error":"maximum context length exceeded"}`)) {
		t.Error("context length 400 must be detected")
	}
	if !IsContextLengthExceeded(http.StatusRequestEntityTooLarge, []byte(`{"error":"context_length_exceeded"}`)) {
		t.Error("context length 413 must be detected")
	}
	if IsContextLengthExceeded(http.StatusInternalServerError, []byte(`{"error":"context_length_exceeded"}`)) {
		t.Error("500 must not be a context length rejection")
	}
}

func TestIsQuotaOrRateLimit(t *testing.T) {
	if !IsQuotaOrRateLimit(http.StatusTooManyRequests, nil) {
		t.Error("429 must classify as rate limit")
	}
	if !IsQuotaOrRateLimit(http.StatusPaymentRequired, nil) {
		t.Error("402 must classify as quota")
	}
	if !IsQuotaOrRateLimit(http.StatusForbidden, []byte(`{"error":"free usage limit reached"}`)) {
		t.Error("quota body must classify as quota")
	}
	if IsQuotaOrRateLimit(http.StatusBadRequest, []byte(`{"error":"missing model"}`)) {
		t.Error("plain 400 must not classify as quota")
	}
}
