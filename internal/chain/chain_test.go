package chain

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"reflect"
	"testing"
	"time"

	"opencode2api/internal/config"
	"opencode2api/internal/keyless"
)

func testHandler() *Handler {
	return &Handler{
		log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		states:   map[cooldownKey]*pairState{},
		breakers: map[string]*providerBreaker{},
	}
}

func TestAdaptiveOrderingDemotesFailingModels(t *testing.T) {
	h := testHandler()
	h.recordModelAttempt("good", attemptResult{success: true}, 2*time.Second)
	for i := 0; i < 3; i++ {
		h.recordModelAttempt("bad", attemptResult{status: http.StatusTooManyRequests, reason: "quota_or_rate_limit", retryable: true}, 0)
	}
	list := []string{"bad", "good", "new"}
	h.orderCandidates(list)
	want := []string{"good", "new", "bad"}
	if !reflect.DeepEqual(list, want) {
		t.Fatalf("ordered candidates = %v, want %v", list, want)
	}
}

func TestAliasCascadeIncludesFallbackAliases(t *testing.T) {
	h := testHandler()
	h.keyless = keyless.New(config.ProvidersConfig{}, nil)
	cfg := config.Config{}
	cfg.Chain.Aliases = map[string][]string{
		"auto-1m":     {"deepseek-v4.1-flash-free"},
		"auto-500":    {"deepseek-v4.1-flash-free", "big-pickle"},
		"auto-strong": {"big-pickle", "mimo-v2.6-flash-free"},
	}
	want := []string{"deepseek-v4.1-flash-free", "big-pickle", "mimo-v2.6-flash-free"}
	for _, alias := range []string{"auto-1m", "auto-500"} {
		if got := h.candidates(cfg, alias); !reflect.DeepEqual(got, want) {
			t.Fatalf("candidates(%s) = %v, want %v", alias, got, want)
		}
	}
}

func TestClassifyFailureSeparatesAbuseDeterministicAndQuota(t *testing.T) {
	var abuse attemptResult
	classifyFailure(&abuse, http.StatusForbidden, http.Header{}, []byte(`{"error":"abusive traffic"}`))
	if abuse.reason != "ip_blocked" || !abuse.retryable {
		t.Fatalf("abuse 403 classified as %q retryable=%v", abuse.reason, abuse.retryable)
	}

	var deterministic attemptResult
	classifyFailure(&deterministic, http.StatusBadRequest, http.Header{}, []byte(`{"error":{"type":"invalid_request_error"}}`))
	if deterministic.reason != "deterministic_client_rejection" || deterministic.retryable {
		t.Fatalf("deterministic 400 classified as %q retryable=%v", deterministic.reason, deterministic.retryable)
	}

	var quota attemptResult
	classifyFailure(&quota, http.StatusTooManyRequests, http.Header{"Retry-After": []string{"30"}}, nil)
	if quota.reason != "quota_or_rate_limit" || !quota.retryable || quota.retryAfter != 30*time.Second {
		t.Fatalf("429 classified as %+v", quota)
	}
}

func TestCooldownScopesAndDeterministicZero(t *testing.T) {
	cfg := config.Config{}
	cfg.Performance.FreeTierBlockSeconds = 900
	cfg.Chain.ModelCooldownSeconds = 60
	if got := (attemptResult{reason: "deterministic_client_rejection"}).cooldown(cfg); got != 0 {
		t.Fatalf("deterministic cooldown = %s, want 0", got)
	}
	if got := (attemptResult{reason: "ip_blocked"}).cooldown(cfg); got != 15*time.Minute {
		t.Fatalf("ip block cooldown = %s, want 15m", got)
	}
	if got := (attemptResult{reason: "quota_or_rate_limit", retryable: true}).cooldown(cfg); got != 5*time.Minute {
		t.Fatalf("quota cooldown = %s, want 5m", got)
	}
}

// TestClassifyFailureMissingModel verifies that upstream "model not found"
// answers are classified as model_not_found (non-retryable), regardless of
// status code (404, 410, or 400 with unknown-model wording).
func TestClassifyFailureMissingModel(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
	}{
		{"404 empty", http.StatusNotFound, ""},
		{"410 empty", http.StatusGone, ""},
		{"400 unknown model", http.StatusBadRequest, `{"error":"unknown model: foo"}`},
		{"422 model not found", http.StatusUnprocessableEntity, `{"error":"model_not_found"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var result attemptResult
			classifyFailure(&result, tc.status, http.Header{}, []byte(tc.body))
			if result.reason != "model_not_found" {
				t.Fatalf("%s: expected model_not_found, got %q retryable=%v", tc.name, result.reason, result.retryable)
			}
			if result.retryable {
				t.Fatalf("%s: model_not_found must not be retryable", tc.name)
			}
		})
	}
}

// TestClassifyFailureCapabilityAndContextLength covers capability mismatch and
// context length exceed detections added from the bansos-router
// recommendations.
func TestClassifyFailureCapabilityAndContextLength(t *testing.T) {
	// Capability mismatch: 400 "does not support tools" is retryable and is
	// classified as capability_mismatch, not deterministic_client_rejection.
	var mismatch attemptResult
	classifyFailure(&mismatch, http.StatusBadRequest, http.Header{}, []byte(`{"error":"does not support tools"}`))
	if mismatch.reason != "capability_mismatch" {
		t.Fatalf("expected capability_mismatch, got %q retryable=%v", mismatch.reason, mismatch.retryable)
	}
	if !mismatch.retryable {
		t.Fatal("capability mismatch should be retryable")
	}
	if mismatch.contextLength {
		t.Fatal("capability mismatch must not set contextLength")
	}

	// Context length 400 becomes deterministic_client_rejection with contextLength=true.
	var contextLength attemptResult
	classifyFailure(&contextLength, http.StatusBadRequest, http.Header{}, []byte(`{"error":"maximum context length exceeded"}`))
	if contextLength.reason != "deterministic_client_rejection" {
		t.Fatalf("expected deterministic_client_rejection, got %q", contextLength.reason)
	}
	if !contextLength.contextLength {
		t.Fatal("context length rejection must set contextLength")
	}
	if contextLength.retryable {
		t.Fatal("context length rejection must not be retryable")
	}

	// Context length 413 with context_length_exceeded marker also matches.
	var entityTooLarge attemptResult
	classifyFailure(&entityTooLarge, http.StatusRequestEntityTooLarge, http.Header{}, []byte(`{"error":"context_length_exceeded"}`))
	if !entityTooLarge.contextLength || entityTooLarge.reason != "deterministic_client_rejection" {
		t.Fatalf("413 context_length_exceeded got %+v", entityTooLarge)
	}
}

// TestCooldownAuthAndCeiling verifies non-abuse 401/403 cooldowns start at
// 10 minutes, are capped by the 30-minute ceiling, and respect Retry-After.
func TestCooldownAuthAndCeiling(t *testing.T) {
	cfg := config.Config{}
	cfg.Performance.FreeTierBlockSeconds = 900

	// Non-abuse 403 without Retry-After floors at 10 minutes.
	base403 := (attemptResult{reason: "http_403", retryable: true}).cooldown(cfg)
	if base403 != 10*time.Minute {
		t.Fatalf("403 cooldown = %s, want 10m", base403)
	}
	// Non-abuse 401 without Retry-After floors at 10 minutes.
	base401 := (attemptResult{reason: "http_401", retryable: true}).cooldown(cfg)
	if base401 != 10*time.Minute {
		t.Fatalf("401 cooldown = %s, want 10m", base401)
	}
	// Retry-After 30 minutes wins and is capped at cooldownCeiling (30m).
	thirty := (attemptResult{reason: "http_403", retryable: true, retryAfter: 30 * time.Minute}).cooldown(cfg)
	if thirty != 30*time.Minute {
		t.Fatalf("403 with 30m Retry-After = %s, want 30m", thirty)
	}
	// Retry-After 1 hour exceeds the ceiling and clamps to 30 minutes.
	hour := (attemptResult{reason: "http_403", retryable: true, retryAfter: time.Hour}).cooldown(cfg)
	if hour != 30*time.Minute {
		t.Fatalf("403 with 1h Retry-After = %s, want 30m ceiling", hour)
	}
}

// TestRetryAfterFromBody parses fractional minutes, millisecond hints and
// plain "retry in N seconds" messages from response bodies.
func TestRetryAfterFromBody(t *testing.T) {
	cases := []struct {
		name string
		body string
		want time.Duration
	}{
		{"retry after 45 seconds", `{"error":"retry after 45 seconds"}`, 45 * time.Second},
		{"retry in 2 minutes", `{"error":"retry in 2 minutes"}`, 2 * time.Minute},
		{"retry_after=0.5 minutes", `{"error":"retry_after=0.5 minutes"}`, 30 * time.Second},
		{"retry in 500ms", `{"error":"retry in 500ms"}`, 500 * time.Millisecond},
		{"no hint", `{"error":"quota exhausted"}`, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := retryAfterFromBody([]byte(tc.body))
			if got != tc.want {
				t.Fatalf("got %s, want %s", got, tc.want)
			}
		})
	}
}

// TestPairCooldownBacksOffAndHalfOpenProbesSingleFlight keeps the pair
// cooldown exponential behavior from the earlier suite.
func TestPairCooldownBacksOffAndHalfOpenProbesSingleFlight(t *testing.T) {
	h := testHandler()
	key := cooldownKey{model: "kilo/m", scope: "warp:1.2.3.4|anon"}
	base := 30 * time.Second
	h.park(key, base, "quota_or_rate_limit")
	h.park(key, base, "quota_or_rate_limit")
	until := h.states[key].until
	if delay := time.Until(until); delay < 55*time.Second || delay > 65*time.Second {
		t.Fatalf("second cooldown did not double: %s", delay)
	}

	// Expire the cooldown: exactly one caller gets the probe while another waits.
	h.stateMu.Lock()
	h.states[key].until = time.Now().Add(-time.Second)
	h.stateMu.Unlock()
	permit, _ := h.enterAttempt(context.Background(), key)
	if permit != permitProbe {
		t.Fatalf("expired pair permit = %v, want probe", permit)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if permit, _ := h.enterAttempt(ctx, key); permit != permitCanceled {
		t.Fatalf("parallel half-open permit = %v, want canceled while probe runs", permit)
	}
	h.finishProbe(key, 0)
	if _, ok := h.states[key]; ok {
		t.Fatal("successful probe did not clear pair state")
	}
}

// TestProviderBreakerOpensAndBacksOff keeps the provider breaker behavior.
func TestProviderBreakerOpensAndBacksOff(t *testing.T) {
	h := testHandler()
	h.providerBackoff = providerBackoffConfig{threshold: 2, base: time.Minute, max: 4 * time.Minute}
	if _, tripped := h.finishProvider("kilo", false, providerFailure); tripped {
		t.Fatal("breaker tripped before reaching threshold")
	}
	pause, tripped := h.finishProvider("kilo", false, providerFailure)
	if pause != time.Minute || !tripped {
		t.Fatalf("breaker trip = %s %v, want 1m true", pause, tripped)
	}
	permit, _ := h.enterProvider(context.Background(), "kilo")
	if permit != permitParked {
		t.Fatalf("open breaker permit = %v, want parked", permit)
	}
	// Expire the window and fail the half-open probe: the next window doubles.
	h.stateMu.Lock()
	h.breakers["kilo"].until = time.Now().Add(-time.Second)
	h.stateMu.Unlock()
	permit, _ = h.enterProvider(context.Background(), "kilo")
	if permit != permitProbe {
		t.Fatalf("half-open permit = %v, want probe", permit)
	}
	pause, tripped = h.finishProvider("kilo", true, providerFailure)
	if pause != 2*time.Minute || !tripped {
		t.Fatalf("failed half-open probe = %s %v, want 2m true", pause, tripped)
	}
}
