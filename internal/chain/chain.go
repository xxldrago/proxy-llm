// Package chain is the failover router that sits in front of the OpenCode
// gateway. It merges the extra model catalogs (Freebuff, Kilo, LLM7, OVH) into
// /v1/models, serves chain aliases such as "auto", and automatically moves a
// request to the next stronger free model (and rotates the outbound egress)
// when a model reaches its quota or rate limit.
package chain

import (
	"bufio"
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"opencode2api/internal/config"
	"opencode2api/internal/egress"
	"opencode2api/internal/freebuff"
	"opencode2api/internal/freeproxy"
	"opencode2api/internal/gateway"
	"opencode2api/internal/keyless"
	wire "opencode2api/internal/protocol"
)

const maxRequestBody = 32 << 20

// Handler is the outer HTTP handler. Requests for OpenCode models and unknown
// paths pass through to the built-in gateway unchanged.
type Handler struct {
	manager  *gateway.RuntimeController
	inner    http.Handler
	log      *slog.Logger
	egress   *egress.Manager
	proxies  *freeproxy.Pool
	keyless  *keyless.Registry
	freebuff *freebuff.Manager

	cooldownMu sync.Mutex
	cooldowns  map[string]time.Time
}

// New builds the chain handler from the initial configuration. Provider
// catalogs and the free proxy pool start with Start.
func New(manager *gateway.RuntimeController, logger *slog.Logger) *Handler {
	if logger == nil {
		logger = slog.Default()
	}
	cfg := manager.Config()
	var proxies *freeproxy.Pool
	if cfg.FreeProxies.IsEnabled() {
		proxies = freeproxy.New(cfg.FreeProxies, logger)
	}
	var fb *freebuff.Manager
	if cfg.Providers.Freebuff.Active() {
		rotation, _ := time.ParseDuration(cfg.Providers.Freebuff.RotationInterval)
		timeout, _ := time.ParseDuration(cfg.Providers.Freebuff.RequestTimeout)
		fb = freebuff.New(freebuff.Config{
			BaseURL:          cfg.Providers.Freebuff.BaseURL,
			AuthTokens:       cfg.Providers.Freebuff.AuthTokens,
			RotationInterval: rotation,
			RequestTimeout:   timeout,
			Prefix:           cfg.Providers.Freebuff.Prefix,
		}, logger)
	}
	return &Handler{
		manager:   manager,
		inner:     manager.Handler(),
		log:       logger,
		egress:    egress.New(manager.WarpPool, proxies),
		proxies:   proxies,
		keyless:   keyless.New(cfg.Providers, logger),
		freebuff:  fb,
		cooldowns: map[string]time.Time{},
	}
}

// Start launches the background catalog refreshes and the free proxy pool.
func (h *Handler) Start(ctx context.Context) {
	if h.proxies != nil {
		h.proxies.Start(ctx)
	}
	h.keyless.Start(ctx)
	if h.freebuff != nil {
		h.freebuff.Start(ctx)
	}
}

// Close releases the Freebuff runs.
func (h *Handler) Close(ctx context.Context) {
	if h.freebuff != nil {
		h.freebuff.Close(ctx)
	}
}

func protocolForPath(path string) wire.Protocol {
	switch path {
	case "/v1/responses":
		return wire.Responses
	case "/v1/messages":
		return wire.Anthropic
	default:
		return wire.Chat
	}
}

func (h *Handler) authorized(cfg config.Config, r *http.Request) bool {
	candidates := []string{strings.TrimSpace(r.Header.Get("x-api-key"))}
	if auth := r.Header.Get("Authorization"); strings.HasPrefix(strings.ToLower(auth), "bearer ") {
		candidates = append(candidates, strings.TrimSpace(auth[7:]))
	}
	for _, key := range cfg.ServerKeys {
		if !cfg.ServerKeyEnabled(key) {
			continue
		}
		for _, candidate := range candidates {
			if len(candidate) == len(key) && subtle.ConstantTimeCompare([]byte(candidate), []byte(key)) == 1 {
				return true
			}
		}
	}
	return false
}

// ServeHTTP routes models/inference requests that belong to the failover
// chain and delegates everything else to the built-in gateway.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	cfg := h.manager.Config()
	switch {
	case r.URL.Path == "/v1/models" && r.Method == http.MethodGet:
		if !h.authorized(cfg, r) {
			wire.WriteError(w, wire.Chat, http.StatusUnauthorized, "invalid local API key", "authentication_error", "")
			return
		}
		h.handleModels(w, r, cfg)
		return
	case r.URL.Path == "/v1/chat/completions" || r.URL.Path == "/v1/responses" || r.URL.Path == "/v1/messages":
		if r.Method != http.MethodPost {
			h.inner.ServeHTTP(w, r)
			return
		}
		external := protocolForPath(r.URL.Path)
		if !h.authorized(cfg, r) {
			wire.WriteError(w, external, http.StatusUnauthorized, "invalid local API key", "authentication_error", "")
			return
		}
		h.handleInference(w, r, external, cfg)
		return
	default:
		h.inner.ServeHTTP(w, r)
	}
}

func (h *Handler) handleModels(w http.ResponseWriter, r *http.Request, cfg config.Config) {
	recorder := newBufferWriter()
	h.inner.ServeHTTP(recorder, r)
	if recorder.status >= 400 {
		copyBuffered(w, recorder)
		return
	}
	var payload map[string]any
	if err := json.Unmarshal(recorder.buf.Bytes(), &payload); err != nil {
		payload = map[string]any{"object": "list", "data": []any{}}
	}
	data, _ := payload["data"].([]any)
	seen := map[string]bool{}
	for _, item := range data {
		if entry, ok := item.(map[string]any); ok {
			if id, ok := entry["id"].(string); ok {
				seen[id] = true
			}
		}
	}
	created := time.Now().Unix()
	add := func(id, owner string, meta map[string]any) {
		if id == "" || seen[id] {
			return
		}
		seen[id] = true
		entry := map[string]any{"id": id, "object": "model", "created": created, "owned_by": owner}
		for key, value := range meta {
			entry[key] = value
		}
		data = append(data, entry)
	}
	for _, model := range h.keyless.Models() {
		add(model.ID, "proxy-llm/"+model.Provider, map[string]any{
			"context_window": model.ContextWindow, "max_tokens": model.MaxTokens,
			"reasoning": model.Reasoning, "tools": model.Tools, "vision": model.Vision,
		})
	}
	if h.freebuff != nil {
		for _, id := range h.freebuff.ModelIDs() {
			add(id, "proxy-llm/freebuff", nil)
		}
	}
	for alias := range cfg.Chain.Aliases {
		add(alias, "proxy-llm/chain", map[string]any{"chain": cfg.Chain.Aliases[alias]})
	}
	payload["data"] = data
	body, err := json.Marshal(payload)
	if err != nil {
		wire.WriteError(w, wire.Chat, http.StatusInternalServerError, "failed to encode model list", "server_error", "")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

func (h *Handler) handleInference(w http.ResponseWriter, r *http.Request, external wire.Protocol, cfg config.Config) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRequestBody))
	if err != nil {
		wire.WriteError(w, external, http.StatusBadRequest, "request body is too large or unreadable", "invalid_request_error", "")
		return
	}
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		wire.WriteError(w, external, http.StatusBadRequest, "request body must be a JSON object", "invalid_request_error", "")
		return
	}
	publicModel, _ := payload["model"].(string)
	publicModel = strings.TrimSpace(publicModel)
	if publicModel == "" {
		wire.WriteError(w, external, http.StatusBadRequest, "model is required", "invalid_request_error", "model")
		return
	}
	candidates := h.candidates(cfg, publicModel)
	if len(candidates) == 0 {
		// Not a chain alias, chain model or extra-provider model: hand the
		// original request to the built-in gateway.
		r.Body = io.NopCloser(bytes.NewReader(body))
		r.ContentLength = int64(len(body))
		h.inner.ServeHTTP(w, r)
		return
	}
	stream, _ := payload["stream"].(bool)
	var lastStatus int
	var lastBody []byte
	var soonest time.Time
	for _, candidate := range candidates {
		if until, parked := h.parked(candidate); parked {
			if soonest.IsZero() || until.Before(soonest) {
				soonest = until
			}
			continue
		}
		kind, ok := h.resolveKind(candidate)
		if !ok {
			continue
		}
		if !h.fits(candidate, kind, payload) {
			continue
		}
		if kind == "opencode" {
			result := h.tryInner(w, r, payload, stream, external, candidate, cfg)
			if result.success {
				return
			}
			if result.clientCanceled {
				return
			}
			if result.status == http.StatusNotFound {
				message := "model was not found in the upstream catalog"
				if len(result.bodySnippet) > 0 {
					message = snippet(result.bodySnippet, 400)
				}
				wire.WriteError(w, external, http.StatusNotFound, message, "model_not_found", "model")
				return
			}
			lastStatus, lastBody = result.status, result.bodySnippet
			h.park(candidate, result.cooldown(cfg), result.reason)
			if result.committed {
				return
			}
			continue
		}
		var result attemptResult
		skip := map[string]bool{}
		transportFailures := map[string]int{}
		totalAttempts := cfg.Chain.EgressRetries * len(cfg.FreeProxies.EgressOrder)
		if totalAttempts < 1 {
			totalAttempts = 1
		}
		if totalAttempts > 15 {
			totalAttempts = 15
		}
		for attempt := 0; attempt < totalAttempts; attempt++ {
			route, err := h.egress.Acquire(cfg.FreeProxies.EgressOrder, skip, attempt)
			if err != nil {
				break
			}
			result = h.tryProvisioned(w, r, payload, stream, external, publicModel, candidate, kind, route, cfg)
			route.Close()
			route.Report(result.status, result.bodySnippet, result.retryAfter, result.transportErr)
			if result.success {
				return
			}
			if result.clientCanceled {
				return
			}
			if result.committed {
				return
			}
			lastStatus, lastBody = result.status, result.bodySnippet
			if !result.success && !result.clientCanceled {
				h.log.Warn("chain attempt failed", "component", "chain", "model", candidate, "provider", kind, "egress", route.Kind, "egress_name", route.Name, "status", result.status, "reason", result.reason, "transport_error", result.transportErr, "error", result.errDetail)
			}
			if result.transportErr {
				transportFailures[route.Kind]++
				// WARP exits usually fail the same way for an upstream they cannot
				// reach; free proxies get one rotation before the kind is skipped.
				// Either way the next egress kind (direct) is tried in time.
				if route.Kind == "warp" || transportFailures[route.Kind] >= 2 {
					skip[route.Kind] = true
				}
			}
			if !result.retryable {
				break
			}
		}
		cooldown := result.cooldown(cfg)
		if result.status == http.StatusNotFound {
			// A missing model will not appear in a cooldown window; skip it for
			// this request only and leave it available for the next one.
			cooldown = 0
		} else {
			h.park(candidate, cooldown, result.reason)
		}
		h.log.Info("model attempt failed; switching to next model",
			"component", "chain", "model", candidate, "provider", kind, "status", result.status, "reason", result.reason, "cooldown", cooldown.Round(time.Second))
	}
	if r.Context().Err() != nil {
		return
	}
	if !soonest.IsZero() {
		if wait := time.Until(soonest); wait > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(int(wait.Seconds())+1))
		}
		wire.WriteError(w, external, http.StatusServiceUnavailable, "all models in the failover chain are cooling down after reaching their limits", "chain_exhausted", "")
		return
	}
	status := http.StatusBadGateway
	if lastStatus >= 400 {
		status = lastStatus
	}
	message := "all models in the failover chain failed"
	if len(lastBody) > 0 {
		message = fmt.Sprintf("all models in the failover chain failed (last status %d): %s", lastStatus, snippet(lastBody, 300))
	}
	wire.WriteError(w, external, status, message, "chain_exhausted", "")
}

// candidates returns the ordered public model IDs to try for publicModel, or
// nil when the built-in gateway owns the request.
func (h *Handler) candidates(cfg config.Config, publicModel string) []string {
	if order, ok := cfg.Chain.Aliases[publicModel]; ok {
		out := make([]string, 0, len(order))
		for _, candidate := range order {
			if _, ok := h.resolveKind(candidate); ok {
				out = append(out, candidate)
			}
		}
		return out
	}
	// The built-in OpenCode rotation aliases own their own failover.
	if publicModel == cfg.Rotation.SOTA.Alias || publicModel == cfg.Rotation.Sweet.Alias {
		return nil
	}
	// Without auto-failover only the extra providers are handled here; every
	// OpenCode model passes through to the built-in gateway.
	if !cfg.Chain.AutoFailoverEnabled() && !h.isExtraModel(publicModel) {
		return nil
	}
	out := []string{publicModel}
	if cfg.Chain.AutoFailoverEnabled() {
		fallback := cfg.Chain.Aliases["auto"]
		if len(fallback) == 0 {
			for _, list := range cfg.Chain.Aliases {
				fallback = list
				break
			}
		}
		added := 0
		for _, candidate := range fallback {
			if candidate == publicModel {
				continue
			}
			if _, ok := h.resolveKind(candidate); !ok {
				continue
			}
			out = append(out, candidate)
			added++
			if added >= cfg.Chain.MaxFailoverModels {
				break
			}
		}
	}
	return out
}

func (h *Handler) isExtraModel(model string) bool {
	if h.freebuff != nil && h.freebuff.HasModel(model) {
		return true
	}
	if _, ok := h.keyless.Lookup(model); ok {
		return true
	}
	if h.keyless.HasPrefix(model) || (h.freebuff != nil && strings.HasPrefix(model, "freebuff/")) {
		return true
	}
	return false
}

// resolveKind maps a public candidate ID to its provider kind.
func (h *Handler) resolveKind(candidate string) (string, bool) {
	if h.freebuff != nil && h.freebuff.HasModel(candidate) {
		return "freebuff", true
	}
	if _, ok := h.keyless.Lookup(candidate); ok {
		return "keyless", true
	}
	// Prefixed ids that are unknown right now (catalog still loading) are
	// skipped, so they do not accidentally reach the OpenCode gateway.
	for _, prefix := range []string{"freebuff/", "kilo/", "llm7/", "ovh/", "pollinations/", "flm/", "apiaifree/", "horde/"} {
		if strings.HasPrefix(candidate, prefix) {
			return "", false
		}
	}
	return "opencode", true
}

// fits drops a keyless model that cannot serve the request's tools or images.
func (h *Handler) fits(candidate, kind string, payload map[string]any) bool {
	if kind != "keyless" {
		return true
	}
	model, ok := h.keyless.Lookup(candidate)
	if !ok {
		return false
	}
	if tools, _ := payload["tools"].([]any); len(tools) > 0 && !model.Tools {
		return false
	}
	if !model.Vision && payloadHasImage(payload) {
		return false
	}
	return true
}

func payloadHasImage(payload map[string]any) bool {
	if messages, ok := payload["messages"].([]any); ok {
		for _, message := range messages {
			entry, _ := message.(map[string]any)
			content, _ := entry["content"].([]any)
			for _, part := range content {
				item, _ := part.(map[string]any)
				if kind, _ := item["type"].(string); kind == "image_url" || kind == "image" || kind == "input_image" {
					return true
				}
			}
		}
	}
	if input, ok := payload["input"].([]any); ok {
		for _, part := range input {
			item, _ := part.(map[string]any)
			if kind, _ := item["type"].(string); kind == "input_image" || kind == "image_url" {
				return true
			}
		}
	}
	return false
}

func (h *Handler) parked(model string) (time.Time, bool) {
	h.cooldownMu.Lock()
	defer h.cooldownMu.Unlock()
	until, ok := h.cooldowns[model]
	if !ok {
		return time.Time{}, false
	}
	if !time.Now().Before(until) {
		delete(h.cooldowns, model)
		return time.Time{}, false
	}
	return until, true
}

func (h *Handler) park(model string, duration time.Duration, reason string) {
	if duration <= 0 {
		return
	}
	h.cooldownMu.Lock()
	defer h.cooldownMu.Unlock()
	until := time.Now().Add(duration)
	if until.After(h.cooldowns[model]) {
		h.cooldowns[model] = until
	}
}

// ---- attempt results ----

type attemptResult struct {
	success        bool
	committed      bool
	clientCanceled bool
	status         int
	retryable      bool
	transportErr   bool
	retryAfter     time.Duration
	reason         string
	errDetail      string
	bodySnippet    []byte
}

const (
	quotaCooldownFloor   = 5 * time.Minute
	cooldownCeiling      = 15 * time.Minute
	transientCooldownMin = 30 * time.Second
	transientCooldownMax = 60 * time.Second
)

// cooldown returns how long a failed model stays parked. A quota or
// rate-limit failure parks the model for at least five minutes, longer when
// the upstream sends a Retry-After hint. Other failures use the configured
// model_cooldown_seconds clamped to 30-60 seconds. Retry-After wins over the
// base value and the result is capped at 15 minutes.
func (r attemptResult) cooldown(cfg config.Config) time.Duration {
	var base time.Duration
	if r.reason == "quota_or_rate_limit" {
		base = quotaCooldownFloor
	} else {
		base = time.Duration(cfg.Chain.ModelCooldownSeconds) * time.Second
		if base < transientCooldownMin {
			base = transientCooldownMin
		}
		if base > transientCooldownMax {
			base = transientCooldownMax
		}
	}
	if r.retryAfter > base {
		base = r.retryAfter
	}
	if base > cooldownCeiling {
		base = cooldownCeiling
	}
	return base
}

var retryAfterBody = regexp.MustCompile(`(?i)retry[- ]?after[:= ]+(\d+)\s*(?:seconds|sec|s\b)?`)

func parseRetryAfter(value string) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(value); err == nil && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	if at, err := http.ParseTime(value); err == nil && at.After(time.Now()) {
		return time.Until(at)
	}
	return 0
}

func retryAfterFromBody(body []byte) time.Duration {
	match := retryAfterBody.FindSubmatch(body)
	if len(match) == 2 {
		if seconds, err := strconv.Atoi(string(match[1])); err == nil && seconds > 0 {
			return time.Duration(seconds) * time.Second
		}
	}
	return 0
}

// classifyFailure fills retryable/retryAfter/reason from a non-2xx status.
func classifyFailure(result *attemptResult, status int, header http.Header, body []byte) {
	result.status = status
	result.bodySnippet = snippetBytes(body, 2048)
	if retryAfter := parseRetryAfter(header.Get("Retry-After")); retryAfter > 0 {
		result.retryAfter = retryAfter
	} else if retryAfter := retryAfterFromBody(body); retryAfter > 0 {
		result.retryAfter = retryAfter
	}
	lower := strings.ToLower(string(body))
	quota := status == http.StatusTooManyRequests || status == http.StatusPaymentRequired ||
		strings.Contains(lower, "quota") || strings.Contains(lower, "rate limit") || strings.Contains(lower, "rate_limit") ||
		strings.Contains(lower, "free usage limit") || strings.Contains(lower, "usage limit") || strings.Contains(lower, "credit")
	result.reason = fmt.Sprintf("http_%d", status)
	if quota {
		result.reason = "quota_or_rate_limit"
	}
	switch {
	case status == http.StatusTooManyRequests || status == http.StatusRequestTimeout || status == http.StatusForbidden || status == http.StatusUnauthorized || status == http.StatusPaymentRequired || status >= 500:
		result.retryable = true
	default:
		result.retryable = false
	}
}

// tryInner calls the built-in OpenCode gateway for an OpenCode model and
// captures the response until it is clearly successful (or starts streaming),
// so a rate-limited reply can still fail over to the next chain model.
func (h *Handler) tryInner(w http.ResponseWriter, r *http.Request, payload map[string]any, stream bool, external wire.Protocol, candidate string, cfg config.Config) attemptResult {
	clone := make(map[string]any, len(payload))
	for key, value := range payload {
		clone[key] = value
	}
	clone["model"] = candidate
	encoded, err := json.Marshal(clone)
	if err != nil {
		return attemptResult{status: http.StatusBadRequest, reason: "encode_error"}
	}
	req := r.Clone(r.Context())
	req.Body = io.NopCloser(bytes.NewReader(encoded))
	req.ContentLength = int64(len(encoded))
	req.Header = r.Header.Clone()
	req.Header.Set("Content-Type", "application/json")
	capture := newStreamCaptureWriter(w, stream)
	h.inner.ServeHTTP(capture, req)
	if capture.committed {
		result := attemptResult{success: capture.failedAtStart == false, committed: true, status: capture.status}
		if capture.failedAtStart {
			result.success = false
			result.reason = "upstream_stream_error"
		}
		return result
	}
	if capture.status == 0 {
		return attemptResult{status: http.StatusBadGateway, retryable: false, reason: "empty_upstream_response"}
	}
	if capture.status >= 200 && capture.status < 300 {
		if capture.failedAtStart {
			body := capture.buf.Bytes()
			result := attemptResult{status: http.StatusBadGateway, retryable: false, reason: "upstream_stream_error"}
			classifyFailure(&result, http.StatusBadGateway, capture.header, body)
			result.retryable = false
			return result
		}
		if err := copyBuffered(w, capture.bufferWriter); err != nil {
			return attemptResult{status: http.StatusBadGateway, reason: "client_write_error"}
		}
		return attemptResult{success: true, status: capture.status}
	}
	body := capture.buf.Bytes()
	result := attemptResult{status: capture.status}
	classifyFailure(&result, capture.status, capture.header, body)
	// The built-in gateway already rotated its own keys, proxies and WARP exits
	// inside the request; a further egress retry would just repeat it.
	result.retryable = false
	if r.Context().Err() != nil {
		result.clientCanceled = true
	}
	return result
}

// tryProvisioned sends the request to a keyless or Freebuff model through one
// egress route and relays a successful response to the client.
func (h *Handler) tryProvisioned(w http.ResponseWriter, r *http.Request, payload map[string]any, stream bool, external wire.Protocol, publicModel, candidate, kind string, route *egress.Route, cfg config.Config) attemptResult {
	timeout := time.Duration(cfg.Retry.TimeoutSeconds) * time.Second
	if route.Kind == "free_proxy" && timeout > 15*time.Second {
		// Dead public proxies must not hold the request for the full upstream
		// timeout; the attempt is retried on another exit or the direct path.
		timeout = 15 * time.Second
	}
	attemptCtx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()

	if kind == "freebuff" {
		payloadCopy := make(map[string]any, len(payload))
		for key, value := range payload {
			payloadCopy[key] = value
		}
		payloadCopy["model"] = candidate
		chatPayload, err := wire.PrepareRequest(external, wire.Chat, payloadCopy, cfg.Providers.Freebuff.BaseURL)
		if err != nil {
			return attemptResult{status: http.StatusBadRequest, reason: "request_conversion_error"}
		}
		resp, err := h.freebuff.Chat(attemptCtx, route.Client(), candidate, chatPayload)
		if err != nil {
			return convertError(err, r)
		}
		return h.relayChatResponse(w, r, attemptCtx, external, stream, publicModel, candidate, resp, kind, route, cfg)
	}

	model, ok := h.keyless.Lookup(candidate)
	if !ok {
		return attemptResult{status: http.StatusNotFound, reason: "unknown_model"}
	}
	chatPayload, err := wire.PrepareRequest(external, wire.Chat, payload, cfg.Providers.Kilo.BaseURL)
	if err != nil {
		return attemptResult{status: http.StatusBadRequest, reason: "request_conversion_error"}
	}
	chatPayload["model"] = model.UpstreamID
	chatPayload["stream"] = stream
	endpoint, headers, transform, reportKey := h.keyless.Endpoint(model)
	if endpoint == "" {
		return attemptResult{status: http.StatusBadGateway, reason: "provider_not_configured"}
	}
	if transform != nil {
		transform(chatPayload)
	}
	encoded, err := json.Marshal(chatPayload)
	if err != nil {
		return attemptResult{status: http.StatusBadRequest, reason: "encode_error"}
	}
	req, err := http.NewRequestWithContext(attemptCtx, http.MethodPost, endpoint, bytes.NewReader(encoded))
	if err != nil {
		return attemptResult{status: http.StatusBadGateway, reason: "request_error"}
	}
	for key, values := range headers {
		for _, value := range values {
			req.Header.Add(key, value)
		}
	}
	resp, err := route.Client().Do(req)
	if err != nil {
		result := convertError(err, r)
		result.transportErr = true
		result.retryable = true
		result.errDetail = err.Error()
		return result
	}
	if reportKey != nil {
		reportKey(resp.StatusCode, parseRetryAfter(resp.Header.Get("Retry-After")))
	}
	return h.relayChatResponse(w, r, attemptCtx, external, stream, publicModel, candidate, resp, kind, route, cfg)
}

func convertError(err error, r *http.Request) attemptResult {
	var waiting *freebuff.WaitingError
	if errors.As(err, &waiting) {
		return attemptResult{status: http.StatusServiceUnavailable, reason: "waiting_room", retryAfter: waiting.RetryAfter, retryable: false}
	}
	var unknown *freebuff.UnknownModelError
	if errors.As(err, &unknown) {
		return attemptResult{status: http.StatusNotFound, reason: "unknown_model", retryable: false}
	}
	if r.Context().Err() != nil {
		return attemptResult{status: 499, reason: "client_canceled", clientCanceled: true}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return attemptResult{status: http.StatusGatewayTimeout, reason: "timeout", retryable: true, transportErr: true}
	}
	return attemptResult{status: http.StatusBadGateway, reason: "upstream_request_failed", retryable: true, transportErr: true}
}

// relayChatResponse handles a 2xx/error response from an OpenAI-Chat upstream.
func (h *Handler) relayChatResponse(w http.ResponseWriter, r *http.Request, attemptCtx context.Context, external wire.Protocol, stream bool, publicModel, candidate string, resp *http.Response, kind string, route *egress.Route, cfg config.Config) attemptResult {
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		result := attemptResult{}
		classifyFailure(&result, resp.StatusCode, resp.Header, body)
		return result
	}
	if stream {
		timeout := 45 * time.Second
		if seconds := cfg.Performance.FirstEventTimeoutSeconds; seconds > 0 {
			timeout = time.Duration(seconds) * time.Second
		}
		body, pre, err := peekFirstEvent(resp.Body, timeout)
		if err != nil {
			if attemptCtx.Err() != nil && r.Context().Err() != nil {
				return attemptResult{status: 499, reason: "client_canceled", clientCanceled: true}
			}
			lower := strings.ToLower(err.Error())
			result := attemptResult{status: http.StatusBadGateway, reason: "stream_prelude_error", retryable: true, transportErr: true}
			if strings.Contains(lower, "quota") || strings.Contains(lower, "rate limit") || strings.Contains(lower, "limit") {
				result.reason = "quota_or_rate_limit"
				result.status = http.StatusTooManyRequests
			}
			if errors.Is(err, context.DeadlineExceeded) {
				result.status = http.StatusGatewayTimeout
				result.reason = "first_event_timeout"
			}
			return result
		}
		streamReader := io.MultiReader(bytes.NewReader(pre), body)
		headers := w.Header()
		headers.Set("Content-Type", "text/event-stream; charset=utf-8")
		headers.Set("Cache-Control", "no-cache")
		headers.Set("X-Accel-Buffering", "no")
		headers.Set("X-Resolved-Model", candidate)
		headers.Set("X-Proxy-LLM-Provider", detailProvider(kind, candidate))
		headers.Set("X-Proxy-LLM-Egress", route.Kind)
		w.WriteHeader(http.StatusOK)
		_, _, _ = wire.TranscodeStream(r.Context(), w, streamReader, wire.Chat, external, publicModel)
		return attemptResult{success: true, committed: true, status: http.StatusOK}
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, (128<<20)+1))
	if err != nil {
		return attemptResult{status: http.StatusBadGateway, reason: "response_read_error", retryable: true, transportErr: true}
	}
	if len(body) > 128<<20 {
		return attemptResult{status: http.StatusBadGateway, reason: "response_too_large"}
	}
	var document map[string]any
	if err := json.Unmarshal(body, &document); err != nil {
		return attemptResult{status: http.StatusBadGateway, reason: "invalid_response", retryable: true}
	}
	if _, hasError := document["error"]; hasError {
		if _, hasChoices := document["choices"]; !hasChoices {
			result := attemptResult{}
			classifyFailure(&result, http.StatusBadGateway, resp.Header, body)
			result.retryable = true
			return result
		}
	}
	if external != wire.Chat {
		converted, err := wire.ConvertResponse(wire.Chat, external, body)
		if err != nil {
			return attemptResult{status: http.StatusBadGateway, reason: "response_conversion_error", retryable: true}
		}
		body = converted
	}
	body = wire.RenameResponseModel(body, candidate, publicModel)
	headers := w.Header()
	headers.Set("Content-Type", "application/json")
	headers.Set("X-Resolved-Model", candidate)
	headers.Set("X-Proxy-LLM-Provider", detailProvider(kind, candidate))
	headers.Set("X-Proxy-LLM-Egress", route.Kind)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
	return attemptResult{success: true, status: http.StatusOK}
}

func detailProvider(kind, candidate string) string {
	if kind == "keyless" {
		switch {
		case strings.HasPrefix(candidate, "kilo/"):
			return "kilo"
		case strings.HasPrefix(candidate, "llm7/"):
			return "llm7"
		case strings.HasPrefix(candidate, "ovh/"):
			return "ovh"
		case strings.HasPrefix(candidate, "pollinations/"):
			return "pollinations"
		case strings.HasPrefix(candidate, "flm/"):
			return "flm"
		case strings.HasPrefix(candidate, "apiaifree/"):
			return "apiaifree"
		case strings.HasPrefix(candidate, "horde/"):
			return "horde"
		}
	}
	return kind
}

func snippet(body []byte, limit int) string {
	text := strings.TrimSpace(string(body))
	if len(text) > limit {
		text = text[:limit]
	}
	return text
}

func snippetBytes(body []byte, limit int) []byte {
	if len(body) > limit {
		return body[:limit]
	}
	return body
}

// ---- SSE first-event peek ----

type lineMessage struct {
	line string
	err  error
}

type lineStream struct {
	ch     chan lineMessage
	body   io.ReadCloser
	buf    []byte
	closed sync.Once
}

func newLineStream(body io.ReadCloser) *lineStream {
	ls := &lineStream{ch: make(chan lineMessage, 32), body: body}
	go func() {
		reader := bufio.NewReaderSize(body, 64*1024)
		for {
			line, err := reader.ReadString('\n')
			if line != "" {
				ls.ch <- lineMessage{line: line}
			}
			if err != nil {
				ls.ch <- lineMessage{err: err}
				close(ls.ch)
				return
			}
		}
	}()
	return ls
}

func (l *lineStream) Read(p []byte) (int, error) {
	if len(l.buf) > 0 {
		n := copy(p, l.buf)
		l.buf = l.buf[n:]
		return n, nil
	}
	msg, ok := <-l.ch
	if !ok {
		return 0, io.EOF
	}
	if msg.line != "" {
		l.buf = []byte(msg.line)
		if len(msg.line) > 0 && msg.line[len(msg.line)-1] != '\n' {
			l.buf = append(l.buf, '\n')
		}
	}
	if msg.err != nil {
		if msg.err == io.EOF {
			if len(l.buf) == 0 {
				return 0, io.EOF
			}
		} else if len(l.buf) == 0 {
			return 0, msg.err
		}
	}
	if len(l.buf) == 0 {
		return l.Read(p)
	}
	n := copy(p, l.buf)
	l.buf = l.buf[n:]
	return n, nil
}

func (l *lineStream) Close() error {
	var err error
	l.closed.Do(func() { err = l.body.Close() })
	return err
}

var errStreamErrorFrame = errors.New("upstream stream started with an error frame")

// peekFirstEvent waits for the first SSE data line and checks whether it is an
// error envelope. The returned reader replays the consumed prelude.
func peekFirstEvent(body io.ReadCloser, timeout time.Duration) (io.ReadCloser, []byte, error) {
	stream := newLineStream(body)
	var pre bytes.Buffer
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		select {
		case <-deadline.C:
			stream.Close()
			return nil, nil, context.DeadlineExceeded
		case msg, ok := <-stream.ch:
			if !ok {
				if pre.Len() == 0 {
					return nil, nil, io.ErrUnexpectedEOF
				}
				return stream, pre.Bytes(), nil
			}
			if msg.err != nil {
				if msg.err != io.EOF {
					stream.Close()
					return nil, nil, msg.err
				}
				if pre.Len() == 0 {
					return nil, nil, io.ErrUnexpectedEOF
				}
				return stream, pre.Bytes(), nil
			}
			pre.WriteString(msg.line)
			trimmed := strings.TrimSpace(msg.line)
			if strings.HasPrefix(trimmed, "event:") && strings.Contains(strings.ToLower(trimmed), "error") {
				stream.Close()
				return nil, nil, errStreamErrorFrame
			}
			if strings.HasPrefix(trimmed, "data:") {
				data := strings.TrimSpace(strings.TrimPrefix(trimmed, "data:"))
				if data == "[DONE]" {
					continue
				}
				lower := strings.ToLower(data)
				if strings.Contains(lower, `"error"`) && !strings.Contains(lower, `"choices"`) {
					stream.Close()
					return nil, nil, fmt.Errorf("%w: %s", errStreamErrorFrame, snippet([]byte(data), 300))
				}
				return stream, pre.Bytes(), nil
			}
		}
	}
}

// ---- capture writers ----

type bufferWriter struct {
	header http.Header
	status int
	buf    bytes.Buffer
}

func newBufferWriter() *bufferWriter {
	return &bufferWriter{header: http.Header{}}
}

func (b *bufferWriter) Header() http.Header { return b.header }
func (b *bufferWriter) WriteHeader(code int) {
	if b.status == 0 {
		b.status = code
	}
}
func (b *bufferWriter) Write(p []byte) (int, error) {
	if b.status == 0 {
		b.status = http.StatusOK
	}
	return b.buf.Write(p)
}

func copyBuffered(dst http.ResponseWriter, b *bufferWriter) error {
	for key, values := range b.header {
		dst.Header().Del(key)
		for _, value := range values {
			dst.Header().Add(key, value)
		}
	}
	status := b.status
	if status == 0 {
		status = http.StatusOK
	}
	dst.WriteHeader(status)
	_, err := dst.Write(b.buf.Bytes())
	return err
}

// streamCaptureWriter wraps the real ResponseWriter for a call to the built-in
// gateway. A 2xx non-stream reply is buffered until the handler returns; a 2xx
// SSE reply is held until its first non-error data frame, then passed through.
// Non-2xx replies stay buffered so the chain can fail over to another model.
type streamCaptureWriter struct {
	*bufferWriter
	dst           http.ResponseWriter
	isStream      bool
	committed     bool
	failedAtStart bool
}

func newStreamCaptureWriter(dst http.ResponseWriter, stream bool) *streamCaptureWriter {
	return &streamCaptureWriter{bufferWriter: newBufferWriter(), dst: dst, isStream: stream}
}

func (c *streamCaptureWriter) Write(p []byte) (int, error) {
	if c.status == 0 {
		c.status = http.StatusOK
	}
	if c.committed {
		return c.dst.Write(p)
	}
	if c.status >= 400 {
		return c.buf.Write(p)
	}
	contentType := strings.ToLower(c.header.Get("Content-Type"))
	if c.isStream || strings.Contains(contentType, "text/event-stream") {
		c.buf.Write(p)
		if c.failedAtStart {
			return len(p), nil
		}
		if preludeHasError(c.buf.Bytes()) {
			c.failedAtStart = true
			return len(p), nil
		}
		if preludeReady(c.buf.Bytes()) {
			c.commit()
		}
		return len(p), nil
	}
	return c.buf.Write(p)
}

func (c *streamCaptureWriter) commit() {
	if c.committed {
		return
	}
	for key, values := range c.header {
		c.dst.Header().Del(key)
		for _, value := range values {
			c.dst.Header().Add(key, value)
		}
	}
	c.dst.WriteHeader(c.status)
	c.committed = true
	if c.buf.Len() > 0 {
		_, _ = c.dst.Write(c.buf.Bytes())
		c.buf.Reset()
	}
	if flusher, ok := c.dst.(http.Flusher); ok {
		flusher.Flush()
	}
}

func (c *streamCaptureWriter) Flush() {
	if c.committed {
		if flusher, ok := c.dst.(http.Flusher); ok {
			flusher.Flush()
		}
	}
}

func preludeHasError(data []byte) bool {
	text := string(data)
	for _, block := range strings.Split(text, "\n\n") {
		trimmed := strings.TrimSpace(block)
		if strings.HasPrefix(trimmed, "event:") && strings.Contains(strings.ToLower(trimmed), "error") {
			return true
		}
		for _, line := range strings.Split(trimmed, "\n") {
			line = strings.TrimSpace(line)
			if !strings.HasPrefix(line, "data:") {
				continue
			}
			payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			if payload == "" || payload == "[DONE]" {
				continue
			}
			lower := strings.ToLower(payload)
			if strings.Contains(lower, `"error"`) && !strings.Contains(lower, `"choices"`) && !strings.Contains(lower, `"content"`) {
				return true
			}
			return false
		}
	}
	return false
}

func preludeReady(data []byte) bool {
	text := string(data)
	for _, line := range strings.Split(text, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "data:") {
			payload := strings.TrimSpace(strings.TrimPrefix(trimmed, "data:"))
			if payload != "" && payload != "[DONE]" {
				return true
			}
		}
	}
	return false
}
