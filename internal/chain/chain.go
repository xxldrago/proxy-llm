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
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"opencode2api/internal/config"
	"opencode2api/internal/egress"
	"opencode2api/internal/failure"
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

	stateMu sync.Mutex
	states  map[cooldownKey]*pairState

	providerBackoff providerBackoffConfig
	breakers        map[string]*providerBreaker

	statsMu sync.Mutex
	stats   map[string]*modelStat
}

// cooldownKey scopes a cooldown to one model and one egress exit or credential.
// A rate limit on one WARP exit, proxy or API key must not park the model for
// every other exit and key.
type cooldownKey struct {
	model string
	scope string
}

// pairState tracks the cooldown of one cooldownKey. While probing is true one
// request owns the half-open probe and parallel requests wait for its outcome
// instead of sending duplicate attempts to the same failing model/egress pair.
type pairState struct {
	until    time.Time
	probing  bool
	done     chan struct{}
	failures int
}

type attemptPermit int

const (
	permitNormal attemptPermit = iota
	permitProbe
	permitParked
	permitCanceled
)

const opencodeScope = "opencode"

// providerBackoffConfig is the parsed per-provider circuit breaker. A zero
// threshold leaves the breaker disabled (the previous behavior).
type providerBackoffConfig struct {
	threshold int
	base      time.Duration
	max       time.Duration
}

// providerBreaker tracks consecutive failures of one keyless provider. A
// tripped breaker opens for an exponentially growing window; once it expires,
// exactly one request probes the provider while the rest skip it.
type providerBreaker struct {
	consecutive int
	strikes     int
	until       time.Time
	probing     bool
	done        chan struct{}
}

type providerOutcome int

const (
	providerSuccess providerOutcome = iota
	providerNeutral
	providerFailure
)

const (
	modelStatsWindow     = 10 * time.Minute
	modelStatsMaxSamples = 32
)

type modelSample struct {
	at      time.Time
	ok      bool
	latency time.Duration
	penalty bool
}

type modelStat struct {
	samples []modelSample
}

// recordModelAttempt keeps a short rolling history per public model. The
// adaptive ordering uses it to move models with frequent 429s, timeouts or
// transport errors below healthy ones while keeping untested models neutral.
func (h *Handler) recordModelAttempt(model string, result attemptResult, latency time.Duration) {
	if model == "" || result.clientCanceled {
		return
	}
	switch result.reason {
	case "deterministic_client_rejection", "capability_mismatch", "request_conversion_error", "encode_error", "request_error", "provider_not_configured":
		return
	}
	now := time.Now()
	sample := modelSample{
		at:      now,
		ok:      result.success,
		penalty: result.reason == "quota_or_rate_limit" || result.reason == "ip_blocked" || result.transportErr || result.reason == "timeout" || result.reason == "first_event_timeout",
	}
	if result.success {
		sample.latency = latency
	}
	h.statsMu.Lock()
	if h.stats == nil {
		h.stats = map[string]*modelStat{}
	}
	st := h.stats[model]
	if st == nil {
		st = &modelStat{}
		h.stats[model] = st
	}
	cutoff := now.Add(-modelStatsWindow)
	kept := st.samples[:0]
	for _, old := range st.samples {
		if old.at.After(cutoff) {
			kept = append(kept, old)
		}
	}
	st.samples = append(kept, sample)
	if len(st.samples) > modelStatsMaxSamples {
		st.samples = st.samples[len(st.samples)-modelStatsMaxSamples:]
	}
	h.statsMu.Unlock()
}

// modelScore ranks a model from recent samples. Untested models score 0, a
// healthy fast model scores near 1, and models with repeated failures/429s or
// slow answers score below zero.
func (h *Handler) modelScore(model string, now time.Time) float64 {
	h.statsMu.Lock()
	defer h.statsMu.Unlock()
	st := h.stats[model]
	if st == nil {
		return 0
	}
	cutoff := now.Add(-modelStatsWindow)
	total, success, penalty, latCount := 0, 0, 0, 0
	var latSum time.Duration
	for _, sample := range st.samples {
		if sample.at.Before(cutoff) {
			continue
		}
		total++
		if sample.ok {
			success++
			if sample.latency > 0 {
				latSum += sample.latency
				latCount++
			}
		} else if sample.penalty {
			penalty++
		}
	}
	if total == 0 {
		return 0
	}
	score := float64(success-(total-success)) / float64(total)
	score -= 0.75 * float64(penalty) / float64(total)
	if latCount > 0 {
		avg := time.Duration(int64(latSum) / int64(latCount))
		latPenalty := avg.Seconds() / 30.0
		if latPenalty > 1 {
			latPenalty = 1
		}
		score -= 0.15 * latPenalty
	}
	return score
}

// orderCandidates sorts candidates by recent health and speed. Equal scores
// keep their configured order, so adaptive ordering only moves models with
// real evidence.
func (h *Handler) orderCandidates(candidates []string) {
	if len(candidates) < 2 {
		return
	}
	now := time.Now()
	type ranked struct {
		id    string
		score float64
	}
	items := make([]ranked, 0, len(candidates))
	for _, candidate := range candidates {
		items = append(items, ranked{id: candidate, score: h.modelScore(candidate, now)})
	}
	sort.SliceStable(items, func(i, j int) bool { return items[i].score > items[j].score })
	for i, item := range items {
		candidates[i] = item.id
	}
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
		manager: manager,
		inner:   manager.Handler(),
		log:     logger,
		egress: egress.NewWithOptions(manager.WarpPool, proxies, egress.Options{
			FailureCooldown:       time.Duration(cfg.Performance.FailureCooldownSeconds) * time.Second,
			FreeTierBlock:         time.Duration(cfg.Performance.FreeTierBlockSeconds) * time.Second,
			ResponseHeaderTimeout: cfg.Performance.AttemptTimeout(time.Duration(cfg.Retry.TimeoutSeconds) * time.Second),
			RelayURLs:             cfg.Relay.ActiveURLs(),
			RelayTargets:          cfg.Relay.AllowedTargets,
			Logger:                logger,
		}),
		proxies:         proxies,
		keyless:         keyless.New(cfg.Providers, logger),
		freebuff:        fb,
		states:          map[cooldownKey]*pairState{},
		providerBackoff: providerBackoffFromConfig(cfg.Chain.ProviderBackoff),
		breakers:        map[string]*providerBreaker{},
	}
}

func providerBackoffFromConfig(cfg *config.ProviderBackoffConfig) providerBackoffConfig {
	if cfg == nil {
		return providerBackoffConfig{}
	}
	return providerBackoffConfig{
		threshold: cfg.Threshold,
		base:      time.Duration(cfg.BaseSeconds) * time.Second,
		max:       time.Duration(cfg.MaxSeconds) * time.Second,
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
	_, publicIsAlias := cfg.Chain.Aliases[publicModel]
	var lastStatus int
	var lastBody []byte
	var soonest time.Time
	recordSoonest := func(until time.Time) {
		if !until.IsZero() && (soonest.IsZero() || until.Before(soonest)) {
			soonest = until
		}
	}
	for index, candidate := range candidates {
		kind, ok := h.resolveKind(candidate)
		if !ok {
			continue
		}
		if kind == "keyless" {
			if !h.keyless.IsAlive(candidate) {
				recordSoonest(h.keyless.DeadUntil(candidate))
				continue
			}
			// A fallback model (or an alias target) that cannot fit the
			// estimated prompt plus requested output is skipped before any
			// upstream request is spent on it.
			if index > 0 || publicIsAlias {
				if model, found := h.keyless.Lookup(candidate); found && !modelFitsContext(model, payload) {
					h.log.Debug("skipping keyless candidate whose context window is too small", "component", "chain", "model", candidate, "context_window", model.ContextWindow)
					continue
				}
			}
		}
		if !h.fits(candidate, kind, payload) {
			continue
		}
		started := time.Now()
		if kind == "opencode" {
			key := cooldownKey{model: candidate, scope: opencodeScope}
			permit, until := h.enterAttempt(r.Context(), key)
			switch permit {
			case permitParked:
				recordSoonest(until)
				continue
			case permitCanceled:
				return
			}
			probe := permit == permitProbe
			onCommit := func() {
				if probe {
					h.finishProbe(key, 0)
				}
			}
			result := h.tryInner(w, r, payload, stream, external, candidate, cfg, onCommit)
			h.recordModelAttempt(candidate, result, time.Since(started))
			if result.success {
				if probe {
					h.finishProbe(key, 0)
				}
				return
			}
			if result.clientCanceled {
				if probe {
					h.finishProbe(key, 0)
				}
				return
			}
			if result.status == http.StatusNotFound {
				if probe {
					h.finishProbe(key, 0)
				}
				message := "model was not found in the upstream catalog"
				if len(result.bodySnippet) > 0 {
					message = snippet(result.bodySnippet, 400)
				}
				wire.WriteError(w, external, http.StatusNotFound, message, "model_not_found", "model")
				return
			}
			if result.reason == "deterministic_client_rejection" {
				if probe {
					h.finishProbe(key, 0)
				}
				// An alias target that is too small for the request is a bad
				// chain selection, not a client error: try the next model.
				if !(result.contextLength && (publicIsAlias || index > 0)) {
					writeClientRejection(w, external, result.status, result.bodySnippet)
					return
				}
				lastStatus, lastBody = result.status, result.bodySnippet
				h.log.Info("model context window too small; switching to next model",
					"component", "chain", "model", candidate, "provider", kind, "status", result.status, "reason", "context_length_exceeded")
				continue
			}
			lastStatus, lastBody = result.status, result.bodySnippet
			cooldown := result.cooldown(cfg)
			if probe {
				h.finishProbe(key, cooldown)
			} else {
				h.park(key, cooldown, result.reason)
			}
			h.log.Info("model attempt failed; switching to next model",
				"component", "chain", "model", candidate, "provider", kind, "scope", key.scope, "status", result.status, "reason", result.reason, "cooldown", cooldown.Round(time.Second))
			if result.committed {
				return
			}
			continue
		}

		// Keyless providers and Freebuff: apply the optional provider circuit
		// breaker and walk fresh egress exits within one request.
		provider := h.providerForCandidate(candidate, kind)
		permit, until := h.enterProvider(r.Context(), provider)
		switch permit {
		case permitParked:
			recordSoonest(until)
			continue
		case permitCanceled:
			return
		}
		providerProbe := permit == permitProbe
		providerFinished := false
		providerRecorded := false
		finishProviderSuccess := func() {
			if providerFinished {
				return
			}
			providerFinished = true
			providerRecorded = true
			h.finishProvider(provider, providerProbe, providerSuccess)
		}
		finishProviderNeutral := func() {
			if providerFinished {
				return
			}
			providerFinished = true
			providerRecorded = true
			h.finishProvider(provider, providerProbe, providerNeutral)
		}
		recordProviderFailure := func(reason string, status int) bool {
			if providerFinished {
				return false
			}
			providerRecorded = true
			pause, tripped := h.finishProvider(provider, providerProbe, providerFailure)
			if tripped {
				providerFinished = true
				h.log.Warn("provider circuit breaker opened", "component", "chain", "provider", provider, "model", candidate, "status", status, "reason", reason, "paused_for", pause.Round(time.Second))
			}
			return tripped
		}

		var result attemptResult
		tried := map[string]bool{}
		transportFailures := map[string]int{}
		skipKind := map[string]bool{}
		anyAttempt := false
		stopAll := false
		order := cfg.FreeProxies.EgressOrder
		if len(order) == 0 {
			order = []string{"direct"}
		}
		for _, routeKind := range order {
			if stopAll {
				break
			}
			if skipKind[routeKind] {
				continue
			}
			budget := cfg.Chain.EgressRetries
			if budget < 1 {
				budget = 1
			}
			if routeKind == "direct" {
				budget = 1
			}
			for attempt := 0; attempt < budget; attempt++ {
				if r.Context().Err() != nil {
					if providerProbe && !providerFinished {
						h.cancelProviderAttempt(provider, providerProbe)
					}
					return
				}
				route, err := h.egress.AcquireKind(routeKind, tried)
				if err != nil {
					// No fresh exit of this kind is left (or no egress at
					// all): this is not an upstream limit and must not park
					// the model.
					break
				}
				tried[route.Key()] = true
				prepared, prepErr := h.prepareProvisioned(payload, stream, external, candidate, kind, cfg)
				if prepErr != nil {
					route.Close()
					result = *prepErr
					lastStatus, lastBody = result.status, result.bodySnippet
					finishProviderNeutral()
					if result.reason == "request_conversion_error" || result.reason == "encode_error" {
						writeClientRejection(w, external, result.status, result.bodySnippet)
						return
					}
					stopAll = true
					break
				}
				key := cooldownKey{model: candidate, scope: scopeForRoute(route, prepared.credential)}
				pairPermit, pairUntil := h.enterAttempt(r.Context(), key)
				switch pairPermit {
				case permitParked:
					route.Close()
					recordSoonest(pairUntil)
					continue
				case permitCanceled:
					route.Close()
					if providerProbe && !providerFinished {
						h.cancelProviderAttempt(provider, providerProbe)
					}
					return
				}
				pairProbe := pairPermit == permitProbe
				anyAttempt = true
				onCommit := func() {
					if pairProbe {
						h.finishProbe(key, 0)
					}
				}
				result = h.tryPrepared(w, r, prepared, stream, external, publicModel, candidate, route, cfg, onCommit)
				route.Close()
				route.Report(result.status, result.bodySnippet, result.retryAfter, result.transportErr)
				if result.success {
					if pairProbe {
						h.finishProbe(key, 0)
					}
					if kind == "keyless" {
						h.keyless.ReportSuccess(candidate)
					}
					finishProviderSuccess()
					h.recordModelAttempt(candidate, result, time.Since(started))
					return
				}
				if result.clientCanceled {
					if pairProbe {
						h.finishProbe(key, 0)
					}
					if providerProbe && !providerFinished {
						h.cancelProviderAttempt(provider, providerProbe)
					}
					return
				}
				if result.reason == "model_not_found" || result.reason == "unknown_model" {
					if kind == "keyless" {
						h.keyless.ReportDead(candidate)
					}
				}
				if result.reason == "capability_mismatch" {
					// The model lacks tools/vision for this request; another
					// model can still serve it and the provider is healthy.
					if pairProbe {
						h.finishProbe(key, 0)
					}
					finishProviderNeutral()
					lastStatus, lastBody = result.status, result.bodySnippet
					h.log.Info("model does not support the requested capability; switching to next model",
						"component", "chain", "model", candidate, "provider", kind, "status", result.status, "reason", result.reason)
					stopAll = true
					break
				}
				if result.reason == "deterministic_client_rejection" {
					if result.contextLength && (publicIsAlias || index > 0) {
						// A smaller fallback (or alias target) cannot hold the
						// request; try the next model instead of returning 400.
						if pairProbe {
							h.finishProbe(key, 0)
						}
						finishProviderNeutral()
						lastStatus, lastBody = result.status, result.bodySnippet
						h.log.Info("model context window too small; switching to next model",
							"component", "chain", "model", candidate, "provider", kind, "status", result.status, "reason", "context_length_exceeded")
						stopAll = true
						break
					}
					if pairProbe {
						h.finishProbe(key, 0)
					}
					finishProviderNeutral()
					writeClientRejection(w, external, result.status, result.bodySnippet)
					return
				}
				lastStatus, lastBody = result.status, result.bodySnippet
				h.log.Warn("chain attempt failed", "component", "chain", "model", candidate, "provider", kind, "scope", key.scope, "egress", route.Kind, "egress_name", route.Name, "status", result.status, "reason", result.reason, "transport_error", result.transportErr, "error", result.errDetail)
				cooldown := result.cooldown(cfg)
				if pairProbe {
					h.finishProbe(key, cooldown)
				} else {
					h.park(key, cooldown, result.reason)
				}
				if result.committed {
					h.recordModelAttempt(candidate, result, time.Since(started))
					return
				}
				neutral := result.reason == "deterministic_client_rejection" ||
					result.reason == "capability_mismatch" ||
					result.reason == "model_not_found" || result.reason == "unknown_model" ||
					result.reason == "request_conversion_error" || result.reason == "encode_error" ||
					result.reason == "request_error" || result.reason == "provider_not_configured" ||
					result.reason == "waiting_room" || result.reason == "ip_blocked" ||
					result.reason == "quota_or_rate_limit" ||
					(!result.retryable && result.reason != "quota_or_rate_limit")
				if neutral {
					if !result.retryable {
						finishProviderNeutral()
						stopAll = true
						break
					}
					// A quota or IP block is scoped to the model/exit. Rotate
					// the same egress kind once when budget allows, then move
					// to the next model instead of walking slower egress kinds.
					if result.reason == "quota_or_rate_limit" || result.reason == "ip_blocked" {
						if attempt+1 < budget && routeKind != "direct" {
							continue
						}
						stopAll = true
						break
					}
					continue
				}
				if recordProviderFailure(result.reason, result.status) {
					stopAll = true
					break
				}
				if result.transportErr {
					transportFailures[route.Kind]++
					// A broken exit must not fail the model after one try:
					// spend the configured retries on fresh exits of the same
					// kind before skipping that kind.
					if transportFailures[route.Kind] >= 2 || route.Kind == "direct" {
						skipKind[route.Kind] = true
						break
					}
				}
				if !result.retryable {
					stopAll = true
					break
				}
			}
		}
		if !providerFinished {
			if anyAttempt && !providerRecorded {
				finishProviderNeutral()
			} else if !anyAttempt && providerProbe {
				h.cancelProviderAttempt(provider, providerProbe)
			}
		}
		h.recordModelAttempt(candidate, result, time.Since(started))
		h.log.Info("model attempt failed; switching to next model",
			"component", "chain", "model", candidate, "provider", kind, "status", result.status, "reason", result.reason)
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

// writeClientRejection relays a deterministic 400/422 rejection immediately:
// no other model or egress can make an invalid request valid.
func writeClientRejection(w http.ResponseWriter, external wire.Protocol, status int, body []byte) {
	if status != http.StatusBadRequest && status != http.StatusUnprocessableEntity {
		status = http.StatusBadRequest
	}
	message := "request was rejected by the upstream as invalid"
	if len(body) > 0 {
		message = snippet(body, 2048)
	}
	wire.WriteError(w, external, status, message, "invalid_request_error", "")
}

// providerForCandidate maps a model to the circuit-breaker provider name.
func (h *Handler) providerForCandidate(candidate, kind string) string {
	switch kind {
	case "freebuff":
		return "freebuff"
	case "keyless":
		if model, ok := h.keyless.Lookup(candidate); ok && model.Provider != "" {
			return model.Provider
		}
		return detailProvider(kind, candidate)
	default:
		return ""
	}
}

// aliasFallbacks maps an alias to the aliases to try after every model in the
// alias itself fails. Models already tried are not repeated.
var aliasFallbacks = map[string][]string{
	"auto-1m":  {"auto-500", "auto-strong"},
	"auto-500": {"auto-strong"},
}

// candidates returns the ordered public model IDs to try for publicModel, or
// nil when the built-in gateway owns the request.
func (h *Handler) candidates(cfg config.Config, publicModel string) []string {
	if order, ok := cfg.Chain.Aliases[publicModel]; ok {
		if len(aliasFallbacks[publicModel]) > 0 {
			return h.aliasCandidates(cfg, publicModel)
		}
		limit := cfg.Chain.MaxFailoverModels
		if limit < 1 {
			limit = 8
		}
		out := make([]string, 0, min(limit, len(order)))
		for _, candidate := range order {
			if _, ok := h.resolveKind(candidate); !ok {
				continue
			}
			out = append(out, candidate)
		}
		h.orderCandidates(out)
		if len(out) > limit {
			out = out[:limit]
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
		fallbacks := make([]string, 0, len(fallback))
		seen := map[string]bool{publicModel: true}
		for _, candidate := range fallback {
			if seen[candidate] {
				continue
			}
			if _, ok := h.resolveKind(candidate); !ok {
				continue
			}
			seen[candidate] = true
			fallbacks = append(fallbacks, candidate)
		}
		h.orderCandidates(fallbacks)
		if limit := cfg.Chain.MaxFailoverModels; limit > 0 && len(fallbacks) > limit {
			fallbacks = fallbacks[:limit]
		}
		out = append(out, fallbacks...)
	}
	return out
}

// aliasCandidates builds the ordered candidate list for an alias and its
// fallback aliases, skipping duplicates and models that cannot be resolved.
func (h *Handler) aliasCandidates(cfg config.Config, alias string) []string {
	out := make([]string, 0, len(cfg.Chain.Aliases[alias]))
	seen := map[string]bool{}
	add := func(name string) {
		order, ok := cfg.Chain.Aliases[name]
		if !ok {
			return
		}
		// Order each alias separately so the cascade boundaries stay intact.
		group := make([]string, 0, len(order))
		for _, candidate := range order {
			if seen[candidate] {
				continue
			}
			if _, ok := h.resolveKind(candidate); !ok {
				continue
			}
			group = append(group, candidate)
		}
		h.orderCandidates(group)
		for _, candidate := range group {
			if seen[candidate] {
				continue
			}
			seen[candidate] = true
			out = append(out, candidate)
		}
	}
	add(alias)
	for _, fallback := range aliasFallbacks[alias] {
		add(fallback)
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

// scopeForRoute identifies one egress exit together with the credential that
// carried an attempt. The credential is "anon", "key:<id>" or empty for
// providers whose internal token rotation has its own cooldowns.
func scopeForRoute(route *egress.Route, credential string) string {
	scope := route.Key()
	if credential != "" {
		scope += "|" + credential
	}
	return scope
}

// enterAttempt checks the cooldown of key and enforces single-flight probing
// for a pair whose cooldown has expired. Parked pairs return permitParked,
// a half-open pair lets exactly one request probe it and makes the others wait
// for that probe to finish, and a fresh pair returns permitNormal.
func (h *Handler) enterAttempt(ctx context.Context, key cooldownKey) (attemptPermit, time.Time) {
	for {
		if ctx.Err() != nil {
			return permitCanceled, time.Time{}
		}
		now := time.Now()
		h.stateMu.Lock()
		st := h.states[key]
		if st != nil && now.Before(st.until) {
			until := st.until
			h.stateMu.Unlock()
			return permitParked, until
		}
		if st != nil {
			if st.probing {
				done := st.done
				h.stateMu.Unlock()
				select {
				case <-ctx.Done():
					return permitCanceled, time.Time{}
				case <-done:
				}
				continue
			}
			st.probing = true
			st.done = make(chan struct{})
			h.stateMu.Unlock()
			return permitProbe, time.Time{}
		}
		h.stateMu.Unlock()
		return permitNormal, time.Time{}
	}
}

// park cools one model/egress pair down without affecting other exits or keys.
// Repeated failures of the same pair double the cooldown up to cooldownCeiling
// (or the supplied duration when it is already longer, such as an IP block).
func (h *Handler) park(key cooldownKey, duration time.Duration, reason string) {
	if duration <= 0 {
		return
	}
	now := time.Now()
	h.stateMu.Lock()
	h.parkLocked(key, duration)
	h.sweepLocked(now)
	h.stateMu.Unlock()
}

func (h *Handler) parkLocked(key cooldownKey, duration time.Duration) time.Duration {
	now := time.Now()
	st := h.states[key]
	if st == nil {
		st = &pairState{}
		h.states[key] = st
	}
	st.failures++
	delay := duration * time.Duration(1<<min(st.failures-1, 3))
	ceiling := cooldownCeiling
	if duration > ceiling {
		ceiling = duration
	}
	if delay > ceiling {
		delay = ceiling
	}
	if until := now.Add(delay); until.After(st.until) {
		st.until = until
	}
	return delay
}

// finishProbe completes the single-flight probe of key. A positive duration
// keeps the pair parked; zero marks the probe successful (or un-parkable) and
// releases the state so normal traffic can resume.
func (h *Handler) finishProbe(key cooldownKey, duration time.Duration) {
	now := time.Now()
	h.stateMu.Lock()
	st := h.states[key]
	if st == nil || !st.probing {
		h.stateMu.Unlock()
		return
	}
	if duration > 0 {
		h.parkLocked(key, duration)
		st = h.states[key]
		st.probing = false
		if st.done != nil {
			close(st.done)
			st.done = nil
		}
	} else {
		if st.done != nil {
			close(st.done)
			st.done = nil
		}
		delete(h.states, key)
	}
	h.sweepLocked(now)
	h.stateMu.Unlock()
}

// enterProvider checks the optional per-provider circuit breaker. An open
// breaker returns permitParked until its window expires; after expiry exactly
// one request gets permitProbe while parallel callers wait for its outcome.
func (h *Handler) enterProvider(ctx context.Context, provider string) (attemptPermit, time.Time) {
	if provider == "" || h.providerBackoff.threshold < 1 {
		return permitNormal, time.Time{}
	}
	for {
		if ctx.Err() != nil {
			return permitCanceled, time.Time{}
		}
		now := time.Now()
		h.stateMu.Lock()
		b := h.breakers[provider]
		if b != nil && !b.until.IsZero() && now.Before(b.until) {
			until := b.until
			h.stateMu.Unlock()
			return permitParked, until
		}
		if b != nil && !b.until.IsZero() {
			if b.probing {
				done := b.done
				h.stateMu.Unlock()
				select {
				case <-ctx.Done():
					return permitCanceled, time.Time{}
				case <-done:
				}
				continue
			}
			b.probing = true
			b.done = make(chan struct{})
			h.stateMu.Unlock()
			return permitProbe, time.Time{}
		}
		h.stateMu.Unlock()
		return permitNormal, time.Time{}
	}
}

// finishProvider records one attempt outcome for provider and reports whether
// the breaker tripped. A successful or neutral outcome closes the breaker and
// resets its strikes; a failure increments the consecutive counter, and a
// failed half-open probe reopens it immediately with the next longer window.
func (h *Handler) finishProvider(provider string, probe bool, outcome providerOutcome) (time.Duration, bool) {
	if provider == "" || h.providerBackoff.threshold < 1 {
		return 0, false
	}
	now := time.Now()
	h.stateMu.Lock()
	defer h.stateMu.Unlock()
	b := h.breakers[provider]
	closeProbe := func() {
		if b == nil {
			return
		}
		b.probing = false
		if b.done != nil {
			close(b.done)
			b.done = nil
		}
	}
	switch outcome {
	case providerSuccess:
		closeProbe()
		delete(h.breakers, provider)
		return 0, false
	case providerNeutral:
		if b != nil {
			b.consecutive = 0
			b.until = time.Time{}
			closeProbe()
		}
		return 0, false
	}
	if b == nil {
		b = &providerBreaker{}
		h.breakers[provider] = b
	}
	b.consecutive++
	halfOpen := probe || b.probing || (!b.until.IsZero() && now.After(b.until))
	if halfOpen || b.consecutive >= h.providerBackoff.threshold {
		b.consecutive = 0
		b.strikes++
		pause := h.providerBackoff.base << min(b.strikes-1, 30)
		if pause > h.providerBackoff.max || pause <= 0 {
			pause = h.providerBackoff.max
		}
		b.until = now.Add(pause)
		closeProbe()
		return pause, true
	}
	return 0, false
}

// cancelProviderAttempt releases an unused half-open probe without counting a
// strike, so a canceled client request does not keep the breaker stuck.
func (h *Handler) cancelProviderAttempt(provider string, probe bool) {
	if !probe || provider == "" || h.providerBackoff.threshold < 1 {
		return
	}
	h.stateMu.Lock()
	if b := h.breakers[provider]; b != nil && b.probing {
		b.probing = false
		if b.done != nil {
			close(b.done)
			b.done = nil
		}
	}
	h.stateMu.Unlock()
}

// sweepLocked drops stale expired pairs so old WARP exit ids and proxy URLs do
// not accumulate forever. The caller holds h.stateMu.
func (h *Handler) sweepLocked(now time.Time) {
	if len(h.states) < 256 {
		return
	}
	cutoff := now.Add(-30 * time.Minute)
	for key, st := range h.states {
		if !st.probing && st.until.Before(cutoff) {
			delete(h.states, key)
		}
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
	contextLength  bool
	retryAfter     time.Duration
	reason         string
	errDetail      string
	bodySnippet    []byte
}

const (
	quotaCooldownFloor   = 5 * time.Minute
	refusalCooldownFloor = 10 * time.Minute
	cooldownCeiling      = 30 * time.Minute
	transientCooldownMin = 30 * time.Second
	transientCooldownMax = 60 * time.Second
)

// cooldown returns how long a failed model stays parked. A quota or
// rate-limit failure parks the model for at least five minutes, an auth or
// policy refusal for at least ten minutes, longer when the upstream sends a
// Retry-After hint. Other failures use the configured
// model_cooldown_seconds clamped to 30-60 seconds. Retry-After wins over the
// base value and the result is capped at 30 minutes.
func (r attemptResult) cooldown(cfg config.Config) time.Duration {
	switch r.reason {
	case "ip_blocked":
		block := time.Duration(cfg.Performance.FreeTierBlockSeconds) * time.Second
		if block <= 0 {
			block = 15 * time.Minute
		}
		if r.retryAfter > block {
			block = r.retryAfter
		}
		return block
	case "deterministic_client_rejection", "capability_mismatch", "model_not_found", "unknown_model",
		"request_conversion_error", "encode_error", "request_error", "provider_not_configured":
		// The request itself is invalid or the model is absent; cooling a
		// model/exit pair would only hide a client error and waste capacity.
		return 0
	}
	if !r.retryable && r.reason != "quota_or_rate_limit" && r.reason != "waiting_room" {
		return 0
	}
	var base time.Duration
	switch r.reason {
	case "quota_or_rate_limit":
		base = quotaCooldownFloor
	case "http_401", "http_403":
		base = refusalCooldownFloor
	default:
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

// retryAfterBody matches "Retry-After: 30", "retry after 45 seconds",
// "retry in 2 minutes", "retry_after=500ms" and similar upstream messages.
var retryAfterBody = regexp.MustCompile(`(?i)retry[-_ ]?(?:after|in)[:=\s]*(\d+(?:\.\d+)?)\s*(milliseconds?|msecs?|ms|seconds?|secs?|s|minutes?|mins?|m)?\b`)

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
	if len(match) < 2 {
		return 0
	}
	amount, err := strconv.ParseFloat(string(match[1]), 64)
	if err != nil || amount <= 0 {
		return 0
	}
	unit := ""
	if len(match) > 2 {
		unit = strings.ToLower(string(match[2]))
	}
	var duration time.Duration
	switch {
	case unit == "ms" || strings.HasPrefix(unit, "milli") || strings.HasPrefix(unit, "msec"):
		duration = time.Duration(amount * float64(time.Millisecond))
	case strings.HasPrefix(unit, "m"):
		duration = time.Duration(amount * float64(time.Minute))
	default:
		duration = time.Duration(amount * float64(time.Second))
	}
	if duration < time.Millisecond {
		return 0
	}
	return duration
}

// classifyFailure fills retryable/retryAfter/reason from a non-2xx status.
// Network abuse 403s and deterministic 400/422 request rejections are kept
// separate from quota/rate-limit answers: the former is scoped to the exit IP,
// the second will fail on every exit and credential, and only the quota class
// should rotate exits/keys and park the model pair.
func classifyFailure(result *attemptResult, status int, header http.Header, body []byte) {
	result.status = status
	result.bodySnippet = snippetBytes(body, 2048)
	if retryAfter := parseRetryAfter(header.Get("Retry-After")); retryAfter > 0 {
		result.retryAfter = retryAfter
	} else if retryAfter := retryAfterFromBody(body); retryAfter > 0 {
		result.retryAfter = retryAfter
	}
	if failure.IsNetworkAbuseBlock(status, body) {
		result.reason = "ip_blocked"
		result.retryable = true
		return
	}
	if failure.IsMissingModel(status, body) {
		result.reason = "model_not_found"
		result.retryable = false
		return
	}
	if failure.IsCapabilityMismatch(status, body) {
		result.reason = "capability_mismatch"
		result.retryable = true
		return
	}
	if failure.IsContextLengthExceeded(status, body) {
		result.reason = "deterministic_client_rejection"
		result.contextLength = true
		result.retryable = false
		return
	}
	if failure.IsDeterministicClientResponse(status, body) {
		result.reason = "deterministic_client_rejection"
		result.retryable = false
		return
	}
	if status == http.StatusNotFound {
		result.reason = "model_not_found"
		result.retryable = false
		return
	}
	quota := failure.IsQuotaOrRateLimit(status, body)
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
func (h *Handler) tryInner(w http.ResponseWriter, r *http.Request, payload map[string]any, stream bool, external wire.Protocol, candidate string, cfg config.Config, onCommit func()) attemptResult {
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
	capture.onCommit = onCommit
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

// preparedAttempt is one keyless or Freebuff request prepared before an egress
// route is bound to it, so its credential scope can be checked against the
// model/egress cooldown table first.
type preparedAttempt struct {
	kind       string
	credential string

	freebuffPayload map[string]any

	model     keyless.Model
	endpoint  string
	headers   http.Header
	reportKey func(int, []byte, time.Duration)
	encoded   []byte
}

// prepareProvisioned resolves the provider model, selects an API key and
// encodes the outbound request without touching the network.
func (h *Handler) prepareProvisioned(payload map[string]any, stream bool, external wire.Protocol, candidate, kind string, cfg config.Config) (*preparedAttempt, *attemptResult) {
	if kind == "freebuff" {
		payloadCopy := make(map[string]any, len(payload))
		for key, value := range payload {
			payloadCopy[key] = value
		}
		payloadCopy["model"] = candidate
		chatPayload, err := wire.PrepareRequest(external, wire.Chat, payloadCopy, cfg.Providers.Freebuff.BaseURL)
		if err != nil {
			return nil, &attemptResult{status: http.StatusBadRequest, reason: "request_conversion_error"}
		}
		return &preparedAttempt{kind: kind, freebuffPayload: chatPayload}, nil
	}

	model, ok := h.keyless.Lookup(candidate)
	if !ok {
		return nil, &attemptResult{status: http.StatusNotFound, reason: "unknown_model"}
	}
	chatPayload, err := wire.PrepareRequest(external, wire.Chat, payload, cfg.Providers.Kilo.BaseURL)
	if err != nil {
		return nil, &attemptResult{status: http.StatusBadRequest, reason: "request_conversion_error"}
	}
	chatPayload["model"] = model.UpstreamID
	chatPayload["stream"] = stream
	clampRequestMaxTokens(chatPayload, model)
	endpoint, headers, transform, reportKey, credential := h.keyless.Endpoint(model)
	if endpoint == "" {
		return nil, &attemptResult{status: http.StatusBadGateway, reason: "provider_not_configured"}
	}
	if transform != nil {
		transform(chatPayload)
	}
	encoded, err := json.Marshal(chatPayload)
	if err != nil {
		return nil, &attemptResult{status: http.StatusBadRequest, reason: "encode_error"}
	}
	return &preparedAttempt{
		kind: kind, credential: credential, model: model, endpoint: endpoint,
		headers: headers, reportKey: reportKey, encoded: encoded,
	}, nil
}

// tryPrepared sends a prepared keyless or Freebuff request through one egress
// route and relays a successful response to the client.
func (h *Handler) tryPrepared(w http.ResponseWriter, r *http.Request, prepared *preparedAttempt, stream bool, external wire.Protocol, publicModel, candidate string, route *egress.Route, cfg config.Config, onCommit func()) attemptResult {
	timeout := time.Duration(cfg.Retry.TimeoutSeconds) * time.Second
	if route.Kind == "free_proxy" && timeout > 15*time.Second {
		// Dead public proxies must not hold the request for the full upstream
		// timeout; the attempt is retried on another exit or the direct path.
		timeout = 15 * time.Second
	}
	attemptCtx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()

	if prepared.kind == "freebuff" {
		resp, err := h.freebuff.Chat(attemptCtx, route.Client(), candidate, prepared.freebuffPayload)
		if err != nil {
			return convertError(err, r)
		}
		return h.relayChatResponse(w, r, attemptCtx, external, stream, publicModel, candidate, resp, prepared.kind, route, cfg, onCommit)
	}

	req, err := http.NewRequestWithContext(attemptCtx, http.MethodPost, prepared.endpoint, bytes.NewReader(prepared.encoded))
	if err != nil {
		return attemptResult{status: http.StatusBadGateway, reason: "request_error"}
	}
	for key, values := range prepared.headers {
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
	var reportBody []byte
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		reportBody, _ = io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		_ = resp.Body.Close()
		resp.Body = io.NopCloser(bytes.NewReader(reportBody))
	}
	if prepared.reportKey != nil {
		retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"))
		if retryAfter <= 0 {
			retryAfter = retryAfterFromBody(reportBody)
		}
		prepared.reportKey(resp.StatusCode, reportBody, retryAfter)
	}
	return h.relayChatResponse(w, r, attemptCtx, external, stream, publicModel, candidate, resp, prepared.kind, route, cfg, onCommit)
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
func (h *Handler) relayChatResponse(w http.ResponseWriter, r *http.Request, attemptCtx context.Context, external wire.Protocol, stream bool, publicModel, candidate string, resp *http.Response, kind string, route *egress.Route, cfg config.Config, onCommit func()) attemptResult {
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
		if onCommit != nil {
			onCommit()
		}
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
	if onCommit != nil {
		onCommit()
	}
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
	onCommit      func()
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
	if c.onCommit != nil {
		c.onCommit()
	}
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
