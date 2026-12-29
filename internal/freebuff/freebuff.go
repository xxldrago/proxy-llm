// Package freebuff ports the Freebuff (codebuff.com) upstream from
// Quorinex/Freebuff2API (MIT): auth token rotation, managed agent runs, the
// free session gate and stealth request shaping.
package freebuff

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	userAgent           = "ai-sdk/openai-compatible/1.0.25/codebuff"
	freeAgentsSourceURL = "https://raw.githubusercontent.com/CodebuffAI/codebuff/main/common/src/constants/free-agents.ts"
	freeModelsSourceURL = "https://raw.githubusercontent.com/CodebuffAI/codebuff/main/common/src/constants/freebuff-models.ts"
	modelRefreshEvery   = 6 * time.Hour
)

// Config configures the Freebuff upstream.
type Config struct {
	BaseURL          string
	AuthTokens       []string
	RotationInterval time.Duration
	RequestTimeout   time.Duration
	Prefix           string
}

// WaitingError reports that Freebuff's free waiting room queued this token.
type WaitingError struct {
	Position   int
	QueueDepth int
	RetryAfter time.Duration
}

func (e *WaitingError) Error() string {
	message := "freebuff waiting room queued"
	if e.Position > 0 {
		if e.QueueDepth >= e.Position {
			message += fmt.Sprintf(" (position %d/%d)", e.Position, e.QueueDepth)
		} else {
			message += fmt.Sprintf(" (position %d)", e.Position)
		}
	}
	if e.RetryAfter > 0 {
		message += fmt.Sprintf(", retry in about %s", e.RetryAfter.Round(time.Second))
	}
	return message
}

// UnknownModelError reports a model ID the Freebuff registry does not know.
type UnknownModelError struct{ Model string }

func (e *UnknownModelError) Error() string {
	return fmt.Sprintf("freebuff model %q is not available", e.Model)
}

// Manager owns the token pool, run manager and model registry.
type Manager struct {
	cfg      Config
	log      *slog.Logger
	registry *ModelRegistry
	client   *http.Client
	tokens   []*tokenState
	next     atomic.Uint64
	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// New creates the Freebuff manager from cfg.
func New(cfg Config, log *slog.Logger) *Manager {
	if log == nil {
		log = slog.Default()
	}
	manager := &Manager{
		cfg:      cfg,
		log:      log,
		registry: NewModelRegistry(),
		client:   &http.Client{Timeout: cfg.RequestTimeout},
		stopCh:   make(chan struct{}),
	}
	for index, token := range cfg.AuthTokens {
		manager.tokens = append(manager.tokens, &tokenState{
			name:  fmt.Sprintf("freebuff-token-%d", index+1),
			token: token,
			runs:  map[string]*runState{},
		})
	}
	return manager
}

// Start refreshes the model registry and maintains runs and sessions in the
// background.
func (m *Manager) Start(ctx context.Context) {
	go func() {
		m.refreshModels(ctx)
		ticker := time.NewTicker(modelRefreshEvery)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				m.refreshModels(ctx)
			}
		}
	}()
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-m.stopCh:
				return
			case <-ticker.C:
				maintainCtx, cancel := context.WithTimeout(context.Background(), m.cfg.RequestTimeout)
				for _, token := range m.tokens {
					token.maintain(maintainCtx, m)
				}
				cancel()
			}
		}
	}()
}

// Close stops background work and finishes active runs.
func (m *Manager) Close(ctx context.Context) {
	m.stopOnce.Do(func() { close(m.stopCh) })
	m.wg.Wait()
	for _, token := range m.tokens {
		token.shutdown(ctx, m)
	}
}

// ModelIDs returns the public (prefixed) model IDs.
func (m *Manager) ModelIDs() []string {
	raw := m.registry.Models()
	out := make([]string, 0, len(raw))
	for _, model := range raw {
		out = append(out, m.cfg.Prefix+model)
	}
	return out
}

// Lookup resolves a public ID to the raw upstream model and its agent.
func (m *Manager) Lookup(publicID string) (rawModel, agentID string, ok bool) {
	if !strings.HasPrefix(publicID, m.cfg.Prefix) {
		return "", "", false
	}
	raw := strings.TrimPrefix(publicID, m.cfg.Prefix)
	agent, exists := m.registry.AgentForModel(raw)
	return raw, agent, exists
}

// HasModel reports whether publicID is a known Freebuff model.
func (m *Manager) HasModel(publicID string) bool {
	_, _, ok := m.Lookup(publicID)
	return ok
}

// Chat sends one OpenAI Chat Completions request to Freebuff through client
// (the egress-routed client) and manages token, run and session rotation.
func (m *Manager) Chat(ctx context.Context, client *http.Client, publicID string, payload map[string]any) (*http.Response, error) {
	rawModel, agentID, ok := m.Lookup(publicID)
	if !ok {
		return nil, &UnknownModelError{Model: publicID}
	}
	var lastErr error
	var lastRateLimited *http.Response
	attempts := len(m.tokens)
	if attempts < 2 {
		attempts = 2
	}
	if attempts > 6 {
		attempts = 6
	}
	for attempt := 0; attempt < attempts; attempt++ {
		token, run, err := m.acquire(ctx, agentID)
		if err != nil {
			if lastRateLimited != nil {
				return lastRateLimited, nil
			}
			return nil, err
		}
		sessionID, err := token.ensureSession(ctx, m)
		if err != nil {
			token.release(run, m)
			return nil, err
		}
		body, err := injectMetadata(payload, rawModel, run.id, sessionID)
		if err != nil {
			token.release(run, m)
			return nil, err
		}
		resp, err := m.doChat(ctx, client, token.token, body)
		if err != nil {
			token.release(run, m)
			return nil, err
		}
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			orig := resp.Body
			resp.Body = &releaseBody{ReadCloser: orig, release: func() { token.release(run, m) }}
			return resp, nil
		}
		errorBody, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		if readErr != nil {
			token.release(run, m)
			return nil, fmt.Errorf("read upstream error response: %w", readErr)
		}
		resp.Body = io.NopCloser(bytes.NewReader(errorBody))
		if isSessionInvalid(resp.StatusCode, errorBody) {
			m.log.Debug("freebuff session invalid; refreshing", "component", "freebuff", "token", token.name)
			token.invalidateSession(strings.TrimSpace(string(errorBody)))
			token.release(run, m)
			lastErr = errors.New("freebuff session invalid")
			continue
		}
		if isRunInvalid(resp.StatusCode, errorBody) {
			m.log.Debug("freebuff run invalid; rotating", "component", "freebuff", "token", token.name)
			token.invalidateRun(run, string(errorBody))
			token.release(run, m)
			lastErr = errors.New("freebuff run invalid")
			continue
		}
		if resp.StatusCode == http.StatusUnauthorized {
			token.markCooldown(30*time.Minute, "upstream auth rejected token")
			token.invalidateSession("upstream auth rejected token")
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			cooldown := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
			if cooldown <= 0 {
				cooldown = 5 * time.Minute
			}
			if cooldown > 15*time.Minute {
				cooldown = 15 * time.Minute
			}
			m.log.Warn("freebuff token rate limited; rotating", "component", "freebuff", "token", token.name, "cooldown", cooldown.Round(time.Second))
			token.markCooldown(cooldown, "upstream rate limited token")
			token.release(run, m)
			lastErr = errors.New("freebuff token rate limited")
			lastRateLimited = resp
			continue
		}
		token.release(run, m)
		return resp, nil
	}
	if lastRateLimited != nil {
		return lastRateLimited, nil
	}
	if lastErr == nil {
		lastErr = errors.New("freebuff request failed")
	}
	return nil, lastErr
}

// parseRetryAfterHeader reads a Retry-After value in seconds or HTTP-date form.
func parseRetryAfterHeader(value string) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	var seconds int
	if _, err := fmt.Sscanf(value, "%d", &seconds); err == nil && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	if at, err := http.ParseTime(value); err == nil {
		if wait := time.Until(at); wait > 0 {
			return wait
		}
	}
	return 0
}

func (m *Manager) acquire(ctx context.Context, agentID string) (*tokenState, *runState, error) {
	if len(m.tokens) == 0 {
		return nil, nil, errors.New("no freebuff auth tokens configured")
	}
	start := int(m.next.Add(1)-1) % len(m.tokens)
	var errs []string
	for offset := 0; offset < len(m.tokens); offset++ {
		token := m.tokens[(start+offset)%len(m.tokens)]
		run, err := token.acquireRun(ctx, m, agentID)
		if err == nil {
			return token, run, nil
		}
		errs = append(errs, fmt.Sprintf("%s: %v", token.name, err))
	}
	return nil, nil, fmt.Errorf("unable to acquire freebuff run from any token (%s)", strings.Join(errs, "; "))
}

type releaseBody struct {
	io.ReadCloser
	once    sync.Once
	release func()
}

func (b *releaseBody) Read(data []byte) (int, error) { return b.ReadCloser.Read(data) }
func (b *releaseBody) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(b.release)
	return err
}

type runState struct {
	id           string
	agentID      string
	startedAt    time.Time
	inflight     int
	requestCount int
	finishing    bool
}

type sessionState struct {
	status     string
	instanceID string
	expiresAt  time.Time
}

type tokenState struct {
	name   string
	token  string
	logger *slog.Logger

	mu            sync.Mutex
	runs          map[string]*runState
	draining      []*runState
	session       *sessionState
	cooldownUntil time.Time
	lastError     string
}

func (t *tokenState) acquireRun(ctx context.Context, m *Manager, agentID string) (*runState, error) {
	t.mu.Lock()
	if now := time.Now(); now.Before(t.cooldownUntil) {
		until := t.cooldownUntil
		t.mu.Unlock()
		return nil, fmt.Errorf("token cooling down until %s", until.Format(time.RFC3339))
	}
	run := t.runs[agentID]
	needsRotate := run == nil || time.Since(run.startedAt) >= m.cfg.RotationInterval
	t.mu.Unlock()
	if needsRotate {
		if err := t.rotateRun(ctx, m, agentID); err != nil {
			return nil, err
		}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	run = t.runs[agentID]
	if run == nil {
		return nil, errors.New("run missing after rotation")
	}
	run.inflight++
	run.requestCount++
	return run, nil
}

func (t *tokenState) rotateRun(ctx context.Context, m *Manager, agentID string) error {
	t.mu.Lock()
	if now := time.Now(); now.Before(t.cooldownUntil) {
		until := t.cooldownUntil
		t.mu.Unlock()
		return fmt.Errorf("token cooling down until %s", until.Format(time.RFC3339))
	}
	t.mu.Unlock()
	runID, err := m.startRun(ctx, t.token, agentID)
	if err != nil {
		t.mu.Lock()
		t.lastError = err.Error()
		t.mu.Unlock()
		return err
	}
	t.mu.Lock()
	oldRun := t.runs[agentID]
	t.runs[agentID] = &runState{id: runID, agentID: agentID, startedAt: time.Now()}
	t.lastError = ""
	if oldRun != nil {
		t.draining = append(t.draining, oldRun)
	}
	t.mu.Unlock()
	if oldRun != nil {
		go func(run *runState) {
			finishCtx, cancel := context.WithTimeout(context.Background(), m.cfg.RequestTimeout)
			defer cancel()
			t.finishIfReady(finishCtx, m, run)
		}(oldRun)
	}
	return nil
}

func (t *tokenState) release(run *runState, m *Manager) {
	if run == nil {
		return
	}
	t.mu.Lock()
	if run.inflight > 0 {
		run.inflight--
	}
	t.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), m.cfg.RequestTimeout)
	defer cancel()
	t.finishIfReady(ctx, m, run)
}

func (t *tokenState) finishIfReady(ctx context.Context, m *Manager, run *runState) {
	t.mu.Lock()
	if run == nil || run.inflight > 0 || run.finishing {
		t.mu.Unlock()
		return
	}
	if current, ok := t.runs[run.agentID]; ok && current == run {
		t.mu.Unlock()
		return
	}
	run.finishing = true
	t.mu.Unlock()
	if err := m.finishRun(ctx, t.token, run.id, run.requestCount); err != nil {
		t.mu.Lock()
		run.finishing = false
		t.lastError = err.Error()
		t.mu.Unlock()
		return
	}
	t.mu.Lock()
	filtered := t.draining[:0]
	for _, draining := range t.draining {
		if draining != run {
			filtered = append(filtered, draining)
		}
	}
	t.draining = filtered
	t.mu.Unlock()
}

func (t *tokenState) invalidateRun(run *runState, reason string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if current, ok := t.runs[run.agentID]; ok && current == run {
		delete(t.runs, run.agentID)
	}
	filtered := t.draining[:0]
	for _, draining := range t.draining {
		if draining != run {
			filtered = append(filtered, draining)
		}
	}
	t.draining = filtered
	if reason != "" {
		t.lastError = reason
	}
}

func (t *tokenState) invalidateSession(reason string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.session = nil
	if reason != "" {
		t.lastError = reason
	}
}

func (t *tokenState) markCooldown(duration time.Duration, reason string) {
	if duration <= 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.cooldownUntil = time.Now().Add(duration)
	if reason != "" {
		t.lastError = reason
	}
}

func (t *tokenState) ensureSession(ctx context.Context, m *Manager) (string, error) {
	t.mu.Lock()
	now := time.Now()
	if s := t.session; s != nil {
		switch s.status {
		case "disabled":
			t.mu.Unlock()
			return "", nil
		case "active":
			if s.instanceID != "" && (s.expiresAt.IsZero() || now.Before(s.expiresAt.Add(-5*time.Second))) {
				id := s.instanceID
				t.mu.Unlock()
				return id, nil
			}
		}
	}
	t.mu.Unlock()

	state, err := m.createOrRefreshSession(ctx, t.token)
	if err != nil {
		t.mu.Lock()
		t.lastError = err.Error()
		t.mu.Unlock()
		return "", fmt.Errorf("start free session: %w", err)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	switch strings.TrimSpace(state.Status) {
	case "disabled":
		t.session = &sessionState{status: "disabled"}
		return "", nil
	case "active":
		instanceID := strings.TrimSpace(state.InstanceID)
		if instanceID == "" {
			return "", errors.New("free session active response missing instanceId")
		}
		expiresAt, _ := time.Parse(time.RFC3339, strings.TrimSpace(state.ExpiresAt))
		t.session = &sessionState{status: "active", instanceID: instanceID, expiresAt: expiresAt}
		return instanceID, nil
	case "queued":
		position := state.Position
		if position < 1 {
			position = 1
		}
		depth := state.QueueDepth
		if depth < position {
			depth = position
		}
		return "", &WaitingError{Position: position, QueueDepth: depth, RetryAfter: 5 * time.Second}
	default:
		t.session = nil
		return "", fmt.Errorf("unexpected free session status %q", state.Status)
	}
}

func (t *tokenState) maintain(ctx context.Context, m *Manager) {
	if _, err := t.ensureSession(ctx, m); err != nil {
		m.log.Debug("freebuff session maintenance failed", "component", "freebuff", "token", t.name, "error", err)
	}
	t.mu.Lock()
	var rotate []string
	for agentID, run := range t.runs {
		if time.Since(run.startedAt) >= m.cfg.RotationInterval {
			rotate = append(rotate, agentID)
		}
	}
	draining := append([]*runState(nil), t.draining...)
	t.mu.Unlock()
	for _, agentID := range rotate {
		if err := t.rotateRun(ctx, m, agentID); err != nil {
			m.log.Debug("freebuff rotate failed", "component", "freebuff", "token", t.name, "agent", agentID, "error", err)
		}
	}
	for _, run := range draining {
		t.finishIfReady(ctx, m, run)
	}
}

func (t *tokenState) shutdown(ctx context.Context, m *Manager) {
	t.mu.Lock()
	var all []*runState
	for _, run := range t.runs {
		all = append(all, run)
	}
	all = append(all, t.draining...)
	t.runs = map[string]*runState{}
	t.draining = nil
	session := t.session
	t.session = nil
	t.mu.Unlock()
	for _, run := range all {
		if err := m.finishRun(ctx, t.token, run.id, run.requestCount); err != nil {
			m.log.Debug("freebuff shutdown finish run failed", "component", "freebuff", "error", err)
		}
	}
	if session != nil && session.status == "active" && session.instanceID != "" {
		m.endSession(ctx, t.token)
	}
}

type upstreamSession struct {
	Status      string `json:"status"`
	InstanceID  string `json:"instanceId"`
	Position    int    `json:"position"`
	QueueDepth  int    `json:"queueDepth"`
	ExpiresAt   string `json:"expiresAt"`
	RemainingMs int64  `json:"remainingMs"`
}

func (m *Manager) doJSON(ctx context.Context, token, method, path string, payload any) ([]byte, int, error) {
	target, err := url.JoinPath(m.cfg.BaseURL, path)
	if err != nil {
		return nil, 0, err
	}
	var reader io.Reader
	if payload != nil {
		body, err := json.Marshal(payload)
		if err != nil {
			return nil, 0, err
		}
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, target, reader)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", userAgent)
	resp, err := m.client.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, resp.StatusCode, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return body, resp.StatusCode, fmt.Errorf("freebuff API %s failed with status %d: %s", path, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return body, resp.StatusCode, nil
}

func (m *Manager) startRun(ctx context.Context, token, agentID string) (string, error) {
	body, _, err := m.doJSON(ctx, token, http.MethodPost, "/api/v1/agent-runs", map[string]any{"action": "START", "agentId": agentID})
	if err != nil {
		return "", fmt.Errorf("start run: %w", err)
	}
	var parsed struct {
		RunID string `json:"runId"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return "", fmt.Errorf("decode start run: %w", err)
	}
	if strings.TrimSpace(parsed.RunID) == "" {
		return "", fmt.Errorf("start run response missing runId: %s", strings.TrimSpace(string(body)))
	}
	return parsed.RunID, nil
}

func (m *Manager) finishRun(ctx context.Context, token, runID string, totalSteps int) error {
	payload := map[string]any{
		"action":        "FINISH",
		"runId":         runID,
		"status":        "completed",
		"totalSteps":    totalSteps,
		"directCredits": 0,
		"totalCredits":  0,
	}
	_, _, err := m.doJSON(ctx, token, http.MethodPost, "/api/v1/agent-runs", payload)
	if err != nil {
		return fmt.Errorf("finish run: %w", err)
	}
	return nil
}

func (m *Manager) createOrRefreshSession(ctx context.Context, token string) (upstreamSession, error) {
	body, status, err := m.doJSON(ctx, token, http.MethodPost, "/api/v1/freebuff/session", map[string]any{})
	if err != nil {
		if status == http.StatusNotFound {
			return upstreamSession{Status: "disabled"}, nil
		}
		return upstreamSession{}, err
	}
	var parsed upstreamSession
	if err := json.Unmarshal(body, &parsed); err != nil {
		return upstreamSession{}, fmt.Errorf("decode free session: %w", err)
	}
	if strings.TrimSpace(parsed.Status) == "" {
		return upstreamSession{}, errors.New("free session response missing status")
	}
	return parsed, nil
}

func (m *Manager) endSession(ctx context.Context, token string) {
	target, err := url.JoinPath(m.cfg.BaseURL, "/api/v1/freebuff/session")
	if err != nil {
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, target, nil)
	if err != nil {
		return
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", userAgent)
	resp, err := m.client.Do(req)
	if err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
}

func (m *Manager) doChat(ctx context.Context, client *http.Client, token string, body []byte) (*http.Response, error) {
	target, err := url.JoinPath(m.cfg.BaseURL, "/api/v1/chat/completions")
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("User-Agent", userAgent)
	return client.Do(req)
}

func injectMetadata(payload map[string]any, model, runID, sessionInstanceID string) ([]byte, error) {
	cloned := make(map[string]any, len(payload)+1)
	for key, value := range payload {
		cloned[key] = value
	}
	cloned["model"] = model
	metadata := map[string]any{}
	if existing, ok := cloned["codebuff_metadata"].(map[string]any); ok {
		for key, value := range existing {
			metadata[key] = value
		}
	}
	metadata["run_id"] = runID
	metadata["cost_mode"] = "free"
	metadata["client_id"] = clientSessionID()
	if strings.TrimSpace(sessionInstanceID) != "" {
		metadata["freebuff_instance_id"] = sessionInstanceID
	}
	cloned["codebuff_metadata"] = metadata
	return json.Marshal(cloned)
}

func clientSessionID() string {
	buf := make([]byte, 10)
	if _, err := rand.Read(buf); err != nil {
		buf = []byte(fmt.Sprintf("%d", time.Now().UnixNano()))
	}
	const alphabet = "0123456789abcdefghijklmnopqrstuvwxyz"
	out := make([]byte, 13)
	for i := range out {
		out[i] = alphabet[int(buf[i%len(buf)])%36]
	}
	return string(out)
}

func isSessionInvalid(statusCode int, errorBody []byte) bool {
	if statusCode < 400 {
		return false
	}
	var payload struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(errorBody, &payload); err != nil {
		return false
	}
	switch strings.TrimSpace(payload.Error) {
	case "freebuff_update_required", "waiting_room_required", "waiting_room_queued", "session_superseded", "session_expired":
		return true
	}
	return false
}

func isRunInvalid(statusCode int, errorBody []byte) bool {
	if statusCode != http.StatusBadRequest {
		return false
	}
	message := strings.ToLower(string(errorBody))
	return strings.Contains(message, "runid not found") || strings.Contains(message, "runid not running")
}

// ---- model registry ----

// ModelRegistry maps Freebuff model IDs to agent IDs using the upstream
// free-agents.ts source, with the pinned fallback from Freebuff2API.
type ModelRegistry struct {
	mu           sync.RWMutex
	agentModels  map[string][]string
	modelToAgent map[string]string
	allModels    []string
}

var fallbackAgents = map[string][]string{
	"base2-free":         {"minimax/minimax-m2.7", "z-ai/glm-5.1"},
	"file-picker":        {"google/gemini-2.5-flash-lite"},
	"file-picker-max":    {"google/gemini-3.1-flash-lite-preview"},
	"file-lister":        {"google/gemini-3.1-flash-lite-preview"},
	"researcher-web":     {"google/gemini-3.1-flash-lite-preview"},
	"researcher-docs":    {"google/gemini-3.1-flash-lite-preview"},
	"basher":             {"google/gemini-3.1-flash-lite-preview"},
	"editor-lite":        {"minimax/minimax-m2.7", "z-ai/glm-5.1"},
	"code-reviewer-lite": {"minimax/minimax-m2.7", "z-ai/glm-5.1"},
}

// NewModelRegistry builds the registry with the fallback catalog loaded.
func NewModelRegistry() *ModelRegistry {
	r := &ModelRegistry{}
	r.replace(fallbackAgents)
	return r
}

func (r *ModelRegistry) replace(agentModels map[string][]string) {
	modelToAgent := map[string]string{}
	models := map[string]bool{}
	agents := make([]string, 0, len(agentModels))
	for agent := range agentModels {
		agents = append(agents, agent)
	}
	sort.Strings(agents)
	for _, agent := range agents {
		for _, model := range agentModels[agent] {
			if model == "" {
				continue
			}
			if _, exists := modelToAgent[model]; !exists {
				modelToAgent[model] = agent
			}
			models[model] = true
		}
	}
	all := make([]string, 0, len(models))
	for model := range models {
		all = append(all, model)
	}
	sort.Strings(all)
	r.mu.Lock()
	r.agentModels = agentModels
	r.modelToAgent = modelToAgent
	r.allModels = all
	r.mu.Unlock()
}

// Models returns the raw model IDs.
func (r *ModelRegistry) Models() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, len(r.allModels))
	copy(out, r.allModels)
	return out
}

// AgentForModel returns the agent that serves raw model.
func (r *ModelRegistry) AgentForModel(rawModel string) (string, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	agent, ok := r.modelToAgent[rawModel]
	return agent, ok
}

func (m *Manager) refreshModels(ctx context.Context) {
	client := &http.Client{Timeout: 20 * time.Second}
	consts := map[string]string{}
	agentsSource := ""
	for _, source := range []string{freeAgentsSourceURL, freeModelsSourceURL} {
		text, ok := fetchText(ctx, client, source)
		if !ok {
			continue
		}
		collectConstants(text, consts)
		if source == freeAgentsSourceURL {
			agentsSource = text
		}
	}
	if agentsSource == "" {
		return
	}
	merged := map[string][]string{}
	for agent, models := range fallbackAgents {
		merged[agent] = append([]string(nil), models...)
	}
	for agent, models := range parseAgentModels(agentsSource, consts) {
		existing := merged[agent]
		for _, model := range models {
			if !containsString(existing, model) {
				existing = append(existing, model)
			}
		}
		merged[agent] = existing
	}
	m.registry.replace(merged)
	m.log.Info("freebuff model registry refreshed", "component", "freebuff", "models", len(m.registry.Models()))
}

func containsString(list []string, value string) bool {
	for _, item := range list {
		if item == value {
			return true
		}
	}
	return false
}

var constPattern = regexp.MustCompile(`(?m)^\s*(?:export\s+)?const\s+([A-Za-z0-9_]+)\s*=\s*['"]([^'"]+)['"]`)
var setPattern = regexp.MustCompile(`(?:'([^']+)'|"([^"]+)"|\[([A-Za-z0-9_]+)\])\s*:\s*new\s+Set\(\[([^\]]*)\]\)`)
var tokenPattern = regexp.MustCompile(`'([^']+)'|"([^"]+)"|([A-Za-z0-9_]+\.[A-Za-z0-9_]+|[A-Za-z0-9_]+)`)

func collectConstants(source string, consts map[string]string) {
	for _, match := range constPattern.FindAllStringSubmatch(source, -1) {
		consts[match[1]] = match[2]
	}
}

func fetchText(ctx context.Context, client *http.Client, source string) (string, bool) {
	reqCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, source, nil)
	if err != nil {
		return "", false
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", false
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", false
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return "", false
	}
	return string(body), true
}

func parseAgentModels(source string, consts map[string]string) map[string][]string {
	result := map[string][]string{}
	for _, match := range setPattern.FindAllStringSubmatch(source, -1) {
		agent := match[1]
		if agent == "" {
			agent = match[2]
		}
		if agent == "" && match[3] != "" {
			agent = consts[match[3]]
		}
		if agent == "" || strings.Contains(agent, "/") {
			continue
		}
		content := match[4]
		var models []string
		for _, token := range tokenPattern.FindAllStringSubmatch(content, -1) {
			value := token[1]
			if value == "" {
				value = token[2]
			}
			if value == "" && token[3] != "" {
				value = consts[token[3]]
			}
			value = strings.TrimSpace(value)
			if value == "" || !strings.Contains(value, "/") {
				continue
			}
			if !containsString(models, value) {
				models = append(models, value)
			}
		}
		if len(models) > 0 {
			result[agent] = models
		}
	}
	return result
}
