// Package keyless serves the anonymous OpenAI-compatible free upstreams taken
// from bansos-router: KiloCode gateway, LLM7, OVHcloud AI Endpoints and the
// Pollinations text gateway. Optional API keys rotate per provider and fall
// back to the anonymous quota when every key is cooling down.
package keyless

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"opencode2api/internal/config"
)

// Model is one routable public model. ID carries the provider prefix.
type Model struct {
	ID            string
	Provider      string
	UpstreamID    string
	Name          string
	ContextWindow int
	MaxTokens     int
	Reasoning     bool
	Tools         bool
	Vision        bool
}

type catalogApiModel struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	ContextLength int    `json:"context_length"`
	ContextWindow *struct {
		Tokens int `json:"tokens"`
	} `json:"context_window"`
	MaxCompletionTokens int      `json:"max_completion_tokens"`
	SupportedParameters []string `json:"supported_parameters"`
	Architecture        struct {
		InputModalities  []string `json:"input_modalities"`
		OutputModalities []string `json:"output_modalities"`
	} `json:"architecture"`
	Pricing struct {
		Prompt     any `json:"prompt"`
		Completion any `json:"completion"`
	} `json:"pricing"`
	TopProvider struct {
		ContextLength       int `json:"context_length"`
		MaxCompletionTokens int `json:"max_completion_tokens"`
	} `json:"top_provider"`
	Tier           string `json:"tier"`
	UsageBasedOnly *bool  `json:"usage_based_only"`
	Reasoning      bool   `json:"reasoning"`
	Modalities     *struct {
		Input []string `json:"input"`
	} `json:"modalities"`
	Capabilities struct {
		Tools *bool `json:"tools"`
	} `json:"capabilities"`
	ToolsCalling *bool `json:"tools_calling"`
	XHorde       *struct {
		Workers int `json:"workers"`
	} `json:"x_horde"`
}

type envelope struct {
	Data []catalogApiModel `json:"data"`
}

// Registry owns the merged catalog of the keyless providers.
type Registry struct {
	cfg config.ProvidersConfig
	log *slog.Logger

	mu     sync.RWMutex
	models []Model
	byID   map[string]Model

	keys map[string]*keyPool
}

// New creates a registry seeded with the pinned OVH and LLM7 fallbacks.
func New(cfg config.ProvidersConfig, log *slog.Logger) *Registry {
	if log == nil {
		log = slog.Default()
	}
	r := &Registry{cfg: cfg, log: log, byID: map[string]Model{}, keys: map[string]*keyPool{}}
	for provider, keys := range map[string][]string{
		"kilo":         cfg.Kilo.APIKeys,
		"llm7":         cfg.LLM7.APIKeys,
		"ovh":          cfg.OVH.APIKeys,
		"pollinations": cfg.Pollinations.APIKeys,
		"flm":          cfg.FLM.APIKeys,
		"apiaifree":    cfg.APIAIFree.APIKeys,
		"horde":        cfg.Horde.APIKeys,
	} {
		if pool := newKeyPool(keys); pool != nil {
			r.keys[provider] = pool
		}
	}
	r.seed()
	return r
}

// keyPool rotates optional API keys for one provider and cools a key after
// the upstream rejects or rate limits it.
type keyPool struct {
	log *slog.Logger

	mu      sync.Mutex
	keys    []string
	cooling map[string]time.Time
	lastErr map[string]string
	cursor  int
}

func newKeyPool(keys []string) *keyPool {
	cleaned := make([]string, 0, len(keys))
	for _, key := range keys {
		key = strings.TrimSpace(key)
		if key != "" {
			cleaned = append(cleaned, key)
		}
	}
	if len(cleaned) == 0 {
		return nil
	}
	return &keyPool{keys: cleaned, cooling: map[string]time.Time{}, lastErr: map[string]string{}}
}

// pick returns the next key that is not cooling down. When every key is
// cooling, ok is false so the caller falls back to the provider's anonymous
// quota instead of sending a request that is known to be rate limited.
func (p *keyPool) pick() (string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	n := len(p.keys)
	for offset := 0; offset < n; offset++ {
		index := (p.cursor + offset) % n
		if until := p.cooling[p.keys[index]]; until.After(now) {
			continue
		}
		p.cursor = (index + 1) % n
		return p.keys[index], true
	}
	return "", false
}

// report cools a key after a rate limit or auth rejection and clears the
// cooldown after a successful call. A Retry-After hint from the upstream
// replaces the default rate-limit cooldown (clamped to 1-15 minutes).
func (p *keyPool) report(log *slog.Logger, key string, status int, retryAfter time.Duration) {
	duration := time.Duration(0)
	reason := ""
	switch {
	case status == http.StatusTooManyRequests:
		duration = 10 * time.Minute
		if retryAfter > 0 {
			duration = retryAfter
			if duration < time.Minute {
				duration = time.Minute
			}
			if duration > 15*time.Minute {
				duration = 15 * time.Minute
			}
		}
		reason = "rate limited"
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		duration = 30 * time.Minute
		reason = "key rejected"
	case status >= 200 && status < 300:
		p.mu.Lock()
		delete(p.cooling, key)
		delete(p.lastErr, key)
		p.mu.Unlock()
		return
	default:
		return
	}
	p.mu.Lock()
	p.cooling[key] = time.Now().Add(duration)
	p.lastErr[key] = reason
	p.mu.Unlock()
	if log != nil {
		log.Warn("keyless upstream key cooled down", "component", "keyless", "key", config.KeyDisplayID(key), "status", status, "reason", reason, "cooldown", duration.Round(time.Second))
	}
}

// KeyStats reports how many keys a provider has and how many are usable now.
func (r *Registry) KeyStats(provider string) (total, ready int) {
	pool := r.keys[provider]
	if pool == nil {
		return 0, 0
	}
	pool.mu.Lock()
	defer pool.mu.Unlock()
	now := time.Now()
	for _, key := range pool.keys {
		if !pool.cooling[key].After(now) {
			ready++
		}
	}
	return len(pool.keys), ready
}

// Start refreshes the catalogs in the background and then every 30 minutes.
func (r *Registry) Start(ctx context.Context) {
	go func() {
		r.Refresh(ctx)
		ticker := time.NewTicker(30 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				r.Refresh(ctx)
			}
		}
	}()
}

// Models returns the current catalog sorted by public ID.
func (r *Registry) Models() []Model {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Model, len(r.models))
	copy(out, r.models)
	return out
}

// Lookup finds a model by its prefixed public ID.
func (r *Registry) Lookup(id string) (Model, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	model, ok := r.byID[id]
	return model, ok
}

// HasPrefix reports whether id belongs to a configured keyless provider.
func (r *Registry) HasPrefix(id string) bool {
	for _, prefix := range []string{r.cfg.Kilo.Prefix, r.cfg.LLM7.Prefix, r.cfg.OVH.Prefix, r.cfg.Pollinations.Prefix, r.cfg.FLM.Prefix, r.cfg.APIAIFree.Prefix, r.cfg.Horde.Prefix} {
		if strings.HasPrefix(id, prefix) {
			return true
		}
	}
	return false
}

// Endpoint returns the chat completions URL, extra headers, a body sanitizer
// and a report callback that cools the used API key when the upstream rejects
// or rate limits it. The callback may be nil. Without a usable key the request
// carries no Authorization header and uses the anonymous quota.
func (r *Registry) Endpoint(model Model) (string, http.Header, func(map[string]any), func(int, time.Duration)) {
	headers := http.Header{}
	headers.Set("Content-Type", "application/json")
	headers.Set("Accept", "application/json, text/event-stream")
	headers.Set("User-Agent", "proxy-llm/1.0")
	var endpoint string
	var transform func(map[string]any)
	switch model.Provider {
	case "kilo":
		endpoint = r.cfg.Kilo.BaseURL + "/chat/completions"
		transform = func(body map[string]any) {
			// Kilo's free models reject reasoning_effort.
			delete(body, "reasoning_effort")
		}
	case "llm7":
		headers.Set("Authorization", "Bearer unused")
		endpoint = r.cfg.LLM7.BaseURL + "/chat/completions"
	case "ovh":
		endpoint = r.cfg.OVH.BaseURL + "/chat/completions"
	case "pollinations":
		endpoint = r.cfg.Pollinations.BaseURL + "/openai"
	case "flm":
		endpoint = r.cfg.FLM.BaseURL + "/chat/completions"
	case "apiaifree":
		endpoint = r.cfg.APIAIFree.BaseURL + "/chat/completions"
	case "horde":
		endpoint = r.cfg.Horde.BaseURL + "/chat/completions"
		headers.Set("Authorization", "Bearer 0000000000")
	default:
		return "", headers, nil, nil
	}
	pool := r.keys[model.Provider]
	if pool == nil {
		return endpoint, headers, transform, nil
	}
	key, ok := pool.pick()
	if !ok {
		if model.Provider != "horde" {
			// No usable key: fall back to the provider's anonymous quota.
			headers.Del("Authorization")
		}
		return endpoint, headers, transform, nil
	}
	headers.Set("Authorization", "Bearer "+key)
	return endpoint, headers, transform, func(status int, retryAfter time.Duration) {
		pool.report(r.log, key, status, retryAfter)
	}
}

// Refresh reloads every enabled provider catalog in parallel. A failed fetch
// keeps that provider's previous models.
func (r *Registry) Refresh(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	client := &http.Client{Timeout: 20 * time.Second}
	type result struct {
		provider string
		models   []Model
	}
	results := make(chan result, 7)
	var wg sync.WaitGroup
	if r.cfg.Kilo.IsEnabled() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			models, err := r.fetchKilo(ctx, client)
			if err != nil {
				r.log.Warn("kilo catalog failed", "component", "keyless", "error", err)
				return
			}
			results <- result{"kilo", models}
		}()
	}
	if r.cfg.LLM7.IsEnabled() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			models, err := r.fetchLLM7(ctx, client)
			if err != nil {
				r.log.Warn("llm7 catalog failed", "component", "keyless", "error", err)
				return
			}
			results <- result{"llm7", models}
		}()
	}
	if r.cfg.OVH.IsEnabled() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			models, err := r.fetchOVH(ctx, client)
			if err != nil {
				r.log.Warn("ovh catalog failed", "component", "keyless", "error", err)
				return
			}
			results <- result{"ovh", models}
		}()
	}
	if r.cfg.Pollinations.IsEnabled() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			models, err := r.fetchPollinations(ctx, client)
			if err != nil {
				r.log.Warn("pollinations catalog failed", "component", "keyless", "error", err)
				return
			}
			results <- result{"pollinations", models}
		}()
	}
	if r.cfg.FLM.IsEnabled() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			models, err := r.fetchOpenAICompat(ctx, client, "flm", r.cfg.FLM.BaseURL, r.cfg.FLM.Prefix, "FLM", nil, 8192)
			if err != nil {
				r.log.Warn("flm catalog failed", "component", "keyless", "error", err)
				return
			}
			results <- result{"flm", models}
		}()
	}
	if r.cfg.APIAIFree.IsEnabled() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			models, err := r.fetchOpenAICompat(ctx, client, "apiaifree", r.cfg.APIAIFree.BaseURL, r.cfg.APIAIFree.Prefix, "APIsFreeLLM", nil, 16000)
			if err != nil {
				r.log.Warn("apiaifree catalog failed", "component", "keyless", "error", err)
				return
			}
			results <- result{"apiaifree", models}
		}()
	}
	if r.cfg.Horde.IsEnabled() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			models, err := r.fetchHorde(ctx, client)
			if err != nil {
				r.log.Warn("horde catalog failed", "component", "keyless", "error", err)
				return
			}
			results <- result{"horde", models}
		}()
	}
	wg.Wait()
	close(results)

	r.mu.Lock()
	merged := map[string]Model{}
	for _, model := range r.models {
		merged[model.ID] = model
	}
	refreshed := 0
	for item := range results {
		for id, old := range merged {
			if old.Provider == item.provider {
				delete(merged, id)
			}
		}
		for _, model := range item.models {
			merged[model.ID] = model
		}
		refreshed += len(item.models)
	}
	r.replaceLocked(merged)
	total := len(r.models)
	r.mu.Unlock()
	r.log.Info("keyless catalog refreshed", "component", "keyless", "updated", refreshed, "total", total)
}

func (r *Registry) replaceLocked(merged map[string]Model) {
	list := make([]Model, 0, len(merged))
	byID := make(map[string]Model, len(merged))
	for _, model := range merged {
		list = append(list, model)
		byID[model.ID] = model
	}
	sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
	r.models = list
	r.byID = byID
}

func (r *Registry) seed() {
	r.mu.Lock()
	defer r.mu.Unlock()
	merged := map[string]Model{}
	if r.cfg.LLM7.IsEnabled() {
		for _, model := range llm7Seeds(r.cfg.LLM7.Prefix) {
			merged[model.ID] = model
		}
	}
	if r.cfg.OVH.IsEnabled() {
		for _, model := range ovhSeeds(r.cfg.OVH.Prefix) {
			merged[model.ID] = model
		}
	}
	r.replaceLocked(merged)
}

func (r *Registry) fetchJSON(ctx context.Context, client *http.Client, url string, headers map[string]string) (*envelope, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "proxy-llm/1.0")
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, err
	}
	var parsed envelope
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, err
	}
	return &parsed, nil
}

func (r *Registry) fetchKilo(ctx context.Context, client *http.Client) ([]Model, error) {
	parsed, err := r.fetchJSON(ctx, client, r.cfg.Kilo.BaseURL+"/models", nil)
	if err != nil {
		return nil, err
	}
	var free []catalogApiModel
	for _, m := range parsed.Data {
		if m.ID == "" || !kiloFree(m) || !kiloChat(m) {
			continue
		}
		free = append(free, m)
	}
	twins := map[string]bool{}
	for _, m := range free {
		if strings.HasSuffix(m.ID, ":free") {
			twins[strings.TrimSuffix(m.ID, ":free")] = true
		}
	}
	var models []Model
	for _, m := range free {
		if !strings.HasSuffix(m.ID, ":free") && twins[m.ID] {
			continue
		}
		contextWindow := m.ContextLength
		if contextWindow == 0 {
			contextWindow = m.TopProvider.ContextLength
		}
		if contextWindow == 0 {
			contextWindow = 200000
		}
		maxTokens := m.TopProvider.MaxCompletionTokens
		if maxTokens == 0 {
			maxTokens = 32768
		}
		reasoning := contains(m.SupportedParameters, "reasoning")
		tools := len(m.SupportedParameters) == 0 || contains(m.SupportedParameters, "tools")
		vision := contains(m.Architecture.InputModalities, "image")
		name := m.Name
		if name == "" {
			name = m.ID
		}
		models = append(models, Model{
			ID: r.cfg.Kilo.Prefix + m.ID, Provider: "kilo", UpstreamID: m.ID, Name: name,
			ContextWindow: contextWindow, MaxTokens: maxTokens, Reasoning: reasoning, Tools: tools, Vision: vision,
		})
	}
	if len(models) == 0 {
		return nil, fmt.Errorf("no free kilo models")
	}
	return models, nil
}

func kiloFree(m catalogApiModel) bool {
	prompt, okP := numberValue(m.Pricing.Prompt)
	completion, okC := numberValue(m.Pricing.Completion)
	if !okP || !okC {
		return strings.HasSuffix(m.ID, ":free")
	}
	return prompt == 0 && completion == 0
}

func kiloChat(m catalogApiModel) bool {
	lower := strings.ToLower(m.ID)
	for _, skip := range []string{"lyria", "embed", "whisper", "tts", "moderation", "image"} {
		if strings.Contains(lower, skip) {
			return false
		}
	}
	out := m.Architecture.OutputModalities
	return len(out) == 0 || (len(out) == 1 && out[0] == "text")
}

func (r *Registry) fetchLLM7(ctx context.Context, client *http.Client) ([]Model, error) {
	parsed, err := r.fetchJSON(ctx, client, r.cfg.LLM7.BaseURL+"/models", map[string]string{"Authorization": "Bearer unused"})
	if err != nil {
		return nil, err
	}
	seeds := map[string]Model{}
	for _, seed := range llm7Seeds(r.cfg.LLM7.Prefix) {
		seeds[seed.UpstreamID] = seed
	}
	var models []Model
	seen := map[string]bool{}
	for _, m := range parsed.Data {
		if m.ID == "" || m.Tier == "pro" {
			continue
		}
		usageBased := m.UsageBasedOnly != nil && *m.UsageBasedOnly
		if usageBased && m.Tier != "turbo" {
			continue
		}
		seed, seeded := seeds[m.ID]
		contextWindow := 128000
		if m.ContextWindow != nil && m.ContextWindow.Tokens > 0 {
			contextWindow = m.ContextWindow.Tokens
		} else if seeded {
			contextWindow = seed.ContextWindow
		}
		maxTokens := 16384
		if seeded {
			maxTokens = seed.MaxTokens
		}
		tools := true
		if m.Capabilities.Tools != nil {
			tools = *m.Capabilities.Tools
		} else if m.ToolsCalling != nil {
			tools = *m.ToolsCalling
		} else if seeded {
			tools = seed.Tools
		}
		vision := seeded && seed.Vision
		if m.Modalities != nil && contains(m.Modalities.Input, "image") {
			vision = true
		}
		name := m.ID
		if seeded && seed.Name != "" {
			name = seed.Name
		}
		models = append(models, Model{
			ID: r.cfg.LLM7.Prefix + m.ID, Provider: "llm7", UpstreamID: m.ID, Name: name,
			ContextWindow: contextWindow, MaxTokens: maxTokens, Reasoning: m.Reasoning, Tools: tools, Vision: vision,
		})
		seen[m.ID] = true
	}
	for id, seed := range seeds {
		if !seen[id] && (id == "default" || id == "fast") {
			models = append(models, seed)
		}
	}
	if len(models) == 0 {
		return nil, fmt.Errorf("no free llm7 models")
	}
	return models, nil
}

func llm7Seeds(prefix string) []Model {
	return []Model{
		{ID: prefix + "gemma4:31b", Provider: "llm7", UpstreamID: "gemma4:31b", Name: "Gemma 4 31B", ContextWindow: 256000, MaxTokens: 16384, Tools: true, Vision: true},
		{ID: prefix + "gpt-oss:20b", Provider: "llm7", UpstreamID: "gpt-oss:20b", Name: "gpt-oss:20b", ContextWindow: 128000, MaxTokens: 16384, Tools: true},
		{ID: prefix + "mistral-Nemo-Instruct-2407", Provider: "llm7", UpstreamID: "mistral-Nemo-Instruct-2407", Name: "Mistral Nemo Instruct", ContextWindow: 128000, MaxTokens: 16384},
		{ID: prefix + "default", Provider: "llm7", UpstreamID: "default", Name: "LLM7 Default", ContextWindow: 128000, MaxTokens: 8192, Tools: true},
		{ID: prefix + "fast", Provider: "llm7", UpstreamID: "fast", Name: "LLM7 Fast", ContextWindow: 128000, MaxTokens: 8192, Tools: true},
	}
}

var ovhSeedDefs = []struct {
	id        string
	name      string
	reasoning bool
	context   int
	maxTokens int
	vision    bool
}{
	{"gpt-oss-120b", "GPT-OSS 120B", true, 131072, 32768, false},
	{"gpt-oss-20b", "GPT-OSS 20B", true, 131072, 32768, false},
	{"DeepSeek-V4.1-Flash-1017", "DeepSeek V4.1 Flash", true, 1048576, 32768, false},
	{"Qwen3.5-397B-A17B", "Qwen3.5 397B A17B", true, 262144, 65536, true},
	{"Qwen3.8-27B", "Qwen3.8 27B", true, 262144, 32768, true},
	{"Qwen3.6-27B", "Qwen3.6 27B", true, 262144, 65536, true},
	{"qwen3.6-35b-a3b", "Qwen3.6 35B A3B", true, 262144, 32768, true},
	{"Qwen3.5-9B", "Qwen3.5 9B", true, 262144, 65536, true},
	{"qwen3-vl-30b-a3b", "Qwen3 VL 30B A3B", false, 32768, 32768, true},
	{"nemotron3-nano-30b", "Nemotron 3 Nano 30B", true, 262144, 32768, false},
	{"nemotron3-omni-30b", "Nemotron 3 Omni 30B", true, 131072, 32768, true},
	{"gemma-4-26b-a4b", "Gemma 4 26B A4B", false, 262144, 32768, true},
	{"Mistral-Small-3.2-24B-Instruct-2506", "Mistral Small 3.2 24B", false, 131072, 16384, true},
	{"Meta-Llama-3_3-70B-Instruct", "Llama 3.3 70B", false, 131072, 16384, false},
	{"Qwen2.5-VL-72B-Instruct", "Qwen2.5 VL 72B", false, 32768, 32768, true},
	{"laguna-xs-2.1", "Laguna XS 2.1", false, 131072, 16384, false},
	{"Olala-v1.0-mini-7A1B", "Olala 1.0 Mini 7A1B", false, 32768, 16384, false},
}

func ovhSeeds(prefix string) []Model {
	models := make([]Model, 0, len(ovhSeedDefs))
	for _, def := range ovhSeedDefs {
		models = append(models, Model{
			ID: prefix + def.id, Provider: "ovh", UpstreamID: def.id, Name: def.name + " (OVH)",
			ContextWindow: def.context, MaxTokens: def.maxTokens, Reasoning: def.reasoning, Tools: true, Vision: def.vision,
		})
	}
	return models
}

func (r *Registry) fetchOVH(ctx context.Context, client *http.Client) ([]Model, error) {
	parsed, err := r.fetchJSON(ctx, client, r.cfg.OVH.BaseURL+"/models", nil)
	if err != nil {
		return nil, err
	}
	known := map[string]struct {
		name      string
		reasoning bool
		maxTokens int
		vision    bool
	}{}
	for _, def := range ovhSeedDefs {
		known[def.id] = struct {
			name      string
			reasoning bool
			maxTokens int
			vision    bool
		}{def.name, def.reasoning, def.maxTokens, def.vision}
	}
	skipPatterns := []string{"embed", "bge", "whisper", "tts", "stable-diffusion", "guard", "solaria", "nvr-", "summarise", "translate"}
	var models []Model
	for _, m := range parsed.Data {
		if m.ID == "" || m.ContextLength <= 0 {
			continue
		}
		lower := strings.ToLower(m.ID)
		skip := false
		for _, pattern := range skipPatterns {
			if strings.Contains(lower, pattern) {
				skip = true
				break
			}
		}
		if skip {
			continue
		}
		def, seeded := known[m.ID]
		if !seeded {
			// Unknown ids stay out until they are verified by a real request.
			continue
		}
		maxTokens := def.maxTokens
		if m.MaxCompletionTokens > 0 {
			maxTokens = m.MaxCompletionTokens
		}
		models = append(models, Model{
			ID: r.cfg.OVH.Prefix + m.ID, Provider: "ovh", UpstreamID: m.ID, Name: def.name + " (OVH)",
			ContextWindow: m.ContextLength, MaxTokens: maxTokens, Reasoning: def.reasoning, Tools: true, Vision: def.vision,
		})
	}
	if len(models) == 0 {
		return nil, fmt.Errorf("no verified ovh models")
	}
	return models, nil
}

type pollinationsModel struct {
	Name             string   `json:"name"`
	Description      string   `json:"description"`
	Reasoning        bool     `json:"reasoning"`
	Tier             string   `json:"tier"`
	InputModalities  []string `json:"input_modalities"`
	OutputModalities []string `json:"output_modalities"`
	Tools            bool     `json:"tools"`
}

// fetchPollinations loads the anonymous-tier text models from the Pollinations
// catalog. The endpoint returns a bare JSON array, not an OpenAI envelope.
func (r *Registry) fetchPollinations(ctx context.Context, client *http.Client) ([]Model, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.cfg.Pollinations.BaseURL+"/models", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "proxy-llm/1.0")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	var catalog []pollinationsModel
	if err := json.Unmarshal(body, &catalog); err != nil {
		return nil, err
	}
	var models []Model
	for _, m := range catalog {
		if m.Name == "" || m.Tier != "anonymous" {
			continue
		}
		if len(m.OutputModalities) > 0 && (len(m.OutputModalities) != 1 || m.OutputModalities[0] != "text") {
			continue
		}
		name := m.Description
		if name == "" {
			name = m.Name
		}
		models = append(models, Model{
			ID: r.cfg.Pollinations.Prefix + m.Name, Provider: "pollinations", UpstreamID: m.Name, Name: name + " (Pollinations)",
			ContextWindow: 128000, MaxTokens: 8192, Reasoning: m.Reasoning, Tools: m.Tools,
			Vision: contains(m.InputModalities, "image"),
		})
	}
	if len(models) == 0 {
		return nil, fmt.Errorf("no anonymous pollinations models")
	}
	return models, nil
}

// fetchOpenAICompat loads an anonymous OpenAI-compatible catalog that returns
// a standard /models envelope (FLM, APIsFreeLLM).
func (r *Registry) fetchOpenAICompat(ctx context.Context, client *http.Client, provider, base, prefix, label string, headers map[string]string, defaultMaxTokens int) ([]Model, error) {
	parsed, err := r.fetchJSON(ctx, client, base+"/models", headers)
	if err != nil {
		return nil, err
	}
	var models []Model
	for _, m := range parsed.Data {
		if m.ID == "" || !kiloChat(m) {
			continue
		}
		contextWindow := m.ContextLength
		if contextWindow == 0 {
			contextWindow = m.TopProvider.ContextLength
		}
		if contextWindow == 0 {
			contextWindow = 32768
		}
		maxTokens := m.TopProvider.MaxCompletionTokens
		if maxTokens == 0 {
			maxTokens = defaultMaxTokens
		}
		tools := len(m.SupportedParameters) == 0 || contains(m.SupportedParameters, "tools")
		vision := contains(m.Architecture.InputModalities, "image")
		name := m.Name
		if name == "" {
			name = m.ID
		}
		models = append(models, Model{
			ID: prefix + m.ID, Provider: provider, UpstreamID: m.ID, Name: name + " (" + label + ")",
			ContextWindow: contextWindow, MaxTokens: maxTokens, Reasoning: contains(m.SupportedParameters, "reasoning"), Tools: tools, Vision: vision,
		})
	}
	if len(models) == 0 {
		return nil, fmt.Errorf("no %s models", provider)
	}
	return models, nil
}

// fetchHorde loads the AI-Horde OpenAI-compatible catalog, keeping only the
// models that have at least one online volunteer worker. The anonymous key
// 0000000000 is sent unless an API key is configured.
func (r *Registry) fetchHorde(ctx context.Context, client *http.Client) ([]Model, error) {
	headers := map[string]string{}
	if pool := r.keys["horde"]; pool != nil {
		if key, ok := pool.pick(); ok {
			headers["Authorization"] = "Bearer " + key
		}
	}
	if headers["Authorization"] == "" {
		headers["Authorization"] = "Bearer 0000000000"
	}
	parsed, err := r.fetchJSON(ctx, client, r.cfg.Horde.BaseURL+"/models", headers)
	if err != nil {
		return nil, err
	}
	var models []Model
	for _, m := range parsed.Data {
		if m.ID == "" || m.XHorde == nil || m.XHorde.Workers <= 0 || !kiloChat(m) {
			continue
		}
		contextWindow := m.ContextLength
		if contextWindow == 0 {
			contextWindow = m.TopProvider.ContextLength
		}
		if contextWindow == 0 {
			contextWindow = 8192
		}
		maxTokens := m.TopProvider.MaxCompletionTokens
		if maxTokens == 0 || maxTokens > 4096 {
			maxTokens = 4096
		}
		tools := len(m.SupportedParameters) == 0 || contains(m.SupportedParameters, "tools")
		name := m.Name
		if name == "" {
			name = m.ID
		}
		models = append(models, Model{
			ID: r.cfg.Horde.Prefix + m.ID, Provider: "horde", UpstreamID: m.ID, Name: name + " (AI-Horde)",
			ContextWindow: contextWindow, MaxTokens: maxTokens, Reasoning: contains(m.SupportedParameters, "reasoning_effort"), Tools: tools,
			Vision: contains(m.Architecture.InputModalities, "image"),
		})
	}
	if len(models) == 0 {
		return nil, fmt.Errorf("no online horde models")
	}
	return models, nil
}

func numberValue(value any) (float64, bool) {
	switch typed := value.(type) {
	case float64:
		return typed, true
	case int:
		return float64(typed), true
	case string:
		typed = strings.TrimSpace(typed)
		if typed == "" {
			return 0, false
		}
		var parsed float64
		if _, err := fmt.Sscanf(typed, "%g", &parsed); err == nil {
			return parsed, true
		}
	}
	return 0, false
}

func contains(list []string, value string) bool {
	for _, item := range list {
		if strings.EqualFold(item, value) {
			return true
		}
	}
	return false
}
