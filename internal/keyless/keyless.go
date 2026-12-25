// Package keyless serves the anonymous OpenAI-compatible free upstreams taken
// from bansos-router: KiloCode gateway, LLM7 and OVHcloud AI Endpoints.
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
	ID                   string          `json:"id"`
	Name                 string          `json:"name"`
	ContextLength        int             `json:"context_length"`
	ContextWindow        *struct{ Tokens int `json:"tokens"` } `json:"context_window"`
	MaxCompletionTokens  int             `json:"max_completion_tokens"`
	SupportedParameters  []string        `json:"supported_parameters"`
	Architecture         struct {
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
}

// New creates a registry seeded with the pinned OVH and LLM7 fallbacks.
func New(cfg config.ProvidersConfig, log *slog.Logger) *Registry {
	if log == nil {
		log = slog.Default()
	}
	r := &Registry{cfg: cfg, log: log, byID: map[string]Model{}}
	r.seed()
	return r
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
	for _, prefix := range []string{r.cfg.Kilo.Prefix, r.cfg.LLM7.Prefix, r.cfg.OVH.Prefix} {
		if strings.HasPrefix(id, prefix) {
			return true
		}
	}
	return false
}

// Endpoint returns the chat completions URL, extra headers and a body
// sanitizer for a model.
func (r *Registry) Endpoint(model Model) (string, http.Header, func(map[string]any)) {
	headers := http.Header{}
	headers.Set("Content-Type", "application/json")
	headers.Set("Accept", "application/json, text/event-stream")
	headers.Set("User-Agent", "proxy-llm/1.0")
	switch model.Provider {
	case "kilo":
		return r.cfg.Kilo.BaseURL + "/chat/completions", headers, func(body map[string]any) {
			// Kilo's free models reject reasoning_effort.
			delete(body, "reasoning_effort")
		}
	case "llm7":
		headers.Set("Authorization", "Bearer unused")
		return r.cfg.LLM7.BaseURL + "/chat/completions", headers, nil
	case "ovh":
		return r.cfg.OVH.BaseURL + "/chat/completions", headers, nil
	}
	return "", headers, nil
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
	results := make(chan result, 3)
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
