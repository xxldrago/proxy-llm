package config

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
)

// DefaultProxySources are the public free proxy lists the gateway can fetch.
// proxifly entries carry their own scheme; TheSpeedX lists are bare host:port
// lines (http.txt / socks5.txt).
var DefaultProxySources = []string{
	"https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/all/data.txt",
	"https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt",
	"https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/socks5.txt",
	"https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/http.txt",
	"https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/socks5.txt",
	"https://raw.githubusercontent.com/clarketm/proxy-list/master/proxy-list-raw.txt",
	"https://raw.githubusercontent.com/roosterkid/openproxylist/main/HTTPS_RAW.txt",
	"https://raw.githubusercontent.com/mmpx12/proxy-list/master/http.txt",
	"https://raw.githubusercontent.com/mmpx12/proxy-list/master/socks5.txt",
	"https://raw.githubusercontent.com/zloi-user/hideip.me/main/http.txt",
	"https://raw.githubusercontent.com/hookzof/socks5_list/master/proxy.txt",
	"https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/http.txt",
	"https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/https.txt",
	"https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/socks5.txt",
	"https://raw.githubusercontent.com/wiki/gfpcom/free-proxy-list/lists/http.txt",
	"https://raw.githubusercontent.com/wiki/gfpcom/free-proxy-list/lists/socks5.txt",
	"https://raw.githubusercontent.com/Zaeem20/FREE_PROXIES_LIST/master/http.txt",
	"https://raw.githubusercontent.com/Zaeem20/FREE_PROXIES_LIST/master/https.txt",
	"https://raw.githubusercontent.com/Zaeem20/FREE_PROXIES_LIST/master/socks5.txt",
}

// DefaultChainOrder is the default strength-ordered failover chain for the
// "auto" (and "strong") alias. Prefixes select a provider: freebuff/, kilo/,
// llm7/, ovh/. An entry without a prefix is an OpenCode Zen model handled by
// the built-in gateway.
var DefaultChainOrder = []string{
	"freebuff/minimax/minimax-m2.7",
	"freebuff/z-ai/glm-5.1",
	"kilo/nvidia/nemotron-3-ultra-550b-a55b:free",
	"kilo/prime-intellect/intellect-4:free",
	"flm/auto",
	"apiaifree/free-ai",
	"pollinations/openai-fast",
	"ovh/DeepSeek-V4.1-Flash-1017",
	"ovh/Qwen3.5-397B-A17B",
	"deepseek-v4.1-flash-free",
	"nemotron-3.5-super-vl-free",
	"hy4-flash-free",
	"big-pickle",
	"mimo-v2.6-flash-free",
	"ovh/gpt-oss-120b",
	"kilo/nvidia/nemotron-3.5-lightning:free",
	"llm7/gpt-oss:20b",
	"horde/Qwen/Qwen4-35B-A3B",
}

// ProvidersConfig enables the extra keyless and account-based upstreams that
// the chain router serves next to the built-in OpenCode Zen/Go gateway.
type ProvidersConfig struct {
	Freebuff     FreebuffConfig        `json:"freebuff"`
	Kilo         KeylessProviderConfig `json:"kilo"`
	LLM7         KeylessProviderConfig `json:"llm7"`
	OVH          KeylessProviderConfig `json:"ovh"`
	Pollinations KeylessProviderConfig `json:"pollinations"`
	FLM          KeylessProviderConfig `json:"flm"`
	APIAIFree    KeylessProviderConfig `json:"apiaifree"`
	Horde        KeylessProviderConfig `json:"horde"`
}

// KeylessProviderConfig configures one anonymous OpenAI-compatible upstream
// (KiloCode gateway, LLM7, OVHcloud AI Endpoints). Enabled defaults to true.
type KeylessProviderConfig struct {
	Enabled *bool    `json:"enabled,omitempty"`
	BaseURL string   `json:"base_url,omitempty"`
	Prefix  string   `json:"prefix,omitempty"`
	APIKeys []string `json:"api_keys,omitempty"`
}

// IsEnabled reports whether the provider is active (default true).
func (k KeylessProviderConfig) IsEnabled() bool {
	return k.Enabled == nil || *k.Enabled
}

// FreebuffConfig configures the Freebuff (codebuff.com) upstream ported from
// Freebuff2API: auth tokens are rotated, every model runs behind a managed
// agent run and a free session.
type FreebuffConfig struct {
	Enabled          *bool    `json:"enabled,omitempty"`
	BaseURL          string   `json:"base_url,omitempty"`
	AuthTokens       []string `json:"auth_tokens,omitempty"`
	RotationInterval string   `json:"rotation_interval,omitempty"`
	RequestTimeout   string   `json:"request_timeout,omitempty"`
	Prefix           string   `json:"prefix,omitempty"`
}

// Active reports whether Freebuff can serve traffic: at least one auth token
// and not explicitly disabled.
func (f FreebuffConfig) Active() bool {
	return (f.Enabled == nil || *f.Enabled) && len(f.AuthTokens) > 0
}

// AnyEnabled reports whether any extra provider can serve traffic. It is used
// to allow a configuration without OpenCode credentials.
func (p ProvidersConfig) AnyEnabled() bool {
	return p.Freebuff.Active() || p.Kilo.IsEnabled() || p.LLM7.IsEnabled() || p.OVH.IsEnabled() || p.Pollinations.IsEnabled() || p.FLM.IsEnabled() || p.APIAIFree.IsEnabled() || p.Horde.IsEnabled()
}

// RelayConfig configures optional user-controlled relay endpoints. A relay
// receives the normal chat request rewritten to the relay URL with
// x-relay-target (the upstream origin) and x-relay-path (the path and query)
// headers. Only origins listed in AllowedTargets may be reached through it;
// an empty list defaults to the configured provider origins. A relay is a
// fixed exit, so it complements WARP and free proxies in egress_order instead
// of replacing them.
type RelayConfig struct {
	// Enabled defaults to true when URLs are configured; an explicit false
	// disables the relay even if URLs remain listed.
	Enabled        *bool    `json:"enabled,omitempty"`
	URLs           []string `json:"urls,omitempty"`
	AllowedTargets []string `json:"allowed_targets,omitempty"`
}

// IsEnabled reports whether relay use is not explicitly disabled.
func (r RelayConfig) IsEnabled() bool { return r.Enabled == nil || *r.Enabled }

// ActiveURLs returns the validated relay URLs when the relay is enabled.
func (r RelayConfig) ActiveURLs() []string {
	if !r.IsEnabled() || len(r.URLs) == 0 {
		return nil
	}
	return r.URLs
}

// FreeProxyConfig configures the free proxy list pool. The lists are fetched
// and health-checked in the background; healthy proxies are used, in the
// configured egress order, as rotating exits for free-model traffic.
type FreeProxyConfig struct {
	Enabled              *bool    `json:"enabled,omitempty"`
	Sources              []string `json:"sources,omitempty"`
	RefreshMinutes       int      `json:"refresh_minutes,omitempty"`
	MaxProxies           int      `json:"max_proxies,omitempty"`
	HealthConcurrency    int      `json:"health_concurrency,omitempty"`
	HealthTimeoutSeconds int      `json:"health_timeout_seconds,omitempty"`
	HealthURL            string   `json:"health_url,omitempty"`
	UpstreamHealthURLs   []string `json:"upstream_health_urls,omitempty"`
	EgressOrder          []string `json:"egress_order,omitempty"`
}

// IsEnabled reports whether the free proxy list pool is enabled (default off).
func (f FreeProxyConfig) IsEnabled() bool { return f.Enabled != nil && *f.Enabled }

// ChainConfig tunes the automatic model failover chain. Aliases maps a public
// alias (for example "auto") to an ordered list of model IDs; when one model
// hits its quota or rate limit, the next model in the list is tried. With
// AutoFailover on (default), a request for a single model falls back along the
// "auto" chain too.
type ChainConfig struct {
	Aliases              map[string][]string `json:"aliases,omitempty"`
	AutoFailover         *bool               `json:"auto_failover,omitempty"`
	MaxFailoverModels    int                 `json:"max_failover_models,omitempty"`
	ModelCooldownSeconds int                 `json:"model_cooldown_seconds,omitempty"`
	EgressRetries        int                 `json:"egress_retries,omitempty"`
	// ProviderBackoff enables an optional circuit breaker per keyless provider
	// (kilo, llm7, ovh, pollinations, flm, apiaifree, horde, freebuff). After
	// Threshold consecutive failures, or a failed half-open probe, all models
	// of that provider are skipped for BaseSeconds, doubling on every trip up to
	// MaxSeconds. An absent block leaves the breaker disabled.
	ProviderBackoff *ProviderBackoffConfig `json:"provider_backoff,omitempty"`
}

// ProviderBackoffConfig tunes the per-provider circuit breaker. Zero fields
// take the defaults in normalizeChain.
type ProviderBackoffConfig struct {
	Threshold   int `json:"threshold,omitempty"`
	BaseSeconds int `json:"base_seconds,omitempty"`
	MaxSeconds  int `json:"max_seconds,omitempty"`
}

// AutoFailoverEnabled reports whether single-model requests fall back to the
// chain (default true).
func (c ChainConfig) AutoFailoverEnabled() bool {
	return c.AutoFailover == nil || *c.AutoFailover
}

var aliasNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

func normalizeProviders(p *ProvidersConfig) error {
	defaults := []struct {
		name string
		cfg  *KeylessProviderConfig
		base string
	}{
		{"kilo", &p.Kilo, "https://api.kilo.ai/api/gateway"},
		{"llm7", &p.LLM7, "https://api.llm7.io/v1"},
		{"ovh", &p.OVH, "https://oai.endpoints.kepler.ai.cloud.ovh.net/v1"},
		{"pollinations", &p.Pollinations, "https://text.pollinations.ai"},
		{"flm", &p.FLM, "https://flm.stonech.at/v1"},
		{"apiaifree", &p.APIAIFree, "https://api.apiaifree.com/v1"},
		{"horde", &p.Horde, "https://oai.aihorde.net/v1"},
	}
	for _, item := range defaults {
		item.cfg.BaseURL = strings.TrimRight(strings.TrimSpace(item.cfg.BaseURL), "/")
		if item.cfg.BaseURL == "" {
			item.cfg.BaseURL = item.base
		}
		parsed, err := url.Parse(item.cfg.BaseURL)
		if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
			return fmt.Errorf("providers.%s.base_url must be an http or https URL", item.name)
		}
		item.cfg.Prefix = normalizePrefix(item.cfg.Prefix, item.name+"/")
		trimList(&item.cfg.APIKeys)
	}
	fb := &p.Freebuff
	fb.BaseURL = strings.TrimRight(strings.TrimSpace(fb.BaseURL), "/")
	if fb.BaseURL == "" {
		fb.BaseURL = "https://www.codebuff.com"
	}
	parsed, err := url.Parse(fb.BaseURL)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return errors.New("providers.freebuff.base_url must be an http or https URL")
	}
	fb.Prefix = normalizePrefix(fb.Prefix, "freebuff/")
	trimList(&fb.AuthTokens)
	fb.RotationInterval = strings.TrimSpace(fb.RotationInterval)
	if fb.RotationInterval == "" {
		fb.RotationInterval = "6h"
	}
	if d, err := time.ParseDuration(fb.RotationInterval); err != nil || d <= 0 {
		return errors.New("providers.freebuff.rotation_interval must be a positive duration such as 6h")
	}
	fb.RequestTimeout = strings.TrimSpace(fb.RequestTimeout)
	if fb.RequestTimeout == "" {
		fb.RequestTimeout = "15m"
	}
	if d, err := time.ParseDuration(fb.RequestTimeout); err != nil || d <= 0 {
		return errors.New("providers.freebuff.request_timeout must be a positive duration such as 15m")
	}
	return nil
}

func normalizePrefix(raw, fallback string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		raw = fallback
	}
	raw = strings.Trim(raw, "/")
	if raw == "" || strings.ContainsAny(raw, " \t\n/") {
		raw = strings.TrimSuffix(fallback, "/")
	}
	return raw + "/"
}

// normalizeRelay validates relay endpoints and the upstream origins they may
// target. An empty allowlist is derived from the configured provider origins,
// which keeps the relay usable after a credential-free config is written while
// still refusing arbitrary third-party targets.
func normalizeRelay(r *RelayConfig, providers ProvidersConfig) error {
	urls := make([]string, 0, len(r.URLs))
	seen := map[string]bool{}
	for _, raw := range r.URLs {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		parsed, err := url.Parse(raw)
		if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
			return fmt.Errorf("relay.urls contains an invalid URL %q", RedactURL(raw))
		}
		if parsed.User != nil {
			return errors.New("relay.urls must not contain credentials")
		}
		if parsed.Fragment != "" {
			return errors.New("relay.urls must not contain a fragment")
		}
		if !seen[raw] {
			seen[raw] = true
			urls = append(urls, raw)
		}
	}
	r.URLs = urls
	if r.Enabled != nil && *r.Enabled && len(r.URLs) == 0 {
		return errors.New("relay.urls must list at least one relay URL when relay.enabled is true")
	}
	var targets []string
	if len(r.AllowedTargets) == 0 {
		targets = providerOrigins(providers)
	} else {
		targetSeen := map[string]bool{}
		for _, raw := range r.AllowedTargets {
			origin, err := normalizeOrigin(raw)
			if err != nil {
				return fmt.Errorf("relay.allowed_targets contains an invalid origin %q: %w", RedactURL(raw), err)
			}
			if !targetSeen[origin] {
				targetSeen[origin] = true
				targets = append(targets, origin)
			}
		}
	}
	r.AllowedTargets = targets
	if (r.Enabled == nil || *r.Enabled) && len(r.URLs) > 0 && len(r.AllowedTargets) == 0 {
		return errors.New("relay.allowed_targets must list at least one allowed upstream origin")
	}
	return nil
}

func normalizeOrigin(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return "", errors.New("must be an http or https URL")
	}
	if parsed.User != nil {
		return "", errors.New("must not contain credentials")
	}
	if (parsed.Path != "" && parsed.Path != "/") || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", errors.New("must be an origin without path, query or fragment")
	}
	return strings.ToLower(parsed.Scheme) + "://" + strings.ToLower(parsed.Host), nil
}

func providerOrigins(p ProvidersConfig) []string {
	seen := map[string]bool{}
	var out []string
	add := func(base string) {
		parsed, err := url.Parse(strings.TrimSpace(base))
		if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
			return
		}
		origin := strings.ToLower(parsed.Scheme) + "://" + strings.ToLower(parsed.Host)
		if seen[origin] {
			return
		}
		seen[origin] = true
		out = append(out, origin)
	}
	add(p.Kilo.BaseURL)
	add(p.LLM7.BaseURL)
	add(p.OVH.BaseURL)
	add(p.Pollinations.BaseURL)
	add(p.FLM.BaseURL)
	add(p.APIAIFree.BaseURL)
	add(p.Horde.BaseURL)
	add(p.Freebuff.BaseURL)
	return out
}

func normalizeFreeProxies(f *FreeProxyConfig) error {
	trimList(&f.Sources)
	if len(f.Sources) == 0 {
		f.Sources = append([]string(nil), DefaultProxySources...)
	}
	for _, source := range f.Sources {
		parsed, err := url.Parse(source)
		if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
			return fmt.Errorf("free_proxies.sources contains an invalid URL %q", RedactURL(source))
		}
	}
	if f.RefreshMinutes == 0 {
		f.RefreshMinutes = 15
	}
	if f.RefreshMinutes < 1 || f.RefreshMinutes > 1440 {
		return errors.New("free_proxies.refresh_minutes must be between 1 and 1440")
	}
	if f.MaxProxies == 0 {
		f.MaxProxies = 500
	}
	if f.MaxProxies < 1 || f.MaxProxies > 5000 {
		return errors.New("free_proxies.max_proxies must be between 1 and 5000")
	}
	if f.HealthConcurrency == 0 {
		f.HealthConcurrency = 100
	}
	if f.HealthConcurrency < 1 || f.HealthConcurrency > 500 {
		return errors.New("free_proxies.health_concurrency must be between 1 and 500")
	}
	if f.HealthTimeoutSeconds == 0 {
		f.HealthTimeoutSeconds = 8
	}
	if f.HealthTimeoutSeconds < 1 || f.HealthTimeoutSeconds > 120 {
		return errors.New("free_proxies.health_timeout_seconds must be between 1 and 120")
	}
	f.HealthURL = strings.TrimSpace(f.HealthURL)
	if f.HealthURL == "" {
		f.HealthURL = "https://www.cloudflare.com/cdn-cgi/trace"
	}
	if parsed, err := url.Parse(f.HealthURL); err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return errors.New("free_proxies.health_url must be an http or https URL")
	}
	trimList(&f.UpstreamHealthURLs)
	for _, target := range f.UpstreamHealthURLs {
		parsed, err := url.Parse(target)
		if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
			return fmt.Errorf("free_proxies.upstream_health_urls contains an invalid URL %q", RedactURL(target))
		}
	}
	if len(f.EgressOrder) == 0 {
		f.EgressOrder = []string{"warp", "free_proxy", "direct"}
	}
	order := make([]string, 0, len(f.EgressOrder))
	for _, kind := range f.EgressOrder {
		kind = strings.ToLower(strings.TrimSpace(kind))
		switch kind {
		case "warp", "free_proxy", "relay", "direct":
		default:
			return fmt.Errorf("free_proxies.egress_order contains unknown route %q (use warp, free_proxy, relay or direct)", kind)
		}
		if !slices.Contains(order, kind) {
			order = append(order, kind)
		}
	}
	f.EgressOrder = order
	return nil
}

// upstreamHealthURLs derives proxy health targets from the enabled upstream
// providers. A free proxy must reach at least one real API domain, not only
// the generic health URL.
func upstreamHealthURLs(p ProvidersConfig) []string {
	var out []string
	seen := make(map[string]bool)
	add := func(base string, enabled bool) {
		if !enabled {
			return
		}
		parsed, err := url.Parse(strings.TrimSpace(base))
		if err != nil || parsed.Host == "" {
			return
		}
		root := parsed.Scheme + "://" + parsed.Host
		if seen[root] {
			return
		}
		seen[root] = true
		out = append(out, root)
	}
	add(p.Kilo.BaseURL, p.Kilo.IsEnabled())
	add(p.LLM7.BaseURL, p.LLM7.IsEnabled())
	add(p.OVH.BaseURL, p.OVH.IsEnabled())
	add(p.Pollinations.BaseURL, p.Pollinations.IsEnabled())
	add(p.FLM.BaseURL, p.FLM.IsEnabled())
	add(p.APIAIFree.BaseURL, p.APIAIFree.IsEnabled())
	add(p.Horde.BaseURL, p.Horde.IsEnabled())
	add(p.Freebuff.BaseURL, p.Freebuff.Active())
	return out
}

func normalizeChain(c *ChainConfig) error {
	if len(c.Aliases) == 0 {
		c.Aliases = map[string][]string{
			"auto":   append([]string(nil), DefaultChainOrder...),
			"strong": append([]string(nil), DefaultChainOrder...),
		}
	}
	for alias, list := range c.Aliases {
		if !aliasNamePattern.MatchString(alias) {
			return fmt.Errorf("chain.aliases contains an invalid alias name %q", alias)
		}
		cleaned := make([]string, 0, len(list))
		for _, model := range list {
			model = strings.TrimSpace(model)
			if model != "" && !slices.Contains(cleaned, model) {
				cleaned = append(cleaned, model)
			}
		}
		if len(cleaned) == 0 {
			return fmt.Errorf("chain.aliases[%q] must list at least one model", alias)
		}
		c.Aliases[alias] = cleaned
	}
	if c.MaxFailoverModels == 0 {
		c.MaxFailoverModels = 8
	}
	if c.MaxFailoverModels < 1 || c.MaxFailoverModels > 32 {
		return errors.New("chain.max_failover_models must be between 1 and 32")
	}
	if c.ModelCooldownSeconds == 0 {
		c.ModelCooldownSeconds = 60
	}
	if c.ModelCooldownSeconds < 5 || c.ModelCooldownSeconds > 3600 {
		return errors.New("chain.model_cooldown_seconds must be between 5 and 3600")
	}
	if c.EgressRetries == 0 {
		c.EgressRetries = 2
	}
	if c.EgressRetries < 1 || c.EgressRetries > 10 {
		return errors.New("chain.egress_retries must be between 1 and 10")
	}
	if b := c.ProviderBackoff; b != nil {
		if b.Threshold == 0 {
			b.Threshold = 6
		}
		if b.BaseSeconds == 0 {
			b.BaseSeconds = 60
		}
		if b.MaxSeconds == 0 {
			b.MaxSeconds = 900
		}
		if b.Threshold < 1 {
			return errors.New("chain.provider_backoff.threshold must be at least 1")
		}
		if b.BaseSeconds < 1 {
			return errors.New("chain.provider_backoff.base_seconds must be at least 1")
		}
		if b.MaxSeconds < b.BaseSeconds {
			return errors.New("chain.provider_backoff.max_seconds must not be smaller than base_seconds")
		}
	}
	return nil
}
