// Package egress picks the outbound route for one upstream attempt: a
// rotating Cloudflare WARP exit, a healthy free-list proxy, or direct.
package egress

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"opencode2api/internal/failure"
	"opencode2api/internal/freeproxy"
	"opencode2api/internal/warp"
)

// ErrNoEgress reports that no configured route could be acquired.
var ErrNoEgress = errors.New("no egress route is available")

// Options configures per-exit cooldowns and optional user relay endpoints.
// Zero cooldown values use the same defaults as the upstream anonymous lane: a
// short exponential failure cooldown and a 15 minute free-tier IP-abuse block.
type Options struct {
	FailureCooldown time.Duration
	FreeTierBlock   time.Duration
	// ResponseHeaderTimeout bounds the wait for upstream response headers on
	// every route. Zero leaves the transport default in place.
	ResponseHeaderTimeout time.Duration
	// RelayURLs are user-controlled relay endpoints. When empty the relay
	// egress kind is unavailable.
	RelayURLs []string
	// RelayTargets is the allowlist of upstream origins a relay may target.
	RelayTargets []string
	Logger       *slog.Logger
}

const (
	defaultFailureCooldown = 15 * time.Second
	defaultFreeTierBlock   = 15 * time.Minute
	freeProxyHeaderTimeout = 8 * time.Second
	relayRateLimitCooldown = 5 * time.Minute
)

// Manager owns egress selection. warp returns the current WARP pool, which
// changes when the gateway configuration is reloaded.
type Manager struct {
	warp            func() *warp.Pool
	proxies         *freeproxy.Pool
	failureCooldown time.Duration
	freeTierBlock   time.Duration

	responseHeaderTimeout time.Duration

	relayURLs    []string
	relayTargets map[string]bool
	relayCursor  int
	relayCooling map[string]time.Time
	relayMu      sync.Mutex
	logger       *slog.Logger
}

// New creates an egress manager with the default cooldowns. warp may be nil
// when WARP is disabled.
func New(warpPool func() *warp.Pool, proxies *freeproxy.Pool) *Manager {
	return NewWithOptions(warpPool, proxies, Options{})
}

// NewWithOptions creates an egress manager with explicit exit cooldowns.
func NewWithOptions(warpPool func() *warp.Pool, proxies *freeproxy.Pool, opts Options) *Manager {
	if warpPool == nil {
		warpPool = func() *warp.Pool { return nil }
	}
	if opts.FailureCooldown <= 0 {
		opts.FailureCooldown = defaultFailureCooldown
	}
	if opts.FreeTierBlock <= 0 {
		opts.FreeTierBlock = defaultFreeTierBlock
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	relays := make([]string, 0, len(opts.RelayURLs))
	for _, raw := range opts.RelayURLs {
		raw = strings.TrimSpace(raw)
		if raw != "" {
			relays = append(relays, raw)
		}
	}
	targets := make(map[string]bool, len(opts.RelayTargets))
	for _, raw := range opts.RelayTargets {
		if origin := normalizeOrigin(raw); origin != "" {
			targets[origin] = true
		}
	}
	return &Manager{
		warp:                  warpPool,
		proxies:               proxies,
		failureCooldown:       opts.FailureCooldown,
		freeTierBlock:         opts.FreeTierBlock,
		responseHeaderTimeout: opts.ResponseHeaderTimeout,
		relayURLs:             relays,
		relayTargets:          targets,
		relayCooling:          map[string]time.Time{},
		logger:                opts.Logger,
	}
}

// applyResponseHeaderTimeout sets the wait for upstream response headers.
// max caps it for a route kind; zero means no extra cap.
func (m *Manager) applyResponseHeaderTimeout(transport *http.Transport, max time.Duration) {
	timeout := m.responseHeaderTimeout
	if timeout <= 0 {
		return
	}
	if max > 0 && timeout > max {
		timeout = max
	}
	transport.ResponseHeaderTimeout = timeout
}

func normalizeOrigin(raw string) string {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return ""
	}
	return strings.ToLower(parsed.Scheme) + "://" + strings.ToLower(parsed.Host)
}

// Route is one acquired outbound route bound to an HTTP client.
type Route struct {
	Kind    string
	Name    string
	key     string
	client  *http.Client
	report  func(status int, body []byte, retryAfter time.Duration, transportErr bool)
	release func()
	once    sync.Once
	leased  bool
}

// Key identifies this exit within one request so retries never reuse the same
// WARP egress /64, proxy URL or direct route. It is also the cooldown scope
// used to park a model/exit pair.
func (r *Route) Key() string {
	if r == nil {
		return ""
	}
	if r.key != "" {
		return r.key
	}
	if r.Name != "" {
		return r.Kind + ":" + r.Name
	}
	return r.Kind
}

// Client returns the route's HTTP client.
func (r *Route) Client() *http.Client { return r.client }

// Close releases the route's resources (idle connections and a WARP lease).
func (r *Route) Close() {
	if r == nil {
		return
	}
	r.once.Do(func() {
		if r.release != nil {
			r.release()
		}
	})
}

// Report tells the route's pool how the attempt ended so a rate-limited or
// broken exit is rotated out.
func (r *Route) Report(status int, body []byte, retryAfter time.Duration, transportErr bool) {
	if r == nil || r.report == nil {
		return
	}
	r.report(status, body, retryAfter, transportErr)
}

// Acquire returns the first available route in order, starting at start.
// Callers pass the attempt number so every request begins with the first
// kind (WARP) and retries then move through the list (proxy, direct). Kinds
// in skip are not tried, which lets a caller move on after a transport
// failure. The caller must Close the route.
func (m *Manager) Acquire(order []string, skip map[string]bool, start int) (*Route, error) {
	if len(order) == 0 {
		order = []string{"direct"}
	}
	if start < 0 {
		start = 0
	}
	start %= len(order)
	for offset := 0; offset < len(order); offset++ {
		index := (start + offset) % len(order)
		kind := order[index]
		if skip[kind] {
			continue
		}
		route, err := m.AcquireKind(kind, nil)
		if err == nil {
			return route, nil
		}
	}
	return nil, ErrNoEgress
}

// AcquireKind acquires a fresh route of one kind that is not already in tried.
// A WARP pool returns an exit on an untried egress scope, a free-proxy pool
// returns a proxy that is neither cooling, blocked nor already tried, and direct
// can be used once per request.
func (m *Manager) AcquireKind(kind string, tried map[string]bool) (*Route, error) {
	switch kind {
	case "warp":
		return m.acquireWARP(tried)
	case "free_proxy":
		return m.acquireProxy(tried)
	case "relay":
		return m.acquireRelay(tried)
	case "direct":
		if tried != nil && tried["direct:direct"] {
			return nil, ErrNoEgress
		}
		return m.acquireDirect(), nil
	default:
		return nil, ErrNoEgress
	}
}

func (m *Manager) acquireWARP(tried map[string]bool) (*Route, error) {
	pool := m.warp()
	if pool == nil {
		return nil, errors.New("WARP is not enabled")
	}
	excluded := map[string]bool{}
	for key := range tried {
		if strings.HasPrefix(key, "warp:") {
			excluded[strings.TrimPrefix(key, "warp:")] = true
		}
	}
	// Only after a WARP attempt already failed do we require an untried
	// active exit. A cold pool still waits for its first preload.
	if len(excluded) > 0 && !pool.HasUntriedActive(excluded) {
		return nil, warp.ErrNoUntriedExit
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	lease, err := pool.AcquireExcluding(ctx, excluded)
	if err != nil {
		return nil, err
	}
	dial := func(ctx context.Context, _, address string) (net.Conn, error) {
		return lease.DialContext(ctx, lease.DialNetwork(), address)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DialContext = dial
	transport.ForceAttemptHTTP2 = false
	transport.TLSNextProto = make(map[string]func(authority string, c *tls.Conn) http.RoundTripper)
	transport.TLSClientConfig = &tls.Config{NextProtos: []string{"http/1.1"}}
	transport.MaxIdleConns = 16
	transport.MaxIdleConnsPerHost = 8
	transport.IdleConnTimeout = 60 * time.Second
	m.applyResponseHeaderTimeout(transport, 0)
	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	route := &Route{Kind: "warp", Name: lease.String(), key: "warp:" + lease.EgressKey(), client: client}
	route.release = func() {
		transport.CloseIdleConnections()
		lease.Release()
	}
	route.report = func(status int, body []byte, retryAfter time.Duration, transportErr bool) {
		if transportErr {
			pool.Fail(lease, "transport error")
			return
		}
		if status > 0 {
			pool.ReportWithRetryAfter(lease, status, body, retryAfter)
		}
	}
	return route, nil
}

func (m *Manager) acquireProxy(tried map[string]bool) (*Route, error) {
	if m.proxies == nil {
		return nil, errors.New("free proxy pool is not enabled")
	}
	excluded := map[string]bool{}
	for key := range tried {
		if strings.HasPrefix(key, "free_proxy:") {
			excluded[strings.TrimPrefix(key, "free_proxy:")] = true
		}
	}
	proxyURL, ok := m.proxies.NextExcluding(excluded)
	if !ok {
		return nil, errors.New("no healthy free proxy")
	}
	parsed, err := url.Parse(proxyURL)
	if err != nil {
		return nil, err
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = http.ProxyURL(parsed)
	transport.ForceAttemptHTTP2 = false
	transport.TLSHandshakeTimeout = 10 * time.Second
	m.applyResponseHeaderTimeout(transport, freeProxyHeaderTimeout)
	transport.MaxIdleConns = 4
	transport.MaxIdleConnsPerHost = 2
	transport.IdleConnTimeout = 30 * time.Second
	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	route := &Route{Kind: "free_proxy", Name: proxyURL, key: "free_proxy:" + proxyURL, client: client}
	route.release = func() {
		transport.CloseIdleConnections()
		m.proxies.Advance(proxyURL)
	}
	route.report = func(status int, body []byte, retryAfter time.Duration, transportErr bool) {
		if transportErr || status == 0 {
			m.proxies.MarkFailure(proxyURL, m.failureCooldown, retryAfter)
			return
		}
		if failure.IsNetworkAbuseBlock(status, body) {
			// The IP abuse block is a property of the exit, not of the request
			// or credential: keep the proxy out of rotation for the full TTL
			// and never clear it on a later response from the same exit.
			m.proxies.MarkBlocked(proxyURL, m.freeTierBlock)
			return
		}
		if status == http.StatusUnauthorized || status == http.StatusForbidden || status == http.StatusProxyAuthRequired || status == http.StatusTooManyRequests || status >= 500 {
			m.proxies.MarkFailure(proxyURL, m.failureCooldown, retryAfter)
			return
		}
		m.proxies.MarkGood(proxyURL)
	}
	return route, nil
}

// relayTransport rewrites an upstream request to a user relay, passing the
// original origin and path in x-relay-target / x-relay-path. Only allowlisted
// origins are ever sent through the relay.
type relayTransport struct {
	base     http.RoundTripper
	relayURL *url.URL
	allowed  map[string]bool
}

func (t *relayTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, errors.New("relay request has no URL")
	}
	origin := strings.ToLower(req.URL.Scheme) + "://" + strings.ToLower(req.URL.Host)
	if !t.allowed[origin] {
		return nil, fmt.Errorf("relay target %s is not in the allowlist", origin)
	}
	clone := req.Clone(req.Context())
	clone.URL = &url.URL{
		Scheme:   t.relayURL.Scheme,
		Host:     t.relayURL.Host,
		Path:     t.relayURL.Path,
		RawQuery: t.relayURL.RawQuery,
	}
	if clone.URL.Path == "" {
		clone.URL.Path = "/"
	}
	clone.Host = ""
	clone.Header = req.Header.Clone()
	if clone.Header == nil {
		clone.Header = make(http.Header)
	}
	clone.Header.Set("x-relay-target", origin)
	clone.Header.Set("x-relay-path", req.URL.RequestURI())
	return t.base.RoundTrip(clone)
}

func (m *Manager) acquireRelay(tried map[string]bool) (*Route, error) {
	if len(m.relayURLs) == 0 || len(m.relayTargets) == 0 {
		return nil, errors.New("relay is not configured")
	}
	now := time.Now()
	m.relayMu.Lock()
	var chosen string
	n := len(m.relayURLs)
	for offset := 0; offset < n; offset++ {
		index := (m.relayCursor + offset) % n
		candidate := m.relayURLs[index]
		if tried != nil && tried["relay:"+candidate] {
			continue
		}
		if until := m.relayCooling[candidate]; until.After(now) {
			continue
		}
		m.relayCursor = (index + 1) % n
		chosen = candidate
		break
	}
	m.relayMu.Unlock()
	if chosen == "" {
		return nil, errors.New("no healthy relay endpoint")
	}
	parsed, err := url.Parse(chosen)
	if err != nil || parsed.Host == "" {
		return nil, fmt.Errorf("invalid relay URL")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	m.applyResponseHeaderTimeout(transport, 0)
	client := &http.Client{
		Transport: &relayTransport{base: transport, relayURL: parsed, allowed: m.relayTargets},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	route := &Route{Kind: "relay", Name: chosen, key: "relay:" + chosen, client: client}
	route.release = func() { transport.CloseIdleConnections() }
	route.report = func(status int, body []byte, retryAfter time.Duration, transportErr bool) {
		now := time.Now()
		m.relayMu.Lock()
		defer m.relayMu.Unlock()
		if status >= 200 && status < 300 && !transportErr {
			delete(m.relayCooling, chosen)
			return
		}
		cooldown := time.Duration(0)
		switch {
		case transportErr || status == 0:
			cooldown = m.failureCooldown
		case failure.IsNetworkAbuseBlock(status, body):
			cooldown = m.freeTierBlock
		case status == http.StatusTooManyRequests || status == http.StatusPaymentRequired:
			// A relay that answers 429 is rate limited as an egress path;
			// keep it out of rotation longer than a transient failure.
			cooldown = relayRateLimitCooldown
		case status == http.StatusUnauthorized || status == http.StatusForbidden || status == http.StatusProxyAuthRequired || status >= 500:
			cooldown = m.failureCooldown
		default:
			return
		}
		if retryAfter > cooldown {
			cooldown = retryAfter
		}
		if cooldown > m.freeTierBlock {
			cooldown = m.freeTierBlock
		}
		if until := now.Add(cooldown); until.After(m.relayCooling[chosen]) {
			m.relayCooling[chosen] = until
		}
		m.logger.Warn("relay exit cooled down", "component", "egress", "relay", chosen, "status", status, "transport_error", transportErr, "cooldown", cooldown.Round(time.Second))
	}
	return route, nil
}

func (m *Manager) acquireDirect() *Route {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.ForceAttemptHTTP2 = true
	m.applyResponseHeaderTimeout(transport, 0)
	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	route := &Route{Kind: "direct", Name: "direct", key: "direct:direct", client: client}
	route.release = func() { transport.CloseIdleConnections() }
	return route
}
