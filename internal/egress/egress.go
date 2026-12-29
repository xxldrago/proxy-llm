// Package egress picks the outbound route for one upstream attempt: a
// rotating Cloudflare WARP exit, a healthy free-list proxy, or direct.
package egress

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"

	"opencode2api/internal/freeproxy"
	"opencode2api/internal/warp"
)

// ErrNoEgress reports that no configured route could be acquired.
var ErrNoEgress = errors.New("no egress route is available")

// Manager owns egress selection. warp returns the current WARP pool, which
// changes when the gateway configuration is reloaded.
type Manager struct {
	warp    func() *warp.Pool
	proxies *freeproxy.Pool
}

// New creates an egress manager. warp may be nil when WARP is disabled.
func New(warpPool func() *warp.Pool, proxies *freeproxy.Pool) *Manager {
	if warpPool == nil {
		warpPool = func() *warp.Pool { return nil }
	}
	return &Manager{warp: warpPool, proxies: proxies}
}

// Route is one acquired outbound route bound to an HTTP client.
type Route struct {
	Kind    string
	Name    string
	client  *http.Client
	report  func(status int, body []byte, retryAfter time.Duration, transportErr bool)
	release func()
	once    sync.Once
	leased  bool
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
		route, err := m.acquire(kind)
		if err == nil {
			return route, nil
		}
	}
	return nil, ErrNoEgress
}

func (m *Manager) acquire(kind string) (*Route, error) {
	switch kind {
	case "warp":
		return m.acquireWARP()
	case "free_proxy":
		return m.acquireProxy()
	case "direct":
		return acquireDirect(), nil
	default:
		return nil, ErrNoEgress
	}
}

func (m *Manager) acquireWARP() (*Route, error) {
	pool := m.warp()
	if pool == nil {
		return nil, errors.New("WARP is not enabled")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	lease, err := pool.Acquire(ctx)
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
	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	route := &Route{Kind: "warp", Name: lease.String(), client: client}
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

func (m *Manager) acquireProxy() (*Route, error) {
	if m.proxies == nil {
		return nil, errors.New("free proxy pool is not enabled")
	}
	proxyURL, ok := m.proxies.Next()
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
	transport.MaxIdleConns = 4
	transport.MaxIdleConnsPerHost = 2
	transport.IdleConnTimeout = 30 * time.Second
	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	route := &Route{Kind: "free_proxy", Name: proxyURL, client: client}
	route.release = func() {
		transport.CloseIdleConnections()
		m.proxies.Advance(proxyURL)
	}
	route.report = func(status int, _ []byte, _ time.Duration, transportErr bool) {
		if transportErr || status == 0 || status == http.StatusProxyAuthRequired || status == http.StatusForbidden || status == http.StatusTooManyRequests || status >= 500 {
			m.proxies.MarkBad(proxyURL, 5*time.Minute)
			return
		}
		m.proxies.MarkGood(proxyURL)
	}
	return route, nil
}

func acquireDirect() *Route {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.ForceAttemptHTTP2 = true
	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	route := &Route{Kind: "direct", Name: "direct", client: client}
	route.release = func() { transport.CloseIdleConnections() }
	return route
}
