// Package freeproxy fetches public free proxy lists, validates the proxies and
// hands healthy ones to the egress router as rotating exits.
package freeproxy

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/proxy"

	"opencode2api/internal/config"
)

// Entry is one proxy candidate with its health bookkeeping.
type Entry struct {
	URL          string
	Latency      time.Duration
	Failures     int
	CoolingUntil time.Time
	// BlockedUntil is the free-tier IP abuse block. Unlike CoolingUntil it is
	// not cleared by a response from the same exit: only another exit can serve
	// traffic until the block expires.
	BlockedUntil time.Time
}

// Pool owns the health-checked free proxy list.
type Pool struct {
	cfg    config.FreeProxyConfig
	log    *slog.Logger
	client *http.Client

	mu          sync.RWMutex
	entries     []*Entry
	cursor      int
	lastRefresh time.Time
	lastError   string
}

// New creates an empty pool. Call Start (or Refresh) to fill it.
func New(cfg config.FreeProxyConfig, log *slog.Logger) *Pool {
	if log == nil {
		log = slog.Default()
	}
	return &Pool{
		cfg: cfg,
		log: log,
		client: &http.Client{
			Timeout: 25 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

// Start refreshes the pool once in the background and then on the configured
// interval until ctx ends.
func (p *Pool) Start(ctx context.Context) {
	go func() {
		p.Refresh(ctx)
		ticker := time.NewTicker(time.Duration(p.cfg.RefreshMinutes) * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				p.Refresh(ctx)
			}
		}
	}()
}

// Refresh fetches every source, validates the candidates through the health
// URL and replaces the pool with the healthy ones, best latency first.
func (p *Pool) Refresh(ctx context.Context) {
	started := time.Now()
	candidates := p.gather(ctx)
	p.log.Info("free proxy candidates gathered", "component", "freeproxy", "candidates", len(candidates))
	if len(candidates) == 0 {
		p.mu.Lock()
		p.lastError = "no proxy candidates fetched"
		p.mu.Unlock()
		p.log.Warn("free proxy refresh fetched no candidates", "component", "freeproxy")
		return
	}
	limit := p.cfg.MaxProxies * 10
	if limit < 1000 {
		limit = 1000
	}
	if len(candidates) > limit {
		candidates = candidates[:limit]
	}
	healthy := p.validate(ctx, candidates)
	sort.Slice(healthy, func(i, j int) bool { return healthy[i].Latency < healthy[j].Latency })
	if len(healthy) > p.cfg.MaxProxies {
		healthy = healthy[:p.cfg.MaxProxies]
	}
	p.mu.Lock()
	previous := make(map[string]Entry, len(p.entries))
	for _, entry := range p.entries {
		previous[entry.URL] = *entry
	}
	for _, entry := range healthy {
		if old, ok := previous[entry.URL]; ok {
			entry.Failures = old.Failures
			entry.CoolingUntil = old.CoolingUntil
			entry.BlockedUntil = old.BlockedUntil
		}
	}
	if len(healthy) > 0 {
		p.entries = healthy
		p.cursor = 0
		p.lastError = ""
	} else {
		p.lastError = "no healthy proxies found"
	}
	p.lastRefresh = time.Now()
	count := len(p.entries)
	p.mu.Unlock()
	p.log.Info("free proxy pool refreshed", "component", "freeproxy", "candidates", len(candidates), "healthy", len(healthy), "pool", count, "elapsed", time.Since(started).Round(time.Second))
}

func (p *Pool) gather(ctx context.Context) []string {
	type result struct {
		lines  []string
		source string
	}
	results := make(chan result, len(p.cfg.Sources))
	var wg sync.WaitGroup
	for _, source := range p.cfg.Sources {
		wg.Add(1)
		go func(source string) {
			defer wg.Done()
			lines, err := p.fetchSource(ctx, source)
			if err != nil {
				p.log.Warn("free proxy source failed", "component", "freeproxy", "source", config.RedactURL(source), "error", err)
				return
			}
			results <- result{lines: lines, source: source}
		}(source)
	}
	wg.Wait()
	close(results)
	// Interleave sources so one big list does not dominate the candidate set.
	var buckets [][]string
	for r := range results {
		buckets = append(buckets, normalizeLines(r.lines, defaultScheme(r.source)))
	}
	var merged []string
	seen := make(map[string]bool)
	for i := 0; ; i++ {
		added := false
		for _, bucket := range buckets {
			if i < len(bucket) {
				added = true
				if !seen[bucket[i]] {
					seen[bucket[i]] = true
					merged = append(merged, bucket[i])
				}
			}
		}
		if !added {
			break
		}
	}
	return merged
}

func (p *Pool) fetchSource(ctx context.Context, source string) ([]string, error) {
	reqCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, source, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "proxy-llm/1.0")
	resp, err := p.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	var lines []string
	scanner := bufio.NewScanner(io.LimitReader(resp.Body, 16<<20))
	scanner.Buffer(make([]byte, 4096), 1<<20)
	for scanner.Scan() {
		lines = append(lines, scanner.Text())
	}
	// JSON lists (proxifly data.json and friends): extract "proxy" values.
	joined := strings.Join(lines, "\n")
	if strings.HasPrefix(strings.TrimSpace(joined), "[") {
		var extracted []string
		for _, part := range strings.Split(joined, "\"proxy\"") {
			idx := strings.Index(part, "\"")
			if idx < 0 {
				continue
			}
			rest := part[idx+1:]
			end := strings.Index(rest, "\"")
			if end > 0 {
				extracted = append(extracted, rest[:end])
			}
		}
		if len(extracted) > 0 {
			return extracted, nil
		}
	}
	return lines, nil
}

func defaultScheme(source string) string {
	lower := strings.ToLower(source)
	switch {
	case strings.Contains(lower, "socks5"):
		return "socks5"
	case strings.Contains(lower, "socks4"):
		return "socks4"
	default:
		return "http"
	}
}

func normalizeLines(lines []string, scheme string) []string {
	var out []string
	seen := make(map[string]bool)
	for _, line := range lines {
		line = strings.TrimSpace(strings.TrimPrefix(line, "\ufeff"))
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "//") {
			continue
		}
		// proxifly data.txt uses "scheme://host:port"; TheSpeedX lists use "host:port".
		if !strings.Contains(line, "://") {
			if scheme == "socks4" {
				continue
			}
			line = scheme + "://" + line
		}
		parsed, err := url.Parse(line)
		if err != nil || parsed.Host == "" || parsed.Hostname() == "" || parsed.Port() == "" {
			continue
		}
		switch strings.ToLower(parsed.Scheme) {
		case "http", "https", "socks5", "socks5h":
		case "socks4", "socks4a":
			continue
		default:
			continue
		}
		if parsed.User != nil {
			// Credentialed public-list entries are rarely valid; keep them out.
			continue
		}
		host := parsed.Hostname()
		if ip := net.ParseIP(host); ip != nil {
			if ip.IsLoopback() || ip.IsPrivate() || ip.IsUnspecified() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsMulticast() {
				continue
			}
		} else if host == "localhost" {
			continue
		}
		key := parsed.Scheme + "://" + parsed.Host
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, key)
	}
	return out
}

func (p *Pool) validate(ctx context.Context, candidates []string) []*Entry {
	resultCh := make(chan *Entry, len(candidates))
	sem := make(chan struct{}, p.cfg.HealthConcurrency)
	var wg sync.WaitGroup
	for _, candidate := range candidates {
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(candidate string) {
			defer wg.Done()
			defer func() { <-sem }()
			if latency, ok := p.check(ctx, candidate); ok {
				resultCh <- &Entry{URL: candidate, Latency: latency}
			}
		}(candidate)
	}
	wg.Wait()
	close(resultCh)
	var healthy []*Entry
	for entry := range resultCh {
		healthy = append(healthy, entry)
	}
	return healthy
}

// check verifies that the proxy can open a tunnel to the health URL's host
// and can also reach at least one upstream API domain. HTTP proxies must
// answer CONNECT 200 and SOCKS5 proxies must complete the handshake and
// connect; this mirrors the real HTTPS tunneling use.
func (p *Pool) check(ctx context.Context, proxyURL string) (time.Duration, bool) {
	latency, ok := p.checkTarget(ctx, proxyURL, p.cfg.HealthURL, true)
	if !ok {
		return 0, false
	}
	if len(p.cfg.UpstreamHealthURLs) == 0 {
		return latency, true
	}
	for _, target := range p.cfg.UpstreamHealthURLs {
		if ctx.Err() != nil {
			return 0, false
		}
		if _, ok := p.checkTarget(ctx, proxyURL, target, false); ok {
			return latency, true
		}
	}
	return 0, false
}

// checkTarget opens a tunnel from proxyURL to targetURL and performs a real
// HTTPS request. With requireOK the response must be HTTP 200; otherwise any
// HTTP status line proves that the proxy reached the upstream domain.
func (p *Pool) checkTarget(ctx context.Context, proxyURL, rawTargetURL string, requireOK bool) (time.Duration, bool) {
	parsed, err := url.Parse(proxyURL)
	if err != nil || parsed.Host == "" {
		return 0, false
	}
	targetURL, err := url.Parse(rawTargetURL)
	if err != nil || targetURL.Hostname() == "" {
		return 0, false
	}
	target := targetURL.Host
	if targetURL.Port() == "" {
		port := "80"
		if strings.EqualFold(targetURL.Scheme, "https") {
			port = "443"
		}
		target = net.JoinHostPort(targetURL.Hostname(), port)
	}
	timeout := time.Duration(p.cfg.HealthTimeoutSeconds) * time.Second
	deadline := time.Now().Add(timeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	started := time.Now()
	var conn net.Conn
	switch strings.ToLower(parsed.Scheme) {
	case "socks5", "socks5h":
		dialer := &net.Dialer{Timeout: timeout, Deadline: deadline}
		socksDialer, err := proxy.SOCKS5("tcp", parsed.Host, nil, dialer)
		if err != nil {
			return 0, false
		}
		ctxTimeout, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		if contextDialer, ok := socksDialer.(proxy.ContextDialer); ok {
			conn, err = contextDialer.DialContext(ctxTimeout, "tcp", target)
		} else {
			conn, err = socksDialer.Dial("tcp", target)
		}
		if err != nil {
			return 0, false
		}
	case "http", "https":
		raw, err := net.DialTimeout("tcp", parsed.Host, timeout)
		if err != nil {
			return 0, false
		}
		_ = raw.SetDeadline(deadline)
		req := fmt.Sprintf("CONNECT %s HTTP/1.1\r\nHost: %s\r\nUser-Agent: proxy-llm\r\n\r\n", target, target)
		if _, err := raw.Write([]byte(req)); err != nil {
			raw.Close()
			return 0, false
		}
		line, err := bufio.NewReader(raw).ReadString('\n')
		if err != nil || !strings.Contains(line, " 200") {
			raw.Close()
			return 0, false
		}
		conn = raw
	default:
		return 0, false
	}
	defer conn.Close()
	_ = conn.SetDeadline(deadline)
	// Finish a real HTTPS request through the tunnel: many public proxies
	// accept CONNECT but cannot pass TLS, and such a proxy is useless here.
	if strings.EqualFold(targetURL.Scheme, "https") {
		tlsConn := tls.Client(conn, &tls.Config{ServerName: targetURL.Hostname(), NextProtos: []string{"http/1.1"}})
		if err := tlsConn.Handshake(); err != nil {
			return 0, false
		}
		conn = tlsConn
	}
	path := targetURL.RequestURI()
	if path == "" {
		path = "/"
	}
	request := fmt.Sprintf("GET %s HTTP/1.1\r\nHost: %s\r\nUser-Agent: proxy-llm\r\nConnection: close\r\n\r\n", path, targetURL.Host)
	if _, err := conn.Write([]byte(request)); err != nil {
		return 0, false
	}
	line, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil || !statusOK(line, requireOK) {
		return 0, false
	}
	latency := time.Since(started)
	if latency > 15*time.Second {
		return 0, false
	}
	return latency, true
}

// statusOK reports whether an HTTP status line is acceptable. With requireOK
// only 200 passes; otherwise any HTTP response passes.
func statusOK(line string, requireOK bool) bool {
	if requireOK {
		return strings.Contains(line, " 200")
	}
	line = strings.TrimSpace(line)
	if !strings.HasPrefix(line, "HTTP/") {
		return false
	}
	fields := strings.Fields(line)
	return len(fields) >= 2 && len(fields[1]) == 3
}

// Next returns the next healthy proxy that is not cooling down, or false when
// the pool has nothing usable.
func (p *Pool) Next() (string, bool) {
	return p.NextExcluding(nil)
}

// NextExcluding returns the next healthy proxy that is not cooling, blocked by
// the upstream free tier, or already tried during this request.
func (p *Pool) NextExcluding(excluded map[string]bool) (string, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if len(p.entries) == 0 {
		return "", false
	}
	now := time.Now()
	for offset := 0; offset < len(p.entries); offset++ {
		index := (p.cursor + offset) % len(p.entries)
		entry := p.entries[index]
		if excluded[entry.URL] || entry.CoolingUntil.After(now) || entry.BlockedUntil.After(now) {
			continue
		}
		return entry.URL, true
	}
	return "", false
}

// Advance moves the round-robin cursor past the proxy just handed out.
func (p *Pool) Advance(proxyURL string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for index, entry := range p.entries {
		if entry.URL == proxyURL {
			p.cursor = (index + 1) % len(p.entries)
			return
		}
	}
}

// maxAnonymousRetryAfterMultiplier bounds an upstream Retry-After on an
// anonymous egress to the same 8x ceiling as its exponential cooldown.
const maxAnonymousRetryAfterMultiplier = 8

// MarkBad cools a proxy down after a failed attempt. The cooldown doubles with
// each consecutive failure, from base up to 8x.
func (p *Pool) MarkBad(proxyURL string, cooldown time.Duration) {
	p.MarkFailure(proxyURL, cooldown, 0)
}

// MarkFailure cools a proxy down after a failed attempt. The cooldown doubles
// with each consecutive failure, from base up to 8x, and a longer Retry-After
// extends it up to that same 8x ceiling. A zero base uses a 15 second default.
func (p *Pool) MarkFailure(proxyURL string, base, retryAfter time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if base <= 0 {
		base = 15 * time.Second
	}
	now := time.Now()
	for _, entry := range p.entries {
		if entry.URL != proxyURL {
			continue
		}
		entry.Failures++
		delay := base * time.Duration(1<<min(entry.Failures-1, 3))
		if retryAfter > delay {
			delay = min(retryAfter, base*maxAnonymousRetryAfterMultiplier)
		}
		if until := now.Add(delay); until.After(entry.CoolingUntil) {
			entry.CoolingUntil = until
		}
		return
	}
}

// MarkBlocked keeps a proxy out of rotation after the free tier flagged its IP
// as abusive. The block is never cleared by MarkGood.
func (p *Pool) MarkBlocked(proxyURL string, duration time.Duration) {
	if duration <= 0 {
		duration = 15 * time.Minute
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	until := time.Now().Add(duration)
	for _, entry := range p.entries {
		if entry.URL == proxyURL {
			if until.After(entry.BlockedUntil) {
				entry.BlockedUntil = until
			}
			return
		}
	}
}

// MarkGood clears a proxy's failure counter and cooling down, but keeps an
// active free-tier IP abuse block intact.
func (p *Pool) MarkGood(proxyURL string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, entry := range p.entries {
		if entry.URL == proxyURL {
			entry.Failures = 0
			entry.CoolingUntil = time.Time{}
			return
		}
	}
}

// Stats reports the pool size, healthy count and last refresh error.
func (p *Pool) Stats() (total, healthy int, lastRefresh time.Time, lastError string) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	now := time.Now()
	for _, entry := range p.entries {
		if !entry.CoolingUntil.After(now) && !entry.BlockedUntil.After(now) {
			healthy++
		}
	}
	return len(p.entries), healthy, p.lastRefresh, p.lastError
}

// RandomHealthy returns a random healthy proxy URL; used by diagnostics.
func (p *Pool) RandomHealthy() (string, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	now := time.Now()
	var candidates []string
	for _, entry := range p.entries {
		if !entry.CoolingUntil.After(now) && !entry.BlockedUntil.After(now) {
			candidates = append(candidates, entry.URL)
		}
	}
	if len(candidates) == 0 {
		return "", errors.New("no healthy free proxy")
	}
	return candidates[rand.Intn(len(candidates))], nil
}
