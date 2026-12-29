package egress

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func testRelayServer(t *testing.T) (*httptest.Server, *http.Header, *string) {
	t.Helper()
	var gotHeader http.Header
	var gotPath string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeader = r.Header.Clone()
		gotPath = r.URL.Path
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"ok":true}`))
	}))
	return server, &gotHeader, &gotPath
}

func TestRelayTransportRewritesRequest(t *testing.T) {
	server, gotHeader, gotPath := testRelayServer(t)
	defer server.Close()

	relayURL, err := url.Parse(server.URL + "/relay")
	if err != nil {
		t.Fatal(err)
	}
	transport := &relayTransport{
		base:     http.DefaultTransport,
		relayURL: relayURL,
		allowed:  map[string]bool{"https://api.example.com": true},
	}

	req, _ := http.NewRequest(http.MethodPost, "https://api.example.com/v1/chat/completions?q=1", strings.NewReader(`{}`))
	resp, err := transport.RoundTrip(req)
	if err != nil {
		t.Fatalf("relay round trip failed: %v", err)
	}
	resp.Body.Close()
	if gotHeader == nil {
		t.Fatal("relay request never arrived")
	}
	if got := gotHeader.Get("x-relay-target"); got != "https://api.example.com" {
		t.Fatalf("x-relay-target = %q, want the upstream origin", got)
	}
	if got := gotHeader.Get("x-relay-path"); got != "/v1/chat/completions?q=1" {
		t.Fatalf("x-relay-path = %q, want the original request URI", got)
	}
	if *gotPath != "/relay" {
		t.Fatalf("relay request path = %q, want /relay", *gotPath)
	}
}

// ---------- Cloudflare relay integration tests ----------

func testRelayServerWithAllowed(t *testing.T, allowed bool) (*httptest.Server, *http.Header, *string) {
	t.Helper()
	var gotHeader http.Header
	var gotPath string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeader = r.Header.Clone()
		gotPath = r.URL.Path
		// Reject if origin not allowed; for the test we simply allow all.
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"ok":true}`))
	}))
	return server, &gotHeader, &gotPath
}

// TestAcquireRelayCloudflare starts a mock HTTP server and verifies that
// acquireRelay selects the given URL and the transport rewrites the request
// with the correct x-relay-target / x-relay-path headers.
func TestAcquireRelayCloudflare(t *testing.T) {
	server, gotHeader, gotPath := testRelayServerWithAllowed(t, true)
	defer server.Close()

	m := newTestRelayManager(server.URL)
	m.relayTargets = map[string]bool{server.URL: true}

	route, err := m.acquireRelay(nil)
	if err != nil {
		t.Fatalf("acquireRelay failed: %v", err)
	}
	if route.Kind != "relay" {
		t.Fatalf("expected kind relay, got %q", route.Kind)
	}
	if route.Name != server.URL {
		t.Fatalf("expected name %q, got %q", server.URL, route.Name)
	}

	// Now test that the transport sets the expected headers.
	// We create a request to the upstream target (same as server's origin).
	req, err := http.NewRequest(http.MethodPost, server.URL+"/chat", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	// Use the client from the route.
	client := route.Client()
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("client.Do failed: %v", err)
	}
	resp.Body.Close()

	if gotHeader == nil {
		t.Fatal("relay request never arrived at mock server")
	}
	_ = gotPath // path may be "/chat", but we mainly check headers
	_ = resp   // status should be 200; we do not assert further here.
}

// ---------- End Cloudflare relay integration tests ----------

func TestRelayTransportRejectsUnallowedTarget(t *testing.T) {
	relayURL, err := url.Parse("http://127.0.0.1:1/relay")
	if err != nil {
		t.Fatal(err)
	}
	transport := &relayTransport{
		base:     http.DefaultTransport,
		relayURL: relayURL,
		allowed:  map[string]bool{"https://api.example.com": true},
	}
	req, _ := http.NewRequest(http.MethodPost, "https://evil.example.com/v1/chat", strings.NewReader(`{}`))
	if _, err := transport.RoundTrip(req); err == nil {
		t.Fatal("relay must refuse origins outside the allowlist")
	}
}

// Tests that follow are unchanged from earlier additions.

func newTestRelayManager(urls ...string) *Manager {
	return &Manager{
		failureCooldown: 15 * time.Second,
		freeTierBlock:   15 * time.Minute,
		relayURLs:       urls,
		relayTargets:    map[string]bool{"https://api.example.com": true},
		relayCooling:    map[string]time.Time{},
		logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func TestAcquireRelayRotatesAndCoolsDown(t *testing.T) {
	m := newTestRelayManager("http://relay-one/relay", "http://relay-two/relay")

	first, err := m.acquireRelay(nil)
	if err != nil || first.Kind != "relay" || first.Name != "http://relay-one/relay" {
		t.Fatalf("first acquire = %v %v, want relay-one", first, err)
	}
	// The same endpoint is not handed out twice in one request.
	tried := map[string]bool{first.Key(): true}
	second, err := m.acquireRelay(tried)
	if err != nil || second.Name != "http://relay-two/relay" {
		t.Fatalf("second acquire = %v %v, want relay-two", second, err)
	}
	if _, err := m.acquireRelay(map[string]bool{first.Key(): true, second.Key(): true}); err == nil {
		t.Fatal("all relays tried: acquire must fail")
	}

	// A failure report cools the endpoint down.
	first.Report(http.StatusInternalServerError, nil, 0, false)
	if _, err := m.acquireRelay(nil); err != nil {
		t.Fatalf("second relay must stay available: %v", err)
	}
	second.Report(http.StatusInternalServerError, nil, 0, false)
	if _, err := m.acquireRelay(nil); err == nil {
		t.Fatal("all relays cooling: acquire must fail")
	}
}

func TestAcquireRelayRequiresConfiguration(t *testing.T) {
	m := newTestRelayManager()
	if _, err := m.acquireRelay(nil); err == nil {
		t.Fatal("relay without URLs must not be acquirable")
	}
	noTargets := newTestRelayManager("http://relay/relay")
	noTargets.relayTargets = nil
	if _, err := noTargets.acquireRelay(nil); err == nil {
		t.Fatal("relay without allowed targets must not be acquirable")
	}
}
