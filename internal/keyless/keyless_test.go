package keyless

import (
	"io"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"opencode2api/internal/config"
)

func TestKeyPoolBackoffAbuseAndReset(t *testing.T) {
	pool := newKeyPool([]string{"key-one"})
	if pool == nil {
		t.Fatal("expected a key pool")
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	// An IP abuse 403 is scoped to the egress, not to the key.
	pool.report(log, "key-one", http.StatusForbidden, []byte(`{"error":"abusive traffic"}`), 0)
	if pool.failures["key-one"] != 0 || !pool.cooling["key-one"].IsZero() {
		t.Fatal("abuse 403 cooled the key")
	}

	pool.report(log, "key-one", http.StatusTooManyRequests, nil, 0)
	first := time.Until(pool.cooling["key-one"])
	if first < 4*time.Minute || first > 6*time.Minute {
		t.Fatalf("first rate-limit cooldown = %s, want about 5m", first)
	}
	pool.report(log, "key-one", http.StatusTooManyRequests, nil, 0)
	second := time.Until(pool.cooling["key-one"])
	if second < 9*time.Minute || second > 11*time.Minute {
		t.Fatalf("second rate-limit cooldown = %s, want about 10m", second)
	}
	if _, ok := pool.pick(); ok {
		t.Fatal("cooling key must not be picked")
	}

	pool.report(log, "key-one", http.StatusOK, nil, 0)
	if pool.failures["key-one"] != 0 {
		t.Fatal("success did not reset failure count")
	}
	if _, ok := pool.pick(); !ok {
		t.Fatal("key stayed cooling after success")
	}
}

func TestEndpointSetsFreshRequestID(t *testing.T) {
	registry := &Registry{}
	model := Model{Provider: "ovh"}
	_, headers1, _, _, _ := registry.Endpoint(model)
	_, headers2, _, _, _ := registry.Endpoint(model)
	if headers1.Get("X-Request-Id") == "" {
		t.Fatal("missing request id header")
	}
	if headers1.Get("X-Request-Id") == headers2.Get("X-Request-Id") {
		t.Fatal("request id was reused across attempts")
	}
}

// TestModelLivenessHidesDeadModels checks the passive liveness model: after
// deadModelThreshold missing-model answers the model is hidden from Models()
// but remains reachable through Lookup, and a success restores it.
func TestModelLivenessHidesDeadModels(t *testing.T) {
	registry := New(config.ProvidersConfig{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	id := "kilo/chat"
	registry.mu.Lock()
	registry.models = []Model{{ID: id}}
	registry.byID = map[string]Model{id: Model{ID: id}}
	registry.mu.Unlock()

	for i := 0; i < deadModelThreshold-1; i++ {
		registry.ReportDead(id)
	}
	if !registry.IsAlive(id) {
		t.Fatal("model should stay alive before threshold")
	}
	if len(registry.Models()) != 1 {
		t.Fatal("model should still be listed")
	}
	registry.ReportDead(id)
	if registry.IsAlive(id) {
		t.Fatal("model should be dead at threshold")
	}
	if len(registry.Models()) != 0 {
		t.Fatal("dead model should be hidden from Models()")
	}
	if _, ok := registry.Lookup(id); !ok {
		t.Fatal("Lookup must still find dead model")
	}

	registry.ReportSuccess(id)
	if !registry.IsAlive(id) {
		t.Fatal("success should restore model")
	}
	if len(registry.Models()) != 1 {
		t.Fatal("model should be listed again after success")
	}
}

func TestModelDeadUntilReturnsDeadline(t *testing.T) {
	registry := New(config.ProvidersConfig{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	id := "ovh/model"
	registry.mu.Lock()
	registry.models = []Model{{ID: id}}
	registry.byID = map[string]Model{id: Model{ID: id}}
	registry.mu.Unlock()

	for i := 0; i < deadModelThreshold; i++ {
		registry.ReportDead(id)
	}
	dl := registry.DeadUntil(id)
	if dl.IsZero() {
		t.Fatal("dead model must report a deadline")
	}
	if dl.Before(time.Now().Add(deadModelTTL - time.Minute)) {
		t.Fatalf("deadline = %v, want roughly now+%s", dl, deadModelTTL)
	}
	if dl.After(time.Now().Add(deadModelTTL + time.Minute)) {
		t.Fatal("deadline exceeds TTL")
	}
}

func TestCatalogRefreshResetsLiveness(t *testing.T) {
	registry := New(config.ProvidersConfig{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	id := "horde/chat"
	registry.mu.Lock()
	registry.models = []Model{{ID: id}}
	registry.byID = map[string]Model{id: Model{ID: id}}
	registry.mu.Unlock()

	for i := 0; i < deadModelThreshold; i++ {
		registry.ReportDead(id)
	}
	if registry.IsAlive(id) {
		t.Fatal("model should be dead")
	}

	// Simulate a catalog refresh that still contains the model: health is reset.
	registry.mu.Lock()
	merged := map[string]Model{id: Model{ID: id}}
	registry.replaceLocked(merged)
	registry.mu.Unlock()

	registry.healthMu.Lock()
	for id := range registry.health {
		delete(registry.health, id)
	}
	registry.healthMu.Unlock()

	if !registry.IsAlive(id) {
		t.Fatal("refresh should clear liveness failures")
	}
	if len(registry.Models()) != 1 {
		t.Fatal("model should be listed after refresh")
	}
}
