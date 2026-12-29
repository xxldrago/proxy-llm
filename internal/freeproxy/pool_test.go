package freeproxy

import (
	"testing"
	"time"
)

func newTestPool(urls ...string) *Pool {
	p := &Pool{}
	for _, raw := range urls {
		p.entries = append(p.entries, &Entry{URL: raw})
	}
	return p
}

func TestNextExcludingSkipsCoolingBlockedAndTried(t *testing.T) {
	p := newTestPool("a", "b", "c")
	if got, ok := p.NextExcluding(map[string]bool{"a": true}); !ok || got == "a" {
		t.Fatalf("excluded proxy was selected: %q %v", got, ok)
	}
	p.MarkBlocked("a", time.Hour)
	p.MarkFailure("b", 15*time.Second, 0)
	if got, ok := p.NextExcluding(nil); !ok || got != "c" {
		t.Fatalf("blocked/cooling proxies were selected: %q %v", got, ok)
	}
	// MarkGood clears a transient failure but never an IP abuse block.
	p.MarkGood("a")
	if got, ok := p.NextExcluding(map[string]bool{"c": true}); ok || got != "" {
		t.Fatalf("blocked proxy became usable after MarkGood: %q %v", got, ok)
	}
}

func TestMarkFailureBacksOffUpToEightTimes(t *testing.T) {
	p := newTestPool("a")
	base := 15 * time.Second
	wants := []time.Duration{15 * time.Second, 30 * time.Second, 60 * time.Second, 120 * time.Second, 120 * time.Second}
	for i, want := range wants {
		p.MarkFailure("a", base, 0)
		delay := time.Until(p.entries[0].CoolingUntil)
		if delay < want-2*time.Second || delay > want+2*time.Second {
			t.Fatalf("failure %d: cooldown %s, want about %s", i+1, delay, want)
		}
	}
	p.MarkGood("a")
	if p.entries[0].Failures != 0 {
		t.Fatalf("MarkGood did not reset failures: %d", p.entries[0].Failures)
	}
}

func TestMarkFailureHonorsRetryAfterWithinCeiling(t *testing.T) {
	p := newTestPool("a", "b")
	p.MarkFailure("a", 15*time.Second, time.Hour)
	if delay := time.Until(p.entries[0].CoolingUntil); delay > 125*time.Second {
		t.Fatalf("Retry-After exceeded 8x ceiling: %s", delay)
	}
	p.MarkFailure("b", 15*time.Second, 45*time.Second)
	if delay := time.Until(p.entries[1].CoolingUntil); delay < 43*time.Second || delay > 47*time.Second {
		t.Fatalf("Retry-After was not applied: %s", delay)
	}
}
