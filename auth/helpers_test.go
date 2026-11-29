package auth

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// recorder is a slog handler that keeps every record it is given.
type recorder struct {
	mu      sync.Mutex
	records []slog.Record
}

func (r *recorder) Enabled(context.Context, slog.Level) bool { return true }

func (r *recorder) Handle(_ context.Context, rec slog.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records = append(r.records, rec.Clone())
	return nil
}

func (r *recorder) WithAttrs([]slog.Attr) slog.Handler { return r }
func (r *recorder) WithGroup(string) slog.Handler      { return r }

// warnings returns every Warn record whose message contains substr.
func (r *recorder) warnings(substr string) []slog.Record {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []slog.Record
	for _, rec := range r.records {
		if rec.Level == slog.LevelWarn && strings.Contains(rec.Message, substr) {
			out = append(out, rec)
		}
	}
	return out
}

// rendered returns every record as text, attributes included.
func (r *recorder) rendered() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, rec := range r.records {
		var b strings.Builder
		b.WriteString(rec.Level.String() + " " + rec.Message)
		rec.Attrs(func(a slog.Attr) bool {
			b.WriteString(" " + a.String())
			return true
		})
		out = append(out, b.String())
	}
	return out
}

// levels returns the level of every record.
func (r *recorder) levels() []slog.Level {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []slog.Level
	for _, rec := range r.records {
		out = append(out, rec.Level)
	}
	return out
}

func attrValue(rec slog.Record, key string) (slog.Value, bool) {
	var v slog.Value
	found := false
	rec.Attrs(func(a slog.Attr) bool {
		if a.Key == key {
			v, found = a.Value, true
			return false
		}
		return true
	})
	return v, found
}

func newRecorder() (*recorder, *slog.Logger) {
	r := &recorder{}
	return r, slog.New(r)
}

// fakeClock is a manually advanced clock. Every timer it creates is also
// sent on created, so a test can wait for the code under test to arm one.
type fakeClock struct {
	mu      sync.Mutex
	now     time.Time
	timers  []*fakeTimer
	created chan *fakeTimer
}

type fakeTimer struct {
	clk     *fakeClock
	c       chan time.Time
	at      time.Time
	d       time.Duration
	stopped atomic.Bool
	fired   bool
}

func newFakeClock() *fakeClock {
	return &fakeClock{
		now:     time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		created: make(chan *fakeTimer, 1024),
	}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) NewTimer(d time.Duration) timer {
	c.mu.Lock()
	t := &fakeTimer{clk: c, c: make(chan time.Time, 1), at: c.now.Add(d), d: d}
	c.timers = append(c.timers, t)
	c.mu.Unlock()
	c.created <- t
	return t
}

// Advance moves the clock forward and fires every timer now due.
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	for _, t := range c.timers {
		if !t.fired && !t.stopped.Load() && !t.at.After(c.now) {
			t.fired = true
			t.c <- c.now
		}
	}
}

// nextTimer waits for the code under test to arm its next timer.
func (c *fakeClock) nextTimer(t *testing.T) *fakeTimer {
	t.Helper()
	select {
	case tm := <-c.created:
		return tm
	case <-time.After(5 * time.Second):
		t.Fatal("no timer was armed within 5s")
		return nil
	}
}

// noTimer asserts that no timer is armed within a short wait.
func (c *fakeClock) noTimer(t *testing.T) {
	t.Helper()
	select {
	case tm := <-c.created:
		t.Fatalf("unexpected timer armed for %v", tm.d)
	case <-time.After(50 * time.Millisecond):
	}
}

func (t *fakeTimer) C() <-chan time.Time { return t.c }
func (t *fakeTimer) Stop() bool          { return !t.stopped.Swap(true) }

// waitFor polls cond until it holds or 5 s pass.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// offlineTokenURL fails to parse, so a fetch against it fails at once
// without opening a socket.
const offlineTokenURL = "://offline"

// offlineManager builds a manager around a token it never fetched, issued
// issuedAgo before the fake clock's current time.
func offlineManager(t *testing.T, accessToken string, expiresIn, issuedAgo time.Duration) (*TokenManager, *fakeClock) {
	t.Helper()
	clk := newFakeClock()
	m := newManager(nil, NewCredentials(offlineTokenURL, "unused-client-id", "unused-client-secret"), nil, clk)
	if err := m.install(&TokenResponse{AccessToken: accessToken, TokenType: "Bearer", ExpiresIn: expiresIn, HasExpiresIn: true}); err != nil {
		t.Fatalf("install: %v", err)
	}
	clk.Advance(issuedAgo)
	return m, clk
}
