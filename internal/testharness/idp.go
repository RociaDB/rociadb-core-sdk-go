// Package testharness holds the in-process fakes the SDK's tests run
// against. It proves things about the client, never about the real server or
// a real identity provider.
package testharness

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"
)

// defaultExpiresIn is the token lifetime the mock identity provider
// advertises unless a test asks for another one. Long enough that a
// background refresh never fires during a test that did not ask for one: the
// SDK refreshes after two thirds of the lifetime.
const defaultExpiresIn = 600

// IdP is a mock OAuth2 identity provider serving the client-credentials grant
// on POST /token over loopback.
//
// Each successful request issues a new token, token-1, token-2, …, so a test
// can tell which token a call carried and therefore whether a refresh
// happened. Every request is counted, failures included, and its form body
// recorded. The provider is stopped by the test's cleanup.
type IdP struct {
	server *httptest.Server
	done   chan struct{}

	mu        sync.Mutex
	requests  int
	issued    int
	failures  []int
	expiresIn any
	omitType  bool
	delay     time.Duration
	gate      chan struct{}
	forms     []url.Values
}

// IdPOption configures a provider started by [NewIdP].
type IdPOption func(*IdP)

// WithExpiresIn sets the expires_in value the provider advertises, encoded
// as JSON exactly as given (for example 3600, 3600.5 or "3600"). nil omits
// the field.
func WithExpiresIn(v any) IdPOption {
	return func(p *IdP) { p.expiresIn = v }
}

// WithoutTokenType omits token_type from every token response.
func WithoutTokenType() IdPOption {
	return func(p *IdP) { p.omitType = true }
}

// NewIdP starts a mock identity provider on 127.0.0.1 and registers its
// shutdown with t.Cleanup.
func NewIdP(t testing.TB, opts ...IdPOption) *IdP {
	t.Helper()
	p := &IdP{done: make(chan struct{}), expiresIn: defaultExpiresIn}
	for _, opt := range opts {
		opt(p)
	}
	p.server = httptest.NewServer(http.HandlerFunc(p.handle))
	t.Cleanup(func() {
		close(p.done)
		p.server.Close()
	})
	return p
}

// URL returns the token endpoint's URL.
func (p *IdP) URL() string { return p.server.URL + "/token" }

// Requests returns how many requests the provider has received on any path,
// failures included.
func (p *IdP) Requests() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.requests
}

// Forms returns every form body received, oldest first.
func (p *IdP) Forms() []url.Values {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]url.Values(nil), p.forms...)
}

// SetExpiresIn changes the expires_in value advertised from the next
// response on; see [WithExpiresIn].
func (p *IdP) SetExpiresIn(v any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.expiresIn = v
}

// FailNext answers the next n requests with HTTP status instead of a token.
// Requests beyond those are served normally.
func (p *IdP) FailNext(n int, status int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for range n {
		p.failures = append(p.failures, status)
	}
}

// SetDelay makes every later request wait d before it is answered. The wait
// ends early if the client gives up or the provider is stopped.
func (p *IdP) SetDelay(d time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.delay = d
}

// Hold makes every later request wait, after it has been counted by
// [IdP.Requests], until release is called; a held request also ends if the
// client gives up or the provider is stopped. release is safe to call more
// than once. This lets a test keep a token fetch in flight for exactly as
// long as it needs, with no timing assumptions.
func (p *IdP) Hold() (release func()) {
	gate := make(chan struct{})
	p.mu.Lock()
	p.gate = gate
	p.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			p.mu.Lock()
			if p.gate == gate {
				p.gate = nil
			}
			p.mu.Unlock()
			close(gate)
		})
	}
}

func (p *IdP) handle(w http.ResponseWriter, r *http.Request) {
	parseErr := r.ParseForm()

	p.mu.Lock()
	p.requests++
	p.forms = append(p.forms, r.PostForm)
	delay, gate := p.delay, p.gate
	p.mu.Unlock()

	if gate != nil {
		select {
		case <-gate:
		case <-r.Context().Done():
			return
		case <-p.done:
			return
		}
	}

	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		case <-p.done:
			return
		}
	}

	if r.URL.Path != "/token" {
		http.Error(w, "no such endpoint: "+r.URL.Path, http.StatusNotFound)
		return
	}
	if parseErr != nil {
		http.Error(w, "malformed form body", http.StatusBadRequest)
		return
	}

	p.mu.Lock()
	if len(p.failures) > 0 {
		status := p.failures[0]
		p.failures = p.failures[1:]
		p.mu.Unlock()
		http.Error(w, "scripted identity provider failure", status)
		return
	}
	p.issued++
	body := map[string]any{"access_token": fmt.Sprintf("token-%d", p.issued)}
	if p.expiresIn != nil {
		body["expires_in"] = p.expiresIn
	}
	if !p.omitType {
		body["token_type"] = "Bearer"
	}
	p.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(body)
}
