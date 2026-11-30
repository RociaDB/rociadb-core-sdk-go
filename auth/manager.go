package auth

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/credentials"
)

const (
	// minRefreshInterval floors the derived refresh interval, in case the
	// identity provider advertises a very short (or zero) lifetime.
	minRefreshInterval = 5 * time.Second
	// refreshRetryBaseDelay is the ceiling of the delay before the first
	// retry of a failed background refresh, doubled before each later one.
	refreshRetryBaseDelay = time.Second
	// refreshRetryMaxDelay is the ceiling the doubling never exceeds.
	refreshRetryMaxDelay = 30 * time.Second
	// assumedExpiresIn is the lifetime assumed when a token response omits
	// expires_in, which RFC 6749 only recommends. Deliberately short:
	// assuming too little costs a few extra refreshes, assuming too much
	// means every RPC fails with UNAUTHENTICATED until the next refresh.
	assumedExpiresIn = 300 * time.Second
)

// TokenManager owns one OAuth2 client-credentials access token: it caches it,
// refreshes it on demand or in the background, and attaches it to outgoing
// RPCs through [TokenManager.PerRPCCredentials].
//
// A TokenManager is safe for concurrent use. Its String and GoString never
// print the token or the credentials.
type TokenManager struct {
	http   *http.Client
	creds  Credentials
	logger *slog.Logger
	clock  clock

	// mu guards the cached token and what is known about its lifetime.
	mu          sync.RWMutex
	tokenType   string
	accessToken string
	header      string
	fetchedAt   time.Time
	lifetime    time.Duration
	stale       bool

	// sem is the single-flight slot: whoever holds it is the one caller
	// talking to the identity provider. A channel rather than a mutex so a
	// caller waiting for it can give up when its context ends.
	sem chan struct{}
	// generation counts completed refresh attempts, successful or not. A
	// caller that sees it move while waiting for sem takes that attempt's
	// outcome as its own instead of repeating the request. Counting
	// failures too is what stops a fleet of callers from queueing one full
	// round trip each behind a failing identity provider.
	generation atomic.Uint64
	// lastFailure is the outcome of the attempt generation last counted:
	// empty on success, the error text on failure. Read and written only
	// while holding sem, which publishes it to the next holder.
	lastFailure string
	// waiting counts callers queued for sem.
	waiting atomic.Int32
	// fetchAttempts counts requests actually made to the identity provider
	// by RefreshNow.
	fetchAttempts atomic.Uint64

	// wake carries RequestRefresh's wake-up to the background loop. Its
	// buffer of one keeps a request made between two loop iterations.
	wake chan struct{}
}

// NewTokenManager returns a manager for creds and fetches its first token,
// failing with a [*TokenError] if that fetch fails.
//
// httpClient is used for this fetch and every later refresh; nil means a
// client with a 30-second timeout. A caller-supplied client should carry its
// own timeout: a refresh holds the single-flight slot for its whole round
// trip, so a hung identity provider would stall every caller of
// [TokenManager.RefreshNow].
//
// logger receives the package's warnings (a non-https token URL, a token
// response with no expires_in, a failed background refresh); nil discards
// them. Nothing logged ever names the token URL, the client id, the secret or
// a token.
func NewTokenManager(ctx context.Context, httpClient *http.Client, creds Credentials, logger *slog.Logger) (*TokenManager, error) {
	return newTokenManagerWithClock(ctx, httpClient, creds, logger, realClock{})
}

func newTokenManagerWithClock(ctx context.Context, httpClient *http.Client, creds Credentials, logger *slog.Logger, clk clock) (*TokenManager, error) {
	m := newManager(httpClient, creds, logger, clk)
	if err := m.fetchAndInstall(ctx); err != nil {
		return nil, err
	}
	return m, nil
}

// newManager returns a manager with no token yet.
func newManager(httpClient *http.Client, creds Credentials, logger *slog.Logger, clk clock) *TokenManager {
	if httpClient == nil {
		httpClient = defaultHTTPClient
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &TokenManager{
		http:   httpClient,
		creds:  creds,
		logger: logger,
		clock:  clk,
		sem:    make(chan struct{}, 1),
		wake:   make(chan struct{}, 1),
	}
}

// String reports only that this is a token manager.
func (m *TokenManager) String() string { return "auth.TokenManager{[REDACTED]}" }

// GoString reports only that this is a token manager.
func (m *TokenManager) GoString() string { return m.String() }

// fetchAndInstall fetches a token and caches it.
func (m *TokenManager) fetchAndInstall(ctx context.Context) error {
	if insecureTokenURL(m.creds.tokenURL) {
		m.logger.Warn("fetching an OAuth2 token over a non-https token_url; client credentials and the access token will be sent in cleartext")
	}
	tr, err := FetchToken(ctx, m.http, m.creds.tokenURL, m.creds.clientID, m.creds.clientSecret)
	if err != nil {
		return err
	}
	return m.install(tr)
}

// install caches tr as the current token, issued now.
func (m *TokenManager) install(tr *TokenResponse) error {
	header, err := authorizationValue(tr)
	if err != nil {
		return err
	}
	lifetime := tr.ExpiresIn
	if tr.expiresInOmitted {
		m.logger.Warn("the token response omitted expires_in; assuming a short lifetime and refreshing on that cadence",
			"assumed_expires_in_secs", int64(assumedExpiresIn/time.Second))
		lifetime = assumedExpiresIn
	}
	now := m.clock.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tokenType, m.accessToken, m.header = tr.TokenType, tr.AccessToken, header
	m.fetchedAt, m.lifetime, m.stale = now, lifetime, false
	return nil
}

// token returns the cached token's type and value. The value is a live
// credential: never log it.
func (m *TokenManager) token() (tokenType, accessToken string) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.tokenType, m.accessToken
}

// RefreshInterval is the healthy background-refresh cadence derived from the
// cached token's lifetime: two thirds of it, at least 5 seconds, but never
// past the token's own expiry (at most the lifetime less one second, and
// never under one second). A 600-second token is refreshed every 400
// seconds. When the identity provider omitted expires_in, a 300-second
// lifetime is assumed.
func (m *TokenManager) RefreshInterval() time.Duration {
	m.mu.RLock()
	secs := int64(m.lifetime / time.Second)
	m.mu.RUnlock()
	withMargin := time.Duration(secs/3*2+secs%3*2/3) * time.Second
	floored := max(withMargin, minRefreshInterval)
	ceiling := time.Duration(max(secs-1, 1)) * time.Second
	return min(floored, ceiling)
}

// remaining is how much of the cached token's lifetime is left, never
// negative.
func (m *TokenManager) remaining() time.Duration {
	m.mu.RLock()
	fetchedAt, lifetime := m.fetchedAt, m.lifetime
	m.mu.RUnlock()
	return max(lifetime-m.clock.Now().Sub(fetchedAt), 0)
}

// EnsureFresh refreshes the token only if less than margin of its lifetime
// is left, or [TokenManager.RequestRefresh] marked it stale, and does nothing
// otherwise.
//
// A refresh goes through [TokenManager.RefreshNow], so concurrent callers
// share one fetch and may share its failure. On failure the cached token is
// left in place, so a caller that can still try with it may ignore the error.
// margin only has to cover the moment a call starts: the server validates the
// token when it accepts the call, so a few seconds is enough.
func (m *TokenManager) EnsureFresh(ctx context.Context, margin time.Duration) error {
	m.mu.RLock()
	stale := m.stale
	m.mu.RUnlock()
	if !stale && m.remaining() >= margin {
		return nil
	}
	return m.RefreshNow(ctx)
}

// RefreshNow fetches a new token immediately and caches it.
//
// Concurrent callers are coalesced: one of them talks to the identity
// provider, and every caller that was already waiting when that attempt
// completed takes its outcome as their own, failure included, without
// repeating the request. A caller arriving after an attempt completed makes
// its own. A failed refresh leaves the cached token in place.
//
// Failures are [*TokenError]. A caller whose ctx ends while it waits gets
// one wrapping ctx.Err(); an attempt abandoned that way mid-request is not
// shared with the callers queued behind it, who then try for themselves.
func (m *TokenManager) RefreshNow(ctx context.Context) error {
	observed := m.generation.Load()
	m.waiting.Add(1)
	select {
	case m.sem <- struct{}{}:
		m.waiting.Add(-1)
	case <-ctx.Done():
		m.waiting.Add(-1)
		return &TokenError{Message: "token refresh abandoned while waiting for a concurrent one", Err: ctx.Err()}
	}
	defer func() { <-m.sem }()

	if m.generation.Load() != observed {
		if m.lastFailure == "" {
			return nil
		}
		return &TokenError{Message: "a concurrent token refresh failed, so this one did not repeat it: " + m.lastFailure}
	}

	m.fetchAttempts.Add(1)
	err := m.fetchAndInstall(ctx)
	if err != nil && ctx.Err() != nil {
		return err
	}
	m.lastFailure = ""
	if err != nil {
		m.lastFailure = err.Error()
	}
	m.generation.Add(1)
	return err
}

// RequestRefresh marks the cached token stale without waiting for a new one:
// the next [TokenManager.EnsureFresh] fetches whatever its margin, and the
// loop started by [TokenManager.StartRefresh], if running, refreshes at once,
// even while it is backing off after a failure. It never blocks.
func (m *TokenManager) RequestRefresh() {
	m.mu.Lock()
	m.stale = true
	m.mu.Unlock()
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

// refreshTickPeriod floors a timer period at one second, so the loop can
// never spin. One second rather than five because RefreshInterval
// legitimately returns one second for a two-second token.
func refreshTickPeriod(d time.Duration) time.Duration { return max(d, time.Second) }

// retryBackoff is the un-jittered ceiling of the delay before retry attempt
// (zero-based) of a failed background refresh: 1 s doubled per attempt,
// capped at 30 s.
func retryBackoff(attempt int) time.Duration {
	if attempt >= 5 {
		return refreshRetryMaxDelay
	}
	return min(refreshRetryBaseDelay<<attempt, refreshRetryMaxDelay)
}

// jitteredRetryBackoff draws uniformly from the upper half of
// retryBackoff(attempt): the documented roughly 1 s, 2 s, 4 s cadence holds,
// while a fleet of clients whose tokens expire together does not retry in
// lockstep.
func jitteredRetryBackoff(attempt int) time.Duration {
	ceiling := retryBackoff(attempt)
	lower := ceiling / 2
	return lower + time.Duration(rand.Int64N(int64(ceiling-lower)+1))
}

// StartRefresh starts a background loop that keeps the token fresh and
// returns a function that stops it.
//
// The loop refreshes every [TokenManager.RefreshInterval], recomputed after
// each success so it tracks the latest lifetime the identity provider
// advertised, and at once when [TokenManager.RequestRefresh] is called. A
// failed refresh is logged as a warning and retried on its own schedule
// instead of waiting a whole interval: roughly 1 s, 2 s, 4 s, 8 s, 16 s, then
// every 30 s, each delay drawn from the upper half of its ceiling. The first
// success returns the loop to the regular cadence.
//
// stop cancels any refresh in flight and returns once the loop has exited.
// It is safe to call more than once and from several goroutines. Call
// StartRefresh once per manager.
func (m *TokenManager) StartRefresh() (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.refreshLoop(ctx)
	}()
	var once sync.Once
	return func() {
		once.Do(cancel)
		<-done
	}
}

func (m *TokenManager) refreshLoop(ctx context.Context) {
	t := m.clock.NewTimer(refreshTickPeriod(m.RefreshInterval()))
	defer func() { t.Stop() }()
	failures := 0
	for {
		requested := false
		select {
		case <-ctx.Done():
			return
		case <-t.C():
		case <-m.wake:
			requested = true
		}
		t.Stop()

		var next time.Duration
		err := m.RefreshNow(ctx)
		switch {
		case ctx.Err() != nil:
			return
		case err == nil:
			failures = 0
			next = refreshTickPeriod(m.RefreshInterval())
		default:
			next = jitteredRetryBackoff(failures)
			failures++
			m.logger.Warn("token refresh failed; retrying with backoff",
				"error", err.Error(),
				"requested", requested,
				"consecutive_failures", failures,
				"retry_in_ms", next.Milliseconds())
		}
		t = m.clock.NewTimer(next)
	}
}

// PerRPCCredentials returns gRPC credentials that attach the cached token to
// every RPC as "authorization: <type> <token>". They do not require transport
// security, so plaintext http hosts work for local development; the token
// then crosses the wire in cleartext.
func (m *TokenManager) PerRPCCredentials() credentials.PerRPCCredentials {
	return bearerCredentials{m: m}
}

// bearerCredentials attaches a TokenManager's cached header.
type bearerCredentials struct{ m *TokenManager }

func (b bearerCredentials) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	b.m.mu.RLock()
	defer b.m.mu.RUnlock()
	return map[string]string{"authorization": b.m.header}, nil
}

func (bearerCredentials) RequireTransportSecurity() bool { return false }
