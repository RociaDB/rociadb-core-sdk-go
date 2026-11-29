package auth

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/testharness"
)

const (
	testClientID     = "my-client-id"
	testClientSecret = "s3cr3t"
)

func newIdPManager(t *testing.T, idp *testharness.IdP, logger *slog.Logger) (*TokenManager, *fakeClock) {
	t.Helper()
	clk := newFakeClock()
	m, err := newTokenManagerWithClock(context.Background(), nil, NewCredentials(idp.URL(), testClientID, testClientSecret), logger, clk)
	if err != nil {
		t.Fatalf("newTokenManagerWithClock: %v", err)
	}
	return m, clk
}

// assertNothingSecretLogged checks that no record names the token URL, the
// client id, the secret, or any issued token.
func assertNothingSecretLogged(t *testing.T, rec *recorder, idp *testharness.IdP) {
	t.Helper()
	host := strings.TrimSuffix(strings.TrimPrefix(idp.URL(), "http://"), "/token")
	for _, line := range rec.rendered() {
		for _, s := range []string{idp.URL(), host, testClientID, testClientSecret, "token-1", "token-2"} {
			if strings.Contains(line, s) {
				t.Fatalf("log line %q contains %q", line, s)
			}
		}
	}
	for _, l := range rec.levels() {
		if l != slog.LevelWarn && l != slog.LevelDebug {
			t.Fatalf("logged at %v; only Debug and Warn are allowed", l)
		}
	}
}

func authorization(t *testing.T, m *TokenManager) string {
	t.Helper()
	md, err := m.PerRPCCredentials().GetRequestMetadata(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return md["authorization"]
}

func TestNewTokenManagerFetchesTheFirstToken(t *testing.T) {
	idp := testharness.NewIdP(t)
	m, err := NewTokenManager(context.Background(), nil, NewCredentials(idp.URL(), testClientID, testClientSecret), nil)
	if err != nil {
		t.Fatal(err)
	}
	if typ, tok := m.Token(); typ != "Bearer" || tok != "token-1" {
		t.Fatalf("Token() = %q, %q", typ, tok)
	}
	if idp.Requests() != 1 {
		t.Fatalf("requests = %d", idp.Requests())
	}
}

func TestNewTokenManagerReportsARejectedFetch(t *testing.T) {
	idp := testharness.NewIdP(t)
	idp.FailNext(1, http.StatusInternalServerError)
	_, err := NewTokenManager(context.Background(), nil, NewCredentials(idp.URL(), testClientID, testClientSecret), nil)
	var te *TokenError
	if !errors.As(err, &te) || !strings.Contains(err.Error(), "token") {
		t.Fatalf("got %v", err)
	}
}

func TestPerRPCCredentialsHeader(t *testing.T) {
	idp := testharness.NewIdP(t)
	m, _ := newIdPManager(t, idp, nil)
	if got := authorization(t, m); got != "Bearer token-1" {
		t.Fatalf("authorization = %q, want %q", got, "Bearer token-1")
	}
	if m.PerRPCCredentials().RequireTransportSecurity() {
		t.Fatal("RequireTransportSecurity must be false")
	}
	if err := m.RefreshNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := authorization(t, m); got != "Bearer token-2" {
		t.Fatalf("after a refresh, authorization = %q", got)
	}
}

func TestPerRPCCredentialsUsesTheDefaultTokenType(t *testing.T) {
	idp := testharness.NewIdP(t, testharness.WithoutTokenType())
	m, _ := newIdPManager(t, idp, nil)
	if got := authorization(t, m); got != "Bearer token-1" {
		t.Fatalf("authorization = %q", got)
	}
}

func TestMissingExpiresInAssumes300sAndWarns(t *testing.T) {
	idp := testharness.NewIdP(t, testharness.WithExpiresIn(nil))
	rec, logger := newRecorder()
	m, _ := newIdPManager(t, idp, logger)
	if got := m.RefreshInterval(); got != 200*time.Second {
		t.Fatalf("RefreshInterval = %v, want 200s (two thirds of an assumed 300s)", got)
	}
	warns := rec.warnings("omitted expires_in")
	if len(warns) != 1 {
		t.Fatalf("want one warning, got %v", rec.rendered())
	}
	if warns[0].Message != "the token response omitted expires_in; assuming a short lifetime and refreshing on that cadence" {
		t.Fatalf("message = %q", warns[0].Message)
	}
	if v, ok := attrValue(warns[0], "assumed_expires_in_secs"); !ok || v.Int64() != 300 {
		t.Fatalf("assumed_expires_in_secs = %v", v)
	}
	assertNothingSecretLogged(t, rec, idp)
}

func TestNonHTTPSTokenURLWarns(t *testing.T) {
	idp := testharness.NewIdP(t)
	rec, logger := newRecorder()
	m, _ := newIdPManager(t, idp, logger)
	if err := m.RefreshNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	warns := rec.warnings("non-https")
	if len(warns) != 2 {
		t.Fatalf("want one warning per fetch, got %v", rec.rendered())
	}
	if warns[0].Message != "fetching an OAuth2 token over a non-https token_url; client credentials and the access token will be sent in cleartext" {
		t.Fatalf("message = %q", warns[0].Message)
	}
	assertNothingSecretLogged(t, rec, idp)
}

func TestRefreshIntervalTwoThirds(t *testing.T) {
	cases := []struct{ expiresIn, want int }{
		{3600, 2400}, {600, 400}, {90, 60}, {6, 5}, {3, 2}, {2, 1}, {1, 1}, {0, 1},
	}
	for _, c := range cases {
		m, _ := offlineManager(t, "token", time.Duration(c.expiresIn)*time.Second, 0)
		if got := m.RefreshInterval(); got != time.Duration(c.want)*time.Second {
			t.Errorf("expires_in %ds: RefreshInterval = %v, want %ds", c.expiresIn, got, c.want)
		}
	}
}

func TestRefreshTickPeriodNeverZero(t *testing.T) {
	for _, d := range []time.Duration{0, time.Millisecond} {
		if got := refreshTickPeriod(d); got != time.Second {
			t.Errorf("refreshTickPeriod(%v) = %v", d, got)
		}
	}
	for _, s := range []int{1, 2, 5, 400} {
		d := time.Duration(s) * time.Second
		if got := refreshTickPeriod(d); got != d {
			t.Errorf("refreshTickPeriod(%v) = %v", d, got)
		}
	}
}

func TestRetryBackoffDoublesAndCaps(t *testing.T) {
	cases := []struct{ attempt, want int }{
		{0, 1}, {1, 2}, {2, 4}, {3, 8}, {4, 16}, {5, 30}, {6, 30}, {50, 30}, {1 << 30, 30},
	}
	for _, c := range cases {
		if got := retryBackoff(c.attempt); got != time.Duration(c.want)*time.Second {
			t.Errorf("retryBackoff(%d) = %v, want %ds", c.attempt, got, c.want)
		}
	}
}

func TestJitteredRetryBackoffStaysInTheUpperHalf(t *testing.T) {
	for attempt := range 8 {
		ceiling := retryBackoff(attempt)
		distinct := map[time.Duration]bool{}
		for range 32 {
			d := jitteredRetryBackoff(attempt)
			if d < ceiling/2 || d > ceiling {
				t.Fatalf("jitteredRetryBackoff(%d) = %v outside [%v, %v]", attempt, d, ceiling/2, ceiling)
			}
			distinct[d] = true
		}
		if len(distinct) <= 8 {
			t.Fatalf("attempt %d produced only %d distinct delays", attempt, len(distinct))
		}
	}
}

func TestFailedRefreshKeepsCachedToken(t *testing.T) {
	m, _ := offlineManager(t, "still-valid-token", 600*time.Second, 0)
	err := m.RefreshNow(context.Background())
	var te *TokenError
	if !errors.As(err, &te) {
		t.Fatalf("want *TokenError, got %v", err)
	}
	if _, tok := m.Token(); tok != "still-valid-token" {
		t.Fatalf("a failed refresh replaced the cached token with %q", tok)
	}
}

func TestFailedIdPRefreshKeepsCachedToken(t *testing.T) {
	idp := testharness.NewIdP(t)
	m, _ := newIdPManager(t, idp, nil)
	idp.FailNext(1, http.StatusServiceUnavailable)
	if err := m.RefreshNow(context.Background()); err == nil {
		t.Fatal("a 503 must surface")
	}
	if got := authorization(t, m); got != "Bearer token-1" {
		t.Fatalf("authorization = %q", got)
	}
}

// holdRefresh stands in for a refresh already in flight: it takes the
// refresh slot, runs call in a goroutine, and waits until that call is queued
// behind the slot. finish releases the slot after recording the outcome of
// the stand-in refresh, exactly as RefreshNow does.
func holdRefresh(t *testing.T, m *TokenManager, call func() error) (finish func(failure string) error) {
	t.Helper()
	m.sem <- struct{}{}
	result := make(chan error, 1)
	go func() { result <- call() }()
	waitFor(t, "the call to queue behind the refresh", func() bool { return m.waiting.Load() == 1 })
	return func(failure string) error {
		m.lastFailure = failure
		m.generation.Add(1)
		<-m.sem
		select {
		case err := <-result:
			return err
		case <-time.After(5 * time.Second):
			t.Fatal("the queued call never returned")
			return nil
		}
	}
}

func TestRefreshNowCoalescesIntoAConcurrentSuccess(t *testing.T) {
	m, _ := offlineManager(t, "token", 600*time.Second, 0)
	finish := holdRefresh(t, m, func() error { return m.RefreshNow(context.Background()) })
	if err := finish(""); err != nil {
		t.Fatalf("a coalesced caller must return nil without fetching (a fetch fails offline): %v", err)
	}
	if n := m.fetchAttempts.Load(); n != 0 {
		t.Fatalf("fetch attempts = %d, want 0", n)
	}
}

func TestRefreshNowCoalescesIntoAConcurrentFailure(t *testing.T) {
	m, _ := offlineManager(t, "token", 600*time.Second, 0)
	finish := holdRefresh(t, m, func() error { return m.RefreshNow(context.Background()) })
	err := finish("the idp said 503")
	var te *TokenError
	if !errors.As(err, &te) || !strings.Contains(err.Error(), "the idp said 503") {
		t.Fatalf("want the inherited failure, got %v", err)
	}
	if !strings.HasPrefix(err.Error(), "a concurrent token refresh failed, so this one did not repeat it: ") {
		t.Fatalf("message = %q", err.Error())
	}
	if n := m.fetchAttempts.Load(); n != 0 {
		t.Fatalf("fetch attempts = %d, want 0", n)
	}
}

func TestLaterRefreshRetriesRatherThanInheritingASettledFailure(t *testing.T) {
	m, _ := offlineManager(t, "token", 600*time.Second, 0)
	if err := m.RefreshNow(context.Background()); err == nil {
		t.Fatal("offline refresh must fail")
	}
	if m.fetchAttempts.Load() != 1 || m.generation.Load() != 1 || m.lastFailure == "" {
		t.Fatalf("attempts=%d generation=%d failure=%q", m.fetchAttempts.Load(), m.generation.Load(), m.lastFailure)
	}
	if err := m.RefreshNow(context.Background()); err == nil {
		t.Fatal("still offline")
	}
	if m.fetchAttempts.Load() != 2 {
		t.Fatalf("a caller arriving after the failure settled must fetch; attempts = %d", m.fetchAttempts.Load())
	}
}

func TestSuccessfulRefreshClearsTheRecordedFailure(t *testing.T) {
	idp := testharness.NewIdP(t)
	m, _ := newIdPManager(t, idp, nil)
	idp.FailNext(1, http.StatusInternalServerError)
	if err := m.RefreshNow(context.Background()); err == nil {
		t.Fatal("want a failure")
	}
	if m.lastFailure == "" {
		t.Fatal("the failure must be recorded")
	}
	if err := m.RefreshNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	if m.lastFailure != "" {
		t.Fatalf("lastFailure = %q after a success", m.lastFailure)
	}
}

func TestRefreshNowWaitingCallerHonoursItsContext(t *testing.T) {
	m, _ := offlineManager(t, "token", 600*time.Second, 0)
	ctx, cancel := context.WithCancel(context.Background())
	finish := holdRefresh(t, m, func() error { return m.RefreshNow(ctx) })
	cancel()
	// The queued caller gives up on its own; drain before releasing.
	waitFor(t, "the cancelled caller to stop waiting", func() bool { return m.waiting.Load() == 0 })
	err := finish("")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	var te *TokenError
	if !errors.As(err, &te) {
		t.Fatalf("want *TokenError, got %T", err)
	}
}

func TestAbandonedRefreshIsNotSharedWithWaiters(t *testing.T) {
	idp := testharness.NewIdP(t)
	m, _ := newIdPManager(t, idp, nil)
	idp.SetDelay(5 * time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := m.RefreshNow(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	if g := m.generation.Load(); g != 0 {
		t.Fatalf("an abandoned attempt must not count as one; generation = %d", g)
	}
}

func TestRefreshNowSingleFlight(t *testing.T) {
	idp := testharness.NewIdP(t)
	m, _ := newIdPManager(t, idp, nil)
	release := idp.Hold()
	defer release()

	const callers = 50
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- m.RefreshNow(context.Background())
		}()
	}
	waitFor(t, "every other caller to queue behind the first", func() bool { return m.waiting.Load() == callers-1 })
	waitFor(t, "the first caller to reach the idp", func() bool { return idp.Requests() == 2 })
	release()
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := idp.Requests(); got != 2 {
		t.Fatalf("idp requests = %d, want 2 (initial + one shared refresh)", got)
	}
	if got := authorization(t, m); got != "Bearer token-2" {
		t.Fatalf("authorization = %q", got)
	}
}

func TestConcurrentRefreshesAgainstAFailingIdPShareOneAttempt(t *testing.T) {
	idp := testharness.NewIdP(t)
	m, _ := newIdPManager(t, idp, nil)
	idp.FailNext(16, http.StatusInternalServerError)
	release := idp.Hold()
	defer release()

	const callers = 8
	errs := make(chan error, callers)
	for range callers {
		go func() { errs <- m.RefreshNow(context.Background()) }()
	}
	waitFor(t, "the other callers to queue", func() bool { return m.waiting.Load() == callers-1 })
	waitFor(t, "the first caller to reach the idp", func() bool { return idp.Requests() == 2 })
	release()
	for range callers {
		if err := <-errs; err == nil {
			t.Fatal("every caller must be told the refresh failed")
		}
	}
	if got := idp.Requests(); got != 2 {
		t.Fatalf("idp requests = %d, want 2", got)
	}
}

func TestEnsureFreshMakesNoRequestWhileFresh(t *testing.T) {
	m, _ := offlineManager(t, "token", 600*time.Second, time.Second)
	if err := m.EnsureFresh(context.Background(), 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if n := m.fetchAttempts.Load(); n != 0 {
		t.Fatalf("fetch attempts = %d", n)
	}
}

func TestEnsureFreshRefreshesUnderTheMargin(t *testing.T) {
	m, _ := offlineManager(t, "nearly-expired", 10*time.Second, 7*time.Second)
	err := m.EnsureFresh(context.Background(), 5*time.Second)
	var te *TokenError
	if !errors.As(err, &te) {
		t.Fatalf("want *TokenError, got %v", err)
	}
	if n := m.fetchAttempts.Load(); n != 1 {
		t.Fatalf("fetch attempts = %d, want 1", n)
	}
	if _, tok := m.Token(); tok != "nearly-expired" {
		t.Fatalf("cached token replaced with %q", tok)
	}
}

func TestEnsureFreshRefreshesAnExpiredToken(t *testing.T) {
	m, _ := offlineManager(t, "expired", 600*time.Second, 1200*time.Second)
	if r := m.remaining(); r != 0 {
		t.Fatalf("remaining = %v, want 0", r)
	}
	if err := m.EnsureFresh(context.Background(), 5*time.Second); err == nil {
		t.Fatal("an expired token must be refreshed (and fail offline)")
	}
	if n := m.fetchAttempts.Load(); n != 1 {
		t.Fatalf("fetch attempts = %d", n)
	}
}

func TestEnsureFreshAgainstTheIdP(t *testing.T) {
	idp := testharness.NewIdP(t, testharness.WithExpiresIn(10))
	m, clk := newIdPManager(t, idp, nil)
	clk.Advance(4 * time.Second)
	if err := m.EnsureFresh(context.Background(), 5*time.Second); err != nil || idp.Requests() != 1 {
		t.Fatalf("6s left of 10: err=%v requests=%d", err, idp.Requests())
	}
	clk.Advance(2 * time.Second)
	if err := m.EnsureFresh(context.Background(), 5*time.Second); err != nil || idp.Requests() != 2 {
		t.Fatalf("4s left of 10: err=%v requests=%d", err, idp.Requests())
	}
	if _, tok := m.Token(); tok != "token-2" {
		t.Fatalf("token = %q", tok)
	}
}

func TestEnsureFreshCoalesces(t *testing.T) {
	m, _ := offlineManager(t, "expired", time.Second, time.Minute)
	finish := holdRefresh(t, m, func() error { return m.EnsureFresh(context.Background(), 5*time.Second) })
	if err := finish(""); err != nil {
		t.Fatalf("a coalesced caller must return nil: %v", err)
	}
	if n := m.fetchAttempts.Load(); n != 0 {
		t.Fatalf("fetch attempts = %d", n)
	}
}

func TestRequestRefreshMarksStaleWithoutBlocking(t *testing.T) {
	idp := testharness.NewIdP(t)
	m, _ := newIdPManager(t, idp, nil)
	idp.SetDelay(5 * time.Second) // would be felt if RequestRefresh fetched
	start := time.Now()
	m.RequestRefresh()
	m.RequestRefresh()
	if time.Since(start) > time.Second || idp.Requests() != 1 {
		t.Fatal("RequestRefresh must neither block nor fetch")
	}
	select {
	case <-m.wake:
	default:
		t.Fatal("RequestRefresh must leave a wake-up for the background loop")
	}
	idp.SetDelay(0)
	if err := m.EnsureFresh(context.Background(), time.Second); err != nil {
		t.Fatal(err)
	}
	if idp.Requests() != 2 {
		t.Fatalf("EnsureFresh after RequestRefresh must fetch; requests = %d", idp.Requests())
	}
	if err := m.EnsureFresh(context.Background(), time.Second); err != nil || idp.Requests() != 2 {
		t.Fatalf("the stale mark must clear once refreshed; requests = %d", idp.Requests())
	}
}

func TestBackgroundRefreshOnTheRegularCadence(t *testing.T) {
	idp := testharness.NewIdP(t)
	rec, logger := newRecorder()
	m, clk := newIdPManager(t, idp, logger)
	stop := m.StartRefresh()
	defer stop()
	for i := 2; i <= 3; i++ {
		tm := clk.nextTimer(t)
		if tm.d != 400*time.Second {
			t.Fatalf("timer = %v, want 400s", tm.d)
		}
		clk.Advance(tm.d)
		waitFor(t, "the scheduled refresh", func() bool { return idp.Requests() == i })
	}
	clk.nextTimer(t)
	if got := authorization(t, m); got != "Bearer token-3" {
		t.Fatalf("authorization = %q", got)
	}
	if w := rec.warnings("token refresh failed"); len(w) != 0 {
		t.Fatalf("unexpected warnings: %v", rec.rendered())
	}
}

func TestBackgroundRefreshBacksOff(t *testing.T) {
	idp := testharness.NewIdP(t)
	rec, logger := newRecorder()
	m, clk := newIdPManager(t, idp, logger)
	ceilings := []time.Duration{1, 2, 4, 8, 16, 30, 30}
	idp.FailNext(len(ceilings), http.StatusInternalServerError)

	stop := m.StartRefresh()
	defer stop()

	first := clk.nextTimer(t)
	if first.d != 400*time.Second {
		t.Fatalf("first timer = %v, want the regular 400s cadence", first.d)
	}
	clk.Advance(first.d)

	for i, c := range ceilings {
		ceiling := c * time.Second
		tm := clk.nextTimer(t)
		if tm.d < ceiling/2 || tm.d > ceiling {
			t.Fatalf("retry %d: backoff %v outside [%v, %v]", i, tm.d, ceiling/2, ceiling)
		}
		if got := idp.Requests(); got != i+2 {
			t.Fatalf("retry %d: requests = %d, want %d", i, got, i+2)
		}
		warns := rec.warnings("token refresh failed; retrying with backoff")
		if len(warns) != i+1 {
			t.Fatalf("want %d warnings, got %v", i+1, rec.rendered())
		}
		last := warns[i]
		if v, _ := attrValue(last, "consecutive_failures"); v.Int64() != int64(i+1) {
			t.Fatalf("consecutive_failures = %v, want %d", v, i+1)
		}
		if v, _ := attrValue(last, "retry_in_ms"); v.Int64() != tm.d.Milliseconds() {
			t.Fatalf("retry_in_ms = %v, want %d", v, tm.d.Milliseconds())
		}
		if v, _ := attrValue(last, "requested"); v.Bool() {
			t.Fatal("requested must be false for a timer-driven refresh")
		}
		if v, ok := attrValue(last, "error"); !ok || !strings.Contains(v.String(), "token endpoint returned error") {
			t.Fatalf("error attribute = %v", v)
		}
		clk.Advance(tm.d)
	}

	// The next attempt succeeds and the loop returns to the regular cadence.
	back := clk.nextTimer(t)
	if back.d != 400*time.Second {
		t.Fatalf("after recovery the timer = %v, want 400s", back.d)
	}
	if got := authorization(t, m); got != "Bearer token-2" {
		t.Fatalf("authorization = %q", got)
	}
	assertNothingSecretLogged(t, rec, idp)
}

func TestRequestedRefreshIsHonouredDuringBackoff(t *testing.T) {
	idp := testharness.NewIdP(t)
	rec, logger := newRecorder()
	m, clk := newIdPManager(t, idp, logger)
	stop := m.StartRefresh()
	defer stop()

	clk.nextTimer(t) // the regular 400s cadence
	idp.FailNext(1, http.StatusInternalServerError)
	m.RequestRefresh()
	backoff := clk.nextTimer(t)
	if backoff.d > time.Second {
		t.Fatalf("backoff = %v", backoff.d)
	}
	if v, _ := attrValue(rec.warnings("token refresh failed")[0], "requested"); !v.Bool() {
		t.Fatal("requested must be true for a requested refresh")
	}

	// Without advancing the clock, a second request must still be honoured.
	m.RequestRefresh()
	if tm := clk.nextTimer(t); tm.d != 400*time.Second {
		t.Fatalf("after a successful requested refresh the timer = %v", tm.d)
	}
	if got := idp.Requests(); got != 3 {
		t.Fatalf("requests = %d, want 3", got)
	}
	if got := authorization(t, m); got != "Bearer token-2" {
		t.Fatalf("authorization = %q", got)
	}
}

func TestBackgroundRefreshTracksTheLatestLifetime(t *testing.T) {
	idp := testharness.NewIdP(t)
	m, clk := newIdPManager(t, idp, nil)
	stop := m.StartRefresh()
	defer stop()
	idp.SetExpiresIn(90)
	clk.Advance(clk.nextTimer(t).d)
	if tm := clk.nextTimer(t); tm.d != 60*time.Second {
		t.Fatalf("timer = %v, want 60s for a 90s token", tm.d)
	}
}

func TestStopIsIdempotent(t *testing.T) {
	idp := testharness.NewIdP(t)
	m, clk := newIdPManager(t, idp, nil)
	stop := m.StartRefresh()
	clk.nextTimer(t)
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() { defer wg.Done(); stop() }()
	}
	wg.Wait()
	stop()
	clk.Advance(time.Hour)
	m.RequestRefresh()
	clk.noTimer(t)
	if got := idp.Requests(); got != 1 {
		t.Fatalf("a stopped loop refreshed: requests = %d", got)
	}
}

func TestStopAbortsAnInFlightRefresh(t *testing.T) {
	idp := testharness.NewIdP(t)
	rec, logger := newRecorder()
	m, clk := newIdPManager(t, idp, logger)
	stop := m.StartRefresh()
	clk.nextTimer(t)
	idp.SetDelay(10 * time.Second)
	m.RequestRefresh()
	waitFor(t, "the refresh to reach the idp", func() bool { return idp.Requests() == 2 })
	start := time.Now()
	stop()
	if time.Since(start) > 2*time.Second {
		t.Fatal("stop must cancel an in-flight refresh rather than wait it out")
	}
	if w := rec.warnings("token refresh failed"); len(w) != 0 {
		t.Fatalf("a refresh cancelled by stop is not a failure: %v", rec.rendered())
	}
}
