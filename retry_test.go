package rociadb

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func retryStatusErr(op string, code codes.Code, msg string) error {
	return statusError(op, status.Error(code, msg), nil)
}

func abortedErr() error {
	return retryStatusErr("failed to put node", codes.Aborted, "write conflict, retry")
}
func unavailableErr() error {
	return retryStatusErr("failed to put node", codes.Unavailable, "server draining")
}
func notFoundErr() error { return retryStatusErr("failed to get node", codes.NotFound, "node absent") }

// recordingSleeper records every wait it is asked for and returns at once.
type recordingSleeper struct{ waits []time.Duration }

func (r *recordingSleeper) sleep(_ context.Context, d time.Duration) error {
	r.waits = append(r.waits, d)
	return nil
}

// runRetry runs op under policy with a recording sleeper and counts the calls.
func runRetry(policy RetryPolicy, results func(attempt int) (int, error)) (value, calls int, waits []time.Duration, err error) {
	rec := &recordingSleeper{}
	value, err = retry(context.Background(), policy, func(context.Context) (int, error) {
		calls++
		return results(calls)
	}, rec.sleep)
	return value, calls, rec.waits, err
}

func TestDefaultRetryPolicy(t *testing.T) {
	p := DefaultRetryPolicy()
	if p.MaxAttempts != 3 || p.BaseDelay != 100*time.Millisecond || p.MaxDelay != 2*time.Second {
		t.Fatalf("unexpected defaults: %+v", p)
	}
	if p.RetryUnavailable {
		t.Fatal("UNAVAILABLE must be opt-in, not retried by default")
	}
}

func TestRetryDelayCeilingDoublesThenSaturates(t *testing.T) {
	p := RetryPolicy{BaseDelay: 100 * time.Millisecond, MaxDelay: 2 * time.Second}
	want := []time.Duration{100, 200, 400, 800, 1600, 2000, 2000}
	for i, ms := range want {
		if got := p.delayCeiling(uint32(i)); got != ms*time.Millisecond {
			t.Errorf("ceiling for retry %d = %v, want %v", i, got, ms*time.Millisecond)
		}
	}
}

func TestRetryDelayCeilingNeverOverflows(t *testing.T) {
	p := RetryPolicy{BaseDelay: time.Millisecond, MaxDelay: 5 * time.Second}
	for _, retry := range []uint32{30, 31, 32, 63, 64, 65, math.MaxUint32} {
		if got := p.delayCeiling(retry); got != 5*time.Second {
			t.Errorf("ceiling for retry %d = %v, want 5s", retry, got)
		}
	}
	huge := RetryPolicy{BaseDelay: time.Duration(math.MaxInt64), MaxDelay: time.Duration(math.MaxInt64)}
	if got := huge.delayCeiling(3); got != time.Duration(math.MaxInt64) {
		t.Fatalf("a huge base must saturate, got %v", got)
	}
}

func TestRetryDelayCeilingAppliesMaxDelayBelowBase(t *testing.T) {
	p := RetryPolicy{BaseDelay: 30 * time.Second, MaxDelay: time.Second}
	if got := p.delayCeiling(0); got != time.Second {
		t.Fatalf("max delay must win over a larger base, got %v", got)
	}
}

func TestRetryNegativeDelaysScheduleNoWait(t *testing.T) {
	p := RetryPolicy{BaseDelay: -time.Second, MaxDelay: time.Second}
	if got := p.delayCeiling(2); got != 0 {
		t.Fatalf("a negative base must read as zero, got %v", got)
	}
	p = RetryPolicy{BaseDelay: time.Second, MaxDelay: -time.Second}
	if got := p.delayCeiling(2); got != 0 {
		t.Fatalf("a negative max must read as zero, got %v", got)
	}
}

func TestRetryZeroBaseDelayNeverSleeps(t *testing.T) {
	p := RetryPolicy{MaxAttempts: 4, BaseDelay: 0, MaxDelay: time.Second}
	for i := uint32(0); i < 5; i++ {
		if got := p.delayCeiling(i); got != 0 {
			t.Fatalf("ceiling for retry %d = %v, want 0", i, got)
		}
	}
	if got := fullJitter(0); got != 0 {
		t.Fatalf("fullJitter(0) = %v", got)
	}
	_, calls, waits, err := runRetry(p, func(int) (int, error) { return 0, abortedErr() })
	if err == nil || calls != 4 {
		t.Fatalf("calls = %d, err = %v", calls, err)
	}
	if len(waits) != 0 {
		t.Fatalf("a zero delay must not sleep at all, slept %v", waits)
	}
}

func TestFullJitterStaysWithinItsCapAndVaries(t *testing.T) {
	limit := 200 * time.Millisecond
	seen := map[time.Duration]bool{}
	for range 64 {
		d := fullJitter(limit)
		if d < 0 || d > limit {
			t.Fatalf("full jitter must stay in [0, %v], got %v", limit, d)
		}
		seen[d] = true
	}
	// A jitter source that collapsed to a constant would be caught here; a
	// real one practically never repeats at nanosecond resolution.
	if len(seen) <= 32 {
		t.Fatalf("full jitter must spread the delay out, got only %d distinct values", len(seen))
	}
	for _, c := range []time.Duration{0, 1, 2, 2 * time.Second, time.Duration(math.MaxInt64)} {
		for range 16 {
			if d := fullJitter(c); d < 0 || d > c {
				t.Fatalf("fullJitter(%v) = %v is out of range", c, d)
			}
		}
	}
}

func TestRetryReturnsTheFirstSuccessWithoutSleeping(t *testing.T) {
	v, calls, waits, err := runRetry(DefaultRetryPolicy(), func(int) (int, error) { return 7, nil })
	if err != nil || v != 7 {
		t.Fatalf("value = %d, err = %v", v, err)
	}
	if calls != 1 || len(waits) != 0 {
		t.Fatalf("success must not be retried: calls = %d, waits = %v", calls, waits)
	}
}

func TestRetryReplaysAbortedUntilTheOperationSucceeds(t *testing.T) {
	p := DefaultRetryPolicy()
	p.MaxAttempts = 5
	v, calls, waits, err := runRetry(p, func(n int) (int, error) {
		if n < 3 {
			return 0, abortedErr()
		}
		return n, nil
	})
	if err != nil || v != 3 || calls != 3 {
		t.Fatalf("value = %d, calls = %d, err = %v", v, calls, err)
	}
	if len(waits) != 2 {
		t.Fatalf("two failures mean two waits, got %v", waits)
	}
}

func TestRetryStopsAtMaxAttempts(t *testing.T) {
	p := DefaultRetryPolicy()
	p.MaxAttempts = 4
	_, calls, waits, err := runRetry(p, func(int) (int, error) { return 0, abortedErr() })
	if calls != 4 {
		t.Fatalf("MaxAttempts counts the first attempt: calls = %d", calls)
	}
	if !IsAborted(err) {
		t.Fatalf("the server's own status must be returned, got %v", err)
	}
	if len(waits) != 3 {
		t.Fatalf("there is no wait after the final attempt: waits = %v", waits)
	}
}

func TestRetryDoesNotRetryNotFound(t *testing.T) {
	_, calls, _, err := runRetry(DefaultRetryPolicy(), func(int) (int, error) { return 0, notFoundErr() })
	if calls != 1 || !IsNotFound(err) {
		t.Fatalf("NOT_FOUND must be returned as is: calls = %d, err = %v", calls, err)
	}

	// An error with no gRPC code at all is just as final.
	_, calls, _, err = runRetry(DefaultRetryPolicy(), func(int) (int, error) {
		return 0, validationError("page limit must be positive")
	})
	var e *Error
	if calls != 1 || !errors.As(err, &e) || e.Kind != KindValidation {
		t.Fatalf("a validation error must be returned as is: calls = %d, err = %v", calls, err)
	}
	_, calls, _, err = runRetry(DefaultRetryPolicy(), func(int) (int, error) { return 0, errors.New("plain") })
	if calls != 1 || err == nil || err.Error() != "plain" {
		t.Fatalf("a foreign error must be returned as is: calls = %d, err = %v", calls, err)
	}
}

func TestRetryUnavailableOptIn(t *testing.T) {
	_, calls, _, err := runRetry(DefaultRetryPolicy(), func(int) (int, error) { return 0, unavailableErr() })
	if calls != 1 || err == nil {
		t.Fatalf("UNAVAILABLE is not retried by default: calls = %d", calls)
	}

	p := DefaultRetryPolicy()
	p.RetryUnavailable = true
	_, calls, _, err = runRetry(p, func(int) (int, error) { return 0, unavailableErr() })
	if calls != 3 || err == nil {
		t.Fatalf("RetryUnavailable must replay UNAVAILABLE: calls = %d", calls)
	}
}

func TestRetryZeroOrOneAttemptRunsTheOperationOnce(t *testing.T) {
	for _, n := range []uint32{0, 1} {
		p := DefaultRetryPolicy()
		p.MaxAttempts = n
		_, calls, waits, err := runRetry(p, func(int) (int, error) { return 0, abortedErr() })
		if calls != 1 || err == nil || len(waits) != 0 {
			t.Fatalf("MaxAttempts = %d: calls = %d, waits = %v, err = %v", n, calls, waits, err)
		}
	}
}

func TestRetryBackoffBounds(t *testing.T) {
	p := RetryPolicy{MaxAttempts: 7, BaseDelay: 100 * time.Millisecond, MaxDelay: time.Second}
	_, calls, waits, _ := runRetry(p, func(int) (int, error) { return 0, abortedErr() })
	if calls != 7 || len(waits) != 6 {
		t.Fatalf("calls = %d, waits = %v", calls, waits)
	}
	ceilings := []time.Duration{100, 200, 400, 800, 1000, 1000}
	for i, w := range waits {
		if w < 0 || w > ceilings[i]*time.Millisecond {
			t.Errorf("wait %d = %v, want within [0, %v]", i, w, ceilings[i]*time.Millisecond)
		}
	}
}

func TestRetryPassesTheContextToEveryAttempt(t *testing.T) {
	type key struct{}
	ctx := context.WithValue(context.Background(), key{}, "marker")
	rec := &recordingSleeper{}
	_, err := retry(ctx, DefaultRetryPolicy(), func(c context.Context) (int, error) {
		if c.Value(key{}) != "marker" {
			t.Error("the operation must receive the caller's context")
		}
		return 0, abortedErr()
	}, rec.sleep)
	if !IsAborted(err) {
		t.Fatalf("err = %v", err)
	}
}

func TestRetryHonoursContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	p := RetryPolicy{MaxAttempts: 5, BaseDelay: time.Hour, MaxDelay: time.Hour}
	calls := 0
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	done := make(chan error, 1)
	go func() {
		_, err := Retry(ctx, p, func(context.Context) (int, error) {
			calls++
			return 0, abortedErr()
		})
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("the error must wrap the context error, got %v", err)
		}
		if !IsAborted(err) {
			t.Fatalf("the last status must stay reachable, got %v", err)
		}
		if calls != 1 {
			t.Fatalf("no attempt may start after cancellation: calls = %d", calls)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancelling the context must stop the wait")
	}
}

func TestRetryHonoursAContextThatEndedBeforeTheWait(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	p := RetryPolicy{MaxAttempts: 3, BaseDelay: time.Hour, MaxDelay: time.Hour}
	calls := 0
	_, err := Retry(ctx, p, func(context.Context) (int, error) {
		calls++
		return 0, abortedErr()
	})
	if !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("calls = %d, err = %v", calls, err)
	}
}

func TestRetryReportsADeadlineAsDeadlineExceeded(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	p := RetryPolicy{MaxAttempts: 3, BaseDelay: time.Hour, MaxDelay: time.Hour}
	_, err := Retry(ctx, p, func(context.Context) (int, error) { return 0, abortedErr() })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
}

func TestRetryWithTheRealSleeper(t *testing.T) {
	p := RetryPolicy{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: 2 * time.Millisecond}
	calls := 0
	v, err := Retry(context.Background(), p, func(context.Context) (string, error) {
		calls++
		if calls < 3 {
			return "", abortedErr()
		}
		return "done", nil
	})
	if err != nil || v != "done" || calls != 3 {
		t.Fatalf("v = %q, calls = %d, err = %v", v, calls, err)
	}
}
