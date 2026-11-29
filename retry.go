package rociadb

import (
	"context"
	"fmt"
	"math"
	"math/bits"
	"math/rand/v2"
	"time"

	"google.golang.org/grpc/codes"
)

const (
	defaultMaxAttempts = 3
	defaultBaseDelay   = 100 * time.Millisecond
	defaultMaxDelay    = 2 * time.Second

	// jitterBits is how many random bits fullJitter draws, and hence the
	// denominator (2^56) the jitter fraction is expressed over.
	jitterBits = 56
)

// RetryPolicy describes how [Retry] spaces its attempts. The zero value is
// usable but retries nothing: it makes one attempt. Start from
// [DefaultRetryPolicy] and change what you need.
//
// # Schedule
//
// Retry n (zero-based, so retry n is attempt n+1) waits a random duration
// drawn uniformly from [0, min(BaseDelay * 2^n, MaxDelay)]: exponential
// backoff with full jitter. Full jitter rather than a fixed delay because
// the callers that see ABORTED are usually contending with each other; if
// every one of them backed off by exactly the same amount they would collide
// again on the next attempt, whereas drawing from the whole interval spreads
// them out.
//
// With the defaults the ceilings are 100 ms, 200 ms, 400 ms, and so on up to
// 2 s, and the actual waits are uniform below each.
//
// # What is retried
//
// ABORTED always: it is the one code the server requires every caller to
// replay (see [IsAborted]). UNAVAILABLE only when RetryUnavailable is set.
// Nothing else, ever: retrying an INVALID_ARGUMENT or a NOT_FOUND would only
// turn one clear failure into several slow ones. UNAUTHENTICATED is handled
// inside the client already.
type RetryPolicy struct {
	// MaxAttempts is the total number of attempts, the first one included.
	// 1 disables retrying; 0 is treated as 1 rather than as "never run the
	// operation at all". [DefaultRetryPolicy] uses 3.
	MaxAttempts uint32
	// BaseDelay is the delay ceiling before the first retry, doubled before
	// each subsequent one. Zero retries immediately, with no wait at all; a
	// negative value is read as zero. [DefaultRetryPolicy] uses 100 ms.
	BaseDelay time.Duration
	// MaxDelay is the ceiling the doubling never exceeds. A value below
	// BaseDelay wins: the ceiling is applied last, so every wait is drawn
	// from [0, MaxDelay]. A negative value is read as zero.
	// [DefaultRetryPolicy] uses 2 s.
	MaxDelay time.Duration
	// RetryUnavailable also retries UNAVAILABLE, not just ABORTED.
	//
	// UNAVAILABLE means either that the client could not reach a working
	// server at all, or that the server could not reach its own storage in
	// time (reasons write_timeout, storage_unavailable and
	// purge_marks_stale; see [Error.Reason]). Retrying it is safe for a read,
	// and for a write that carries a caller-supplied request ID, since the
	// server's deduplication then recognizes a replay. It is off by default
	// because for a write with an SDK-generated key a retry is a second,
	// distinct write as far as the server is concerned, and the original may
	// well have been applied, before the connection broke or before the
	// server's storage write timed out.
	RetryUnavailable bool
}

// DefaultRetryPolicy returns the policy [Retry] is meant to start from: three
// attempts, a 100 ms base delay, a 2 s ceiling, and UNAVAILABLE not retried.
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		MaxAttempts: defaultMaxAttempts,
		BaseDelay:   defaultBaseDelay,
		MaxDelay:    defaultMaxDelay,
	}
}

// attempts is MaxAttempts with 0 read as 1: a policy always runs the
// operation at least once.
func (p RetryPolicy) attempts() uint32 { return max(p.MaxAttempts, 1) }

// delayCeiling is the un-jittered ceiling for the wait before retry (zero
// based): min(BaseDelay * 2^retry, MaxDelay), saturating instead of
// overflowing for a large retry or BaseDelay. Negative durations read as 0.
func (p RetryPolicy) delayCeiling(retry uint32) time.Duration {
	base, limit := max(p.BaseDelay, 0), max(p.MaxDelay, 0)
	scaled := time.Duration(math.MaxInt64)
	if retry < 63 && base <= time.Duration(math.MaxInt64)>>retry {
		scaled = base << retry
	}
	return min(scaled, limit)
}

// retries reports whether this policy replays a call that failed with err.
func (p RetryPolicy) retries(err error) bool {
	return IsAborted(err) || (p.RetryUnavailable && hasCode(err, codes.Unavailable))
}

// fullJitter draws a duration uniformly from [0, limit].
//
// The scaling is a 128-bit multiply-and-shift rather than a modulo, so every
// nanosecond in the interval is equally likely instead of the lowest few
// being slightly favoured. The 56 random bits are the numerator over 2^56.
func fullJitter(limit time.Duration) time.Duration {
	if limit <= 0 {
		return 0
	}
	n := uint64(limit)
	numerator := rand.Uint64() >> (64 - jitterBits)
	// (n + 1) * numerator >> 56, with numerator < 2^56, maps the fraction
	// onto the inclusive range [0, n]. n + 1 can be 2^63, which still fits
	// in a uint64, and the 128-bit product cannot overflow.
	hi, lo := bits.Mul64(n+1, numerator)
	scaled := hi<<(64-jitterBits) | lo>>jitterBits
	return time.Duration(min(scaled, n))
}

// Retry runs op under policy, replaying it while it fails with a status the
// policy retries, and returns the first success.
//
// op is called once per attempt with ctx and must build the whole call each
// time. The first error the policy does not retry is returned as is, and so
// is the last error once MaxAttempts is exhausted: Retry never invents a
// "retries exhausted" error of its own, so [Error.Code] and [Error.Reason]
// still describe what the server actually said.
//
// ctx governs the waits between attempts: when it ends, Retry stops waiting
// and returns an error that wraps both ctx's error and the last failure, so
// errors.Is(err, context.Canceled) and [IsAborted] both hold. op receives
// ctx too, and is responsible for honouring it during an attempt.
//
// # Reuse one request ID across every attempt
//
// ABORTED never proves nothing was written. A retried write must therefore
// carry the same idempotency key as the attempt that failed, so the server
// recognizes the replay instead of applying the write twice: build the key
// once, outside op, and pass it in through the call's options. An op that
// leaves the request ID unset gets a fresh SDK-generated key on every
// attempt, which is exactly the case the server cannot deduplicate. Reads
// need no such care.
//
// Retry is a package function, not a [Client] method: it neither needs nor
// uses a client.
//
//	var doc map[string]any
//	_, err := rociadb.Retry(ctx, rociadb.DefaultRetryPolicy(),
//		func(ctx context.Context) (struct{}, error) {
//			return struct{}{}, client.GetDocument(ctx, "tenant-1", "products", "sku-123", &doc)
//		})
func Retry[T any](ctx context.Context, policy RetryPolicy, op func(context.Context) (T, error)) (T, error) {
	return retry(ctx, policy, op, sleepContext)
}

// retry is [Retry] with the waiting injected, so tests can observe the
// schedule without sleeping.
func retry[T any](ctx context.Context, policy RetryPolicy, op func(context.Context) (T, error), sleep func(context.Context, time.Duration) error) (T, error) {
	attempts := policy.attempts()
	for n := uint32(0); ; n++ {
		v, err := op(ctx)
		if err == nil {
			return v, nil
		}
		// n retries have been made, so the attempt that just failed was
		// number n+1.
		if n+1 >= attempts || !policy.retries(err) {
			return v, err
		}
		if wait := fullJitter(policy.delayCeiling(n)); wait > 0 {
			if serr := sleep(ctx, wait); serr != nil {
				var zero T
				return zero, fmt.Errorf("retry stopped while waiting for attempt %d: %w: %w", n+2, serr, err)
			}
		}
	}
}

// sleepContext waits for d, or until ctx ends, in which case it returns
// ctx's error.
func sleepContext(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
