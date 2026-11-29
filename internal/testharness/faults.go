package testharness

import (
	"context"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// rpcError is a failed call as the real server produces it: a status code, a
// message, and the reason it attaches as trailing metadata ("" for none).
// The interceptors turn the reason into the trailer.
type rpcError struct {
	code   codes.Code
	msg    string
	reason string
}

func (e *rpcError) Error() string { return fmt.Sprintf("%v: %s", e.code, e.msg) }

// GRPCStatus lets gRPC send the error as its status.
func (e *rpcError) GRPCStatus() *status.Status { return status.New(e.code, e.msg) }

// ReasonFor is the reason the real server attaches to a status with code:
// the snake_case name of the code, except ABORTED, which reads "conflict".
// Codes the server never produces itself (UNAVAILABLE belongs to the
// transport, not the application) carry none, and ReasonFor returns "".
func ReasonFor(code codes.Code) string {
	switch code {
	case codes.InvalidArgument:
		return "invalid_argument"
	case codes.NotFound:
		return "not_found"
	case codes.AlreadyExists:
		return "already_exists"
	case codes.PermissionDenied:
		return "permission_denied"
	case codes.Unauthenticated:
		return "unauthenticated"
	case codes.Aborted:
		return "conflict"
	case codes.Internal:
		return "internal"
	default:
		return ""
	}
}

// serverError builds an error the way the real server does: code, message
// and the matching reason.
func serverError(code codes.Code, format string, args ...any) error {
	return &rpcError{code: code, msg: fmt.Sprintf(format, args...), reason: ReasonFor(code)}
}

// failure is one scripted failure.
type failure struct {
	code   codes.Code
	msg    string
	reason string
}

// downloadFailure is a scripted torn Download.
type downloadFailure struct {
	chunks int
	code   codes.Code
}

// faults holds every scripted behaviour. It is guarded by state.mu.
type faults struct {
	failures       map[string][]failure
	delays         map[string]time.Duration
	holds          map[string]chan struct{}
	chunkDelay     time.Duration
	accepted       map[string]bool // nil accepts anything, including no header
	downloadFail   *downloadFailure
	uploadReject   *codes.Code
	nonRFC3339Time bool
}

// FailNext makes the next n calls of method fail with code and msg, carrying
// the reason the real server attaches to code (see [ReasonFor]). method is
// the full gRPC method name, for example "/rocia.v1.DocumentService/GetDoc".
// Failures queue up behind any already scripted for the same method.
func (s *Server) FailNext(method string, n int, code codes.Code, msg string) {
	s.FailNextWithReason(method, n, code, msg, ReasonFor(code))
}

// FailNextWithReason is [Server.FailNext] with an explicit reason trailer;
// an empty reason sends no trailer at all.
func (s *Server) FailNextWithReason(method string, n int, code codes.Code, msg, reason string) {
	s.st.mu.Lock()
	defer s.st.mu.Unlock()
	for i := 0; i < n; i++ {
		s.st.faults.failures[method] = append(s.st.faults.failures[method], failure{code, msg, reason})
	}
}

// Delay makes every later call of method sleep for d before answering. The
// sleep ends early, with the call's context error, when the caller's
// deadline passes or it cancels. A zero d removes the delay.
func (s *Server) Delay(method string, d time.Duration) {
	s.st.mu.Lock()
	defer s.st.mu.Unlock()
	if d <= 0 {
		delete(s.st.faults.delays, method)
		return
	}
	s.st.faults.delays[method] = d
}

// Hold makes every later call of method wait, after its delay and before
// its handler, until release is called or the caller's context ends. A call
// that takes a scripted failure is not held: it fails as soon as its delay
// is over, so a test can make one call of a batch fail while every other
// stays in flight. A held call counts as in flight, so a test can wait for
// [Server.CallCount] to reach n and then assert on [Server.MaxInFlight]
// without depending on timing. release is idempotent.
func (s *Server) Hold(method string) (release func()) {
	gate := make(chan struct{})
	s.st.mu.Lock()
	s.st.faults.holds[method] = gate
	s.st.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			s.st.mu.Lock()
			if s.st.faults.holds[method] == gate {
				delete(s.st.faults.holds, method)
			}
			s.st.mu.Unlock()
			close(gate)
		})
	}
}

// DelayDownloadChunks makes every later Download sleep for d before sending
// each chunk, so a transfer outlives a deadline that its opening call would
// not. A zero d removes the delay.
func (s *Server) DelayDownloadChunks(d time.Duration) {
	s.st.mu.Lock()
	defer s.st.mu.Unlock()
	s.st.faults.chunkDelay = d
}

// RequireToken makes every later call, on every RPC including the two
// streaming ones, fail with UNAUTHENTICATED unless its authorization header
// is "Bearer " followed by one of tokens. A call with no header is rejected
// too. A rejected call is still recorded, but it consumes no scripted
// failure and waits out no delay.
func (s *Server) RequireToken(tokens ...string) {
	accepted := make(map[string]bool, len(tokens))
	for _, t := range tokens {
		accepted["Bearer "+t] = true
	}
	s.st.mu.Lock()
	defer s.st.mu.Unlock()
	s.st.faults.accepted = accepted
}

// FailDownloadAfterChunks makes the next Download send chunks chunks and
// then fail the stream with code (and no reason). It is one-shot. A chunks
// of 0 fails before any chunk, which is still distinct from a rejected
// opening call: the stream opened. A count beyond the file's length means
// the whole file arrives and then the stream fails.
func (s *Server) FailDownloadAfterChunks(chunks int, code codes.Code) {
	s.st.mu.Lock()
	defer s.st.mu.Unlock()
	s.st.faults.downloadFail = &downloadFailure{chunks: chunks, code: code}
}

// FailUploadBeforeReading makes the next Upload fail with code (and no
// reason) without reading a single message of its request stream, which a
// real server is free to do. It is one-shot, and the call is not recorded.
func (s *Server) FailUploadBeforeReading(code codes.Code) {
	s.st.mu.Lock()
	defer s.st.mu.Unlock()
	s.st.faults.uploadReject = &code
}

// EmitNonRFC3339Timestamps makes every later write stamp created_at and
// updated_at as "YYYY-MM-DD hh:mm:ss", with no time zone: the way a server
// rendering a database timestamp with a default formatter would. The clock
// itself is unchanged.
func (s *Server) EmitNonRFC3339Timestamps() {
	s.st.mu.Lock()
	defer s.st.mu.Unlock()
	s.st.faults.nonRFC3339Time = true
}

// gate applies a call's token requirement, its delay, and then either its
// scripted failure or its hold. Nothing is awaited while the lock is held.
func (st *state) gate(ctx context.Context, method, auth string) error {
	st.mu.Lock()
	if st.faults.accepted != nil && !st.faults.accepted[auth] {
		st.mu.Unlock()
		return serverError(codes.Unauthenticated, "%s rejected: the bearer token is not accepted", method)
	}
	var fail *failure
	if q := st.faults.failures[method]; len(q) > 0 {
		fail = &q[0]
		st.faults.failures[method] = q[1:]
	}
	delay := st.faults.delays[method]
	hold := st.faults.holds[method]
	st.mu.Unlock()

	if err := sleep(ctx, delay); err != nil {
		return err
	}
	if fail != nil {
		return &rpcError{code: fail.code, msg: fail.msg, reason: fail.reason}
	}
	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		}
	}
	return nil
}

// sleep waits for d, or returns the status of ctx's error if ctx ends first.
func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}
}
