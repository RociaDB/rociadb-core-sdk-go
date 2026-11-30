package rociadb

import (
	"encoding/hex"
	"errors"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Kind classifies an [Error].
type Kind int

const (
	// KindStatus is a gRPC call that returned a non-OK status. The status is
	// available through [Error.Status] and [Error.Code].
	KindStatus Kind = iota
	// KindConfig is a configuration mistake, detected when the client is
	// built. Nothing was sent; fix the configuration.
	KindConfig
	// KindConnection is a failure to connect while building the client
	// against a usable configuration, or a call made after Close. A
	// transport failure on a built client is a KindStatus with code
	// UNAVAILABLE instead.
	KindConnection
	// KindAuth is a failure to obtain or refresh an access token.
	KindAuth
	// KindEncode is a failure to encode a value for the wire.
	KindEncode
	// KindDecode is a failure to decode a value received from the server.
	KindDecode
	// KindIO is a failure in an I/O handle the caller supplied.
	KindIO
	// KindValidation is a client-side rule on one call's arguments.
	KindValidation
	// KindChecksumMismatch is a verified download whose bytes hash to
	// something other than the digest the server reported.
	KindChecksumMismatch
	// KindSizeMismatch is a verified download whose length differs from the
	// size the server reported.
	KindSizeMismatch
)

// String returns a short lowercase name for the kind.
func (k Kind) String() string {
	switch k {
	case KindStatus:
		return "status"
	case KindConfig:
		return "config"
	case KindConnection:
		return "connection"
	case KindAuth:
		return "auth"
	case KindEncode:
		return "encode"
	case KindDecode:
		return "decode"
	case KindIO:
		return "io"
	case KindValidation:
		return "validation"
	case KindChecksumMismatch:
		return "checksum mismatch"
	case KindSizeMismatch:
		return "size mismatch"
	default:
		return fmt.Sprintf("kind(%d)", int(k))
	}
}

// Error is the error type returned by every fallible client method. Use
// [errors.As] to reach it and switch on Kind, or use the Is* predicates to
// test for a specific gRPC code.
type Error struct {
	// Kind classifies the failure.
	Kind Kind
	// Op describes the failed operation for [KindStatus] errors, for example
	// "failed to get document".
	Op string
	// Message describes the failure for kinds that carry no status.
	Message string
	// Err is the underlying cause. For [KindStatus] it is the gRPC status
	// error.
	Err error
	// ExpectedSize is the size the server reported ([KindSizeMismatch]).
	ExpectedSize uint64
	// ActualSize is the number of bytes received ([KindSizeMismatch]).
	ActualSize uint64
	// ExpectedChecksum is the digest the server reported
	// ([KindChecksumMismatch]).
	ExpectedChecksum []byte
	// ActualChecksum is the digest of the bytes received
	// ([KindChecksumMismatch]).
	ActualChecksum []byte

	// trailer is the trailing metadata of a failed call, which carries the
	// server's "reason" value.
	trailer metadata.MD
}

// Error implements the error interface.
func (e *Error) Error() string {
	switch e.Kind {
	case KindStatus:
		return e.Op + ": " + causeText(e.Err)
	case KindEncode:
		return "failed to encode " + e.Message + ": " + causeText(e.Err)
	case KindDecode:
		return "failed to decode " + e.Message + ": " + causeText(e.Err)
	case KindIO:
		return e.Message + " failed: " + causeText(e.Err)
	case KindChecksumMismatch:
		return fmt.Sprintf("downloaded file failed SHA-256 verification: the server reported %s but the bytes received hash to %s",
			hex.EncodeToString(e.ExpectedChecksum), hex.EncodeToString(e.ActualChecksum))
	case KindSizeMismatch:
		return fmt.Sprintf("downloaded file is %d bytes but the server reported %d", e.ActualSize, e.ExpectedSize)
	default:
		if e.Err != nil {
			return e.Message + ": " + e.Err.Error()
		}
		return e.Message
	}
}

func causeText(err error) string {
	if err == nil {
		return "unknown error"
	}
	return err.Error()
}

// Unwrap returns the underlying cause, if any.
func (e *Error) Unwrap() error { return e.Err }

// Status returns the gRPC status of a [KindStatus] error, and nil for every
// other kind or when the cause is not a gRPC status.
func (e *Error) Status() *status.Status {
	if e.Kind != KindStatus || e.Err == nil {
		return nil
	}
	st, ok := status.FromError(e.Err)
	if !ok {
		return nil
	}
	return st
}

// Code returns the gRPC code and true for a [KindStatus] error, and
// codes.OK and false for every other kind.
func (e *Error) Code() (codes.Code, bool) {
	st := e.Status()
	if st == nil {
		return codes.OK, false
	}
	return st.Code(), true
}

// Reason returns the server's "reason" trailing metadata for a [KindStatus]
// error, or "" when the status carried none (always the case for a
// DEADLINE_EXCEEDED produced by the client's own request timeout) or for any
// other kind.
//
// For most errors it is the snake_case name of the gRPC code returned
// alongside it (invalid_argument, not_found, already_exists,
// permission_denied, unauthenticated, internal), so branching on Reason
// partitions errors no differently than branching on [Error.Code] or the Is*
// predicates. ABORTED carries "conflict" rather than "aborted"; the naming
// carries no extra meaning.
//
// Three codes are different: the code says what kind of refusal it is, and
// only the reason says why, which decides what to do next.
//
//	Code                  Reason                                          Replay?
//	FAILED_PRECONDITION   tenant_purging                                  no: the tenant is being erased
//	FAILED_PRECONDITION   installation_purging, installation_purged       no: the installation is being decommissioned, on every node
//	RESOURCE_EXHAUSTED    storage_quota_exceeded                          not as is: free space first
//	RESOURCE_EXHAUSTED    disk_full                                       not as is: an operator has to add space
//	UNAVAILABLE           write_timeout, storage_unavailable              yes, spaced, with the same request ID: the write may have landed
//	UNAVAILABLE           purge_marks_stale                               yes, spaced, here or on another node
func (e *Error) Reason() string {
	if e.Kind != KindStatus {
		return ""
	}
	if v := e.trailer.Get("reason"); len(v) > 0 {
		return v[0]
	}
	return ""
}

func hasCode(err error, want codes.Code) bool {
	var e *Error
	if !errors.As(err, &e) {
		return false
	}
	code, ok := e.Code()
	return ok && code == want
}

// IsUnauthenticated reports whether err is a status error with code
// UNAUTHENTICATED. Every unary call already refreshes the token and retries
// once before returning it.
func IsUnauthenticated(err error) bool { return hasCode(err, codes.Unauthenticated) }

// IsPermissionDenied reports whether err is a status error with code
// PERMISSION_DENIED. The token is valid but lacks the required scope, so
// retrying does not help.
func IsPermissionDenied(err error) bool { return hasCode(err, codes.PermissionDenied) }

// IsNotFound reports whether err is a status error with code NOT_FOUND.
func IsNotFound(err error) bool { return hasCode(err, codes.NotFound) }

// IsInvalidArgument reports whether err is a status error with code
// INVALID_ARGUMENT.
func IsInvalidArgument(err error) bool { return hasCode(err, codes.InvalidArgument) }

// IsAlreadyExists reports whether err is a status error with code
// ALREADY_EXISTS.
func IsAlreadyExists(err error) bool { return hasCode(err, codes.AlreadyExists) }

// IsAborted reports whether err is a status error with code ABORTED, the one
// code worth retrying on any call.
func IsAborted(err error) bool { return hasCode(err, codes.Aborted) }

func statusError(op string, err error, trailer metadata.MD) *Error {
	return &Error{Kind: KindStatus, Op: op, Err: err, trailer: trailer}
}

func configError(msg string, cause error) *Error {
	return &Error{Kind: KindConfig, Message: msg, Err: cause}
}

func connectionError(msg string, cause error) *Error {
	return &Error{Kind: KindConnection, Message: msg, Err: cause}
}

func authError(msg string, cause error) *Error {
	return &Error{Kind: KindAuth, Message: msg, Err: cause}
}

func encodeError(context string, cause error) *Error {
	return &Error{Kind: KindEncode, Message: context, Err: cause}
}

func decodeError(context string, cause error) *Error {
	return &Error{Kind: KindDecode, Message: context, Err: cause}
}

func ioError(context string, cause error) *Error {
	return &Error{Kind: KindIO, Message: context, Err: cause}
}

func validationError(msg string) *Error {
	return &Error{Kind: KindValidation, Message: msg}
}

func checksumMismatch(expected, actual []byte) *Error {
	return &Error{Kind: KindChecksumMismatch, ExpectedChecksum: expected, ActualChecksum: actual}
}

func sizeMismatch(expected, actual uint64) *Error {
	return &Error{Kind: KindSizeMismatch, ExpectedSize: expected, ActualSize: actual}
}
