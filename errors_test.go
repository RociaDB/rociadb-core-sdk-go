package rociadb

import (
	"errors"
	"fmt"
	"io"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestStatusErrorMessage(t *testing.T) {
	e := statusError("failed to get document", status.Error(codes.NotFound, "missing"), nil)
	want := "failed to get document: rpc error: code = NotFound desc = missing"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
	if e.Kind != KindStatus || e.Op != "failed to get document" {
		t.Fatalf("unexpected kind/op: %v %q", e.Kind, e.Op)
	}
}

func TestStatusAccessors(t *testing.T) {
	e := statusError("op", status.Error(codes.Aborted, "x"), nil)
	if c, ok := e.Code(); !ok || c != codes.Aborted {
		t.Fatalf("Code() = %v, %v", c, ok)
	}
	if e.Status() == nil || e.Status().Code() != codes.Aborted {
		t.Fatalf("Status() = %v", e.Status())
	}
	if e.Unwrap() == nil {
		t.Fatal("Unwrap() must return the status error")
	}
}

func TestNonStatusHasNoCode(t *testing.T) {
	for _, e := range []*Error{
		configError("c", nil), connectionError("c", nil), authError("c", nil),
		encodeError("x", io.EOF), decodeError("x", io.EOF), ioError("x", io.EOF),
		validationError("v"), checksumMismatch(nil, nil), sizeMismatch(1, 2),
	} {
		if c, ok := e.Code(); ok || c != codes.OK {
			t.Errorf("%v: Code() = %v, %v", e.Kind, c, ok)
		}
		if e.Status() != nil {
			t.Errorf("%v: Status() must be nil", e.Kind)
		}
		if e.Reason() != "" {
			t.Errorf("%v: Reason() must be empty", e.Kind)
		}
	}
}

func TestMessagesWithAndWithoutCause(t *testing.T) {
	if got := configError("host must not be empty", nil).Error(); got != "host must not be empty" {
		t.Fatalf("got %q", got)
	}
	cause := errors.New("bad uri")
	for name, e := range map[string]*Error{
		"config":     configError("invalid host", cause),
		"connection": connectionError("invalid host", cause),
		"auth":       authError("invalid host", cause),
	} {
		if got := e.Error(); got != "invalid host: bad uri" {
			t.Errorf("%s: got %q", name, got)
		}
		if !errors.Is(e, cause) {
			t.Errorf("%s: cause must be preserved", name)
		}
	}
}

func TestEncodeDecodeIOMessages(t *testing.T) {
	cause := errors.New("boom")
	if got := encodeError("document", cause).Error(); got != "failed to encode document: boom" {
		t.Fatalf("got %q", got)
	}
	if got := decodeError("document", cause).Error(); got != "failed to decode document: boom" {
		t.Fatalf("got %q", got)
	}
	if got := ioError("reading chunk", cause).Error(); got != "reading chunk failed: boom" {
		t.Fatalf("got %q", got)
	}
	if !errors.Is(ioError("x", io.ErrUnexpectedEOF), io.ErrUnexpectedEOF) {
		t.Fatal("io cause must be preserved")
	}
}

func TestValidationMessage(t *testing.T) {
	e := validationError("limit must be greater than zero")
	if e.Error() != "limit must be greater than zero" || e.Kind != KindValidation {
		t.Fatalf("got %q kind %v", e.Error(), e.Kind)
	}
}

func TestChecksumMismatchMessage(t *testing.T) {
	e := checksumMismatch([]byte{0x00, 0xab, 0xff}, []byte{0x01, 0x02, 0x03})
	want := "downloaded file failed SHA-256 verification: the server reported 00abff but the bytes received hash to 010203"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
	if string(e.ExpectedChecksum) != "\x00\xab\xff" || string(e.ActualChecksum) != "\x01\x02\x03" {
		t.Fatal("digests not stored")
	}
}

func TestSizeMismatchMessage(t *testing.T) {
	e := sizeMismatch(5, 3)
	want := "downloaded file is 3 bytes but the server reported 5"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
	if e.ExpectedSize != 5 || e.ActualSize != 3 {
		t.Fatal("sizes not stored")
	}
}

func TestKindString(t *testing.T) {
	want := map[Kind]string{
		KindStatus: "status", KindConfig: "config", KindConnection: "connection",
		KindAuth: "auth", KindEncode: "encode", KindDecode: "decode", KindIO: "io",
		KindValidation: "validation", KindChecksumMismatch: "checksum mismatch",
		KindSizeMismatch: "size mismatch",
	}
	for k, s := range want {
		if k.String() != s {
			t.Errorf("Kind(%d) = %q, want %q", int(k), k.String(), s)
		}
	}
}

func TestPredicates(t *testing.T) {
	preds := map[codes.Code]func(error) bool{
		codes.Unauthenticated:  IsUnauthenticated,
		codes.PermissionDenied: IsPermissionDenied,
		codes.NotFound:         IsNotFound,
		codes.InvalidArgument:  IsInvalidArgument,
		codes.AlreadyExists:    IsAlreadyExists,
		codes.Aborted:          IsAborted,
	}
	for code, pred := range preds {
		for other := range preds {
			err := statusError("op", status.Error(other, "x"), nil)
			if got := pred(err); got != (other == code) {
				t.Errorf("predicate for %v on %v = %v", code, other, got)
			}
		}
		if pred(nil) || pred(errors.New("plain")) || pred(validationError("v")) {
			t.Errorf("predicate for %v matched a non-status error", code)
		}
	}
}

func TestPredicatesThroughWrapping(t *testing.T) {
	e := statusError("op", status.Error(codes.NotFound, "x"), nil)
	wrapped := fmt.Errorf("x: %w", e)
	if !IsNotFound(wrapped) || IsAborted(wrapped) {
		t.Fatal("predicates must see through wrapping")
	}
	var target *Error
	if !errors.As(wrapped, &target) || target != e {
		t.Fatal("errors.As must find the *Error")
	}
}

func TestReasonFromTrailer(t *testing.T) {
	md := metadata.Pairs("reason", "tenant_purging", "reason", "other")
	e := statusError("op", status.Error(codes.FailedPrecondition, "x"), md)
	if e.Reason() != "tenant_purging" {
		t.Fatalf("Reason() = %q", e.Reason())
	}
}

func TestReasonEmptyWithoutTrailer(t *testing.T) {
	if r := statusError("op", status.Error(codes.NotFound, "x"), nil).Reason(); r != "" {
		t.Fatalf("Reason() without trailer = %q", r)
	}
	if r := statusError("op", status.Error(codes.NotFound, "x"), metadata.Pairs("other", "v")).Reason(); r != "" {
		t.Fatalf("Reason() without reason key = %q", r)
	}
	if r := configError("c", nil).Reason(); r != "" {
		t.Fatalf("non-status Reason() = %q", r)
	}
}

func TestStatusIsNilForACauseThatIsNotAStatus(t *testing.T) {
	e := statusError("op", errors.New("not a gRPC status"), nil)
	if e.Status() != nil {
		t.Fatalf("Status() = %v, want nil", e.Status())
	}
	if c, ok := e.Code(); ok || c != codes.OK {
		t.Fatalf("Code() = %v, %v, want OK, false", c, ok)
	}
	if IsUnauthenticated(e) {
		t.Fatal("a cause that is not a status matches no code")
	}
}
