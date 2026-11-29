package rociadb

import (
	"errors"
	"strings"
	"testing"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"
)

func TestPageRequestDefaultsTo20(t *testing.T) {
	req, err := pageRequest(nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if req.Limit == nil || *req.Limit != 20 {
		t.Fatalf("limit = %v, want 20", req.Limit)
	}
}

func TestPageRequestRefusesZero(t *testing.T) {
	_, err := pageRequest(Limit(0), "")
	var e *Error
	if !errors.As(err, &e) || e.Kind != KindValidation {
		t.Fatalf("err = %v, want validation error", err)
	}
	if !strings.Contains(e.Message, "page limit must be greater than zero") {
		t.Fatalf("message = %q", e.Message)
	}
}

func TestPageRequestKeepsExplicitLimit(t *testing.T) {
	req, err := pageRequest(Limit(50), "cursor-x")
	if err != nil {
		t.Fatal(err)
	}
	if *req.Limit != 50 || req.Cursor != "cursor-x" {
		t.Fatalf("got limit=%d cursor=%q", *req.Limit, req.Cursor)
	}
}

func TestEmptyCursorOmitted(t *testing.T) {
	req, err := pageRequest(nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if req.Cursor != "" {
		t.Fatalf("cursor = %q, want empty", req.Cursor)
	}
	if got := nextCursor(&pb.PageResponse{}); got != "" {
		t.Fatalf("nextCursor = %q", got)
	}
	if got := nextCursor(nil); got != "" {
		t.Fatalf("nextCursor(nil) = %q", got)
	}
	if got := nextCursor(&pb.PageResponse{NextCursor: "n"}); got != "n" {
		t.Fatalf("nextCursor = %q", got)
	}
}

func TestNonEmpty(t *testing.T) {
	if err := nonEmpty("tenant_id", "t"); err != nil {
		t.Fatal(err)
	}
	err := nonEmpty("tenant_id", "")
	var e *Error
	if !errors.As(err, &e) || e.Kind != KindValidation {
		t.Fatalf("err = %v, want validation error", err)
	}
	if !strings.Contains(e.Message, "tenant_id") {
		t.Fatalf("message %q does not name the argument", e.Message)
	}
}
