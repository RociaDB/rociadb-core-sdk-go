package rociadb_test

import (
	"context"
	"testing"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"
	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/testharness"

	rociadb "github.com/RociaDB/rociadb-core-sdk-go/v2"
)

func TestListTenantsPaginates(t *testing.T) {
	s := testharness.NewServer(t)
	seedTenants(t, s, "tenant-c", "tenant-a", "tenant-b")
	c := plainClient(t, s)

	first, err := c.ListTenants(context.Background(), rociadb.Limit(2), "")
	if err != nil {
		t.Fatalf("ListTenants: %v", err)
	}
	if !equal(first.Items, []string{"tenant-a", "tenant-b"}) || first.NextCursor == "" {
		t.Fatalf("first page = %+v", first)
	}
	second, err := c.ListTenants(context.Background(), rociadb.Limit(2), first.NextCursor)
	if err != nil {
		t.Fatalf("ListTenants: %v", err)
	}
	if !equal(second.Items, []string{"tenant-c"}) || second.NextCursor != "" {
		t.Fatalf("second page = %+v", second)
	}

	reqs := s.Requests(listTenants)
	if len(reqs) != 2 {
		t.Fatalf("recorded %d calls, want 2", len(reqs))
	}
	if p := reqs[0].Message.(*pb.ListTenantsRequest).GetPage(); p.GetLimit() != 2 || p.GetCursor() != "" {
		t.Fatalf("first page request = %v", p)
	}
	if p := reqs[1].Message.(*pb.ListTenantsRequest).GetPage(); p.GetCursor() != first.NextCursor {
		t.Fatalf("second page request = %v", p)
	}
}

func TestListTenantsDefaultsTo20(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	page, err := c.ListTenants(context.Background(), nil, "")
	if err != nil {
		t.Fatalf("ListTenants: %v", err)
	}
	if len(page.Items) != 0 || page.NextCursor != "" {
		t.Fatalf("an empty deployment lists nothing, got %+v", page)
	}
	if got := s.Requests(listTenants)[0].Message.(*pb.ListTenantsRequest).GetPage().GetLimit(); got != 20 {
		t.Fatalf("default limit = %d, want 20", got)
	}
}

func TestListTenantsRefusesAZeroLimitWithoutARoundTrip(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	_, err := c.ListTenants(context.Background(), rociadb.Limit(0), "")
	wantKind(t, err, rociadb.KindValidation)
	if n := s.CallCount(listTenants); n != 0 {
		t.Fatalf("a refused limit must send nothing, server saw %d", n)
	}
}
