package rociadb

import (
	"context"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"
)

// ListTenants returns one page of the tenant ids known to the deployment. A
// nil limit selects the default page size of 20; an empty cursor asks for
// the first page.
//
// The call is not scoped to a tenant: it enumerates the whole deployment.
// It is not access-controlled today: any authenticated data-plane token can
// call it, read-only and read-write alike. A PERMISSION_DENIED here means an
// admin-scoped token was presented against the data plane, as anywhere
// else. Do not treat the list as privileged information: a tenant id is a
// business partition, not a security boundary.
//
// The registry it lists is a side effect of writes. A tenant id appears only
// after one of the seven write calls (put or delete a document, put a node,
// add or delete an edge, upload or delete a file) has committed data under
// it; a tenant that has only been read from is not listed, and a write
// rejected before storage is reached registers nothing.
//
// Removal lags behind emptying a tenant: once its last document, node, edge
// and file are gone, it stays listed until the server's next garbage
// collection pass (hourly by default), so seeing it right after deleting
// everything does not mean the deletion failed. An upload still in flight
// does not count as data; the tenant (re)appears when the upload commits.
func (c *Client) ListTenants(ctx context.Context, limit *uint32, cursor string) (*Page[string], error) {
	c.logger.Debug("listing tenants", "limit", effectiveLimit(limit), "cursor", cursor)
	page, err := pageRequest(limit, cursor)
	if err != nil {
		return nil, err
	}
	resp, err := unary(c, ctx, "failed to list tenants", &pb.ListTenantsRequest{Page: page}, c.tenants.ListTenants)
	if err != nil {
		return nil, err
	}
	return &Page[string]{Items: resp.TenantIds, NextCursor: nextCursor(resp.Page)}, nil
}
