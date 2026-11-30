# Tenancy and authorization

## A tenant id is a business partition, not a security boundary

**The tenant id is not derived from any caller identity.** Any authenticated
client can address any tenant. Enforcing which caller may touch which tenant
is the calling application's responsibility, not the server's: the `tenantID`
argument that leads every scoped call partitions data, it does not protect it.

## The two token scopes

- **read-only** — gets `PERMISSION_DENIED` on the seven write RPCs, and so on
  every method built on them: `PutDocument`, `DeleteDocument`, `PutNode` and
  `PutNodes`, `AddEdge` and `AddEdges`, `DeleteEdge`, the three uploads
  (`UploadFile`, `UploadFileChunked`, `UploadFileStream`) and `DeleteFile`.
  Every read — documents, graph, files, tenants — works normally, which is
  enough to build a full read-only exploration console.
- **admin** — the scope used to create and rotate `rocia-idp` service accounts
  through its own account-management API — is refused on **all 23 RPCs**,
  reads included. It has no business talking to the data plane.

So if a *read* unexpectedly returns `PERMISSION_DENIED`, this is almost always
the cause: check which client id produced the token, since the data account
and the admin account are two distinct credentials. And because a refreshed
token carries the same scope, `PERMISSION_DENIED` is never worth retrying —
see [authentication](authentication.md#unauthenticated-and-permission_denied).

## Listing tenants

`ListTenants` is the only method not scoped to a tenant: it enumerates the
whole deployment, and returns a `*Page[string]` of tenant ids under the usual
[pagination](pagination.md) rules.

<!-- example: ExampleClient_ListTenants -->
```go
ctx := context.Background()
client, err := rociadb.New(ctx)
if err != nil {
	log.Fatal(err)
}
defer client.Close()

cursor := ""
for {
	page, err := client.ListTenants(ctx, rociadb.Limit(100), cursor)
	if err != nil {
		log.Fatal(err)
	}
	for _, tenantID := range page.Items {
		fmt.Println("tenant =", tenantID)
	}
	if page.NextCursor == "" {
		break
	}
	cursor = page.NextCursor
}
```

Any authenticated data-plane token can call it — read-only and read-write
alike. A `PERMISSION_DENIED` here is not a narrower scope: it is an
admin-scoped token presented against the data plane, as anywhere else. Do not
treat the list as privileged information.

### The registry is a side effect of writes

**A tenant id appears here only after one of the seven write calls has
committed data under it**, never before. A tenant that has only ever been read
from does not show up: there is nothing to list for it. Registration also
follows the write rather than preceding it, so a call rejected before storage
is reached — a missing required field, an oversized identifier, any other
`INVALID_ARGUMENT` — registers nothing.

### Removal lags behind emptying a tenant

Once a tenant's last document, node, edge and file are gone, it does **not**
drop out of this listing at once. A background garbage-collection pass has to
run first, and it sweeps the registry only on an interval — `gc.interval_secs`,
one hour by default, or sooner if an operator triggers one. A caller that
deletes everything for a tenant and immediately lists tenants should expect to
still see it until the next pass; that is not a sign the deletion failed.

An upload still in flight does not count as data either: it is invisible to
`StatFile`, `ListFiles` and the downloads until it commits, at which point the
tenant it belongs to (re)appears here through that same commit.
