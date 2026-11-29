# rociadb-core-sdk-go

A Go client for RociaDB's gRPC API: documents, graphs, files and the tenant
registry — all 23 RPCs behind one `*rociadb.Client`.

The package wraps the generated gRPC clients and handles what every caller
would otherwise rewrite: connection setup, OAuth2 client-credentials
authentication with automatic token refresh, JSON encoding and decoding of
payloads, idempotency keys, pagination, and the file-upload wire contract. You
work with ordinary Go values — a struct, a `map[string]any`, a
`json.RawMessage` — rather than protobuf messages.

It speaks the gRPC contract of **rocia-db 1.0.0**: [`proto/rocia/v1/rocia.proto`](proto/rocia/v1/rocia.proto)
is a byte-for-byte copy of the contract published for that server release in
[`rociadb-sdks`](https://github.com/RociaDB/rociadb-sdks), and
[`proto/CONTRACT`](proto/CONTRACT) names the version. An older server still
answers every call; it just leaves out what 1.0.0 added — document ids on
listings, and caller-supplied file dates.

## Installation

```bash
go get github.com/RociaDB/rociadb-core-sdk-go/v2
```

It needs **Go 1.26** or later, and nothing else: no `protoc`, no C compiler.
The only direct dependencies are `google.golang.org/grpc` and
`google.golang.org/protobuf`.

## Quick start

<!-- example: Example_quickStart -->
```go
ctx := context.Background()
client, err := rociadb.New(ctx,
	rociadb.WithHost("http://127.0.0.1:50051"),
	rociadb.WithClientCredentials("https://example.com/token", "client-id", "client-secret"),
)
if err != nil {
	log.Fatal(err)
}
defer client.Close()

// Write a document, and bind a graph node to it in the same call.
err = client.PutDocument(ctx, "tenant-1", "products", "sku-123",
	map[string]any{"sku": "sku-123", "label": "Widget"},
	rociadb.DocumentWriteOptions{
		NodeBinding: &rociadb.NodeBinding{Label: "product", Graph: "catalog"},
	})
if err != nil {
	log.Fatal(err)
}

// Read it back into any value encoding/json can decode into.
var product map[string]any
if err := client.GetDocument(ctx, "tenant-1", "products", "sku-123", &product); err != nil {
	log.Fatal(err)
}
fmt.Println("product =", product)

// Write a second node and relate the two.
err = client.PutNode(ctx, "tenant-1", "catalog", "group:grp-1",
	map[string]any{"name": "Widgets"}, rociadb.WriteOptions{})
if err != nil {
	log.Fatal(err)
}
err = client.AddEdge(ctx, "tenant-1", "catalog", rociadb.EdgeInput{
	EdgeID: "edge-1",
	From:   "product:sku-123",
	To:     "group:grp-1",
	Label:  "belongs_to",
	Value:  map[string]any{"weight": 1},
})
if err != nil {
	log.Fatal(err)
}

// Upload a file: the SHA-256 digest and the 1 MiB chunking are handled here.
err = client.UploadFile(ctx, "tenant-1", "assets", "manual.txt",
	[]byte("hello RociaDB"), rociadb.FileUploadOptions{ContentType: "text/plain"})
if err != nil {
	log.Fatal(err)
}
```

The host above is a plaintext local address for illustration; see
[transport and TLS](docs/transport.md) for what to use against a real
deployment. [`New`](https://pkg.go.dev/github.com/RociaDB/rociadb-core-sdk-go/v2#New)
dials and waits until the connection is ready, so a wrong address fails there
rather than on the first call.

A `*Client` is safe for concurrent use and meant to be built once and shared.
Call `Close` when done: it stops the background token refresh and closes the
connection.

## Conventions

### Every call has the same shape

`ctx` comes first, then `tenantID` on every tenant-scoped call, then the
names of what is addressed (collection, graph, bucket, id). Everything
optional travels in one options or input struct passed last, whose zero value
means "the defaults":

- `WriteOptions` for a write whose only tunable is its idempotency key:
  `DeleteDocument`, `PutNode`, `DeleteEdge`, `DeleteFile`.
- `DocumentWriteOptions` for `PutDocument`, which can also bind a graph node.
- `FileUploadOptions` and `FileStreamUploadOptions` for `UploadFile` and
  `UploadFileChunked`.
- `NodeInput` and `EdgeInput` carry one node or edge to write, as named fields
  rather than a run of same-typed positional arguments.

Reads that decode a payload take an `out` pointer, as `json.Unmarshal` does:
`GetDocument`, `GetNode`, and `Decode` on `Edge`, `NeighborNode` and
`DocumentPage`.

### Idempotency keys

The server deduplicates a write on `(tenant, operation, target, request id)`.
Left empty, the client generates a fresh `"<operation>:<uuid>"` key per call,
which covers its own replay of that call but not the same write issued twice
by the caller. Supply your own — and reuse it on every retry — whenever a
replay after a timeout must not write twice:

<!-- example: Example_idempotencyKeys -->
```go
ctx := context.Background()
client, err := rociadb.New(ctx)
if err != nil {
	log.Fatal(err)
}
defer client.Close()

err = client.PutDocument(ctx, "tenant-1", "products", "sku-123",
	map[string]any{"sku": "sku-123"},
	rociadb.DocumentWriteOptions{RequestID: "reindex-job-42:sku-123"})
if err != nil {
	log.Fatal(err)
}

err = client.DeleteDocument(ctx, "tenant-1", "products", "sku-124",
	rociadb.WriteOptions{RequestID: "cleanup-7:sku-124"})
if err != nil {
	log.Fatal(err)
}
```

`WriteOptions` documents the generated key of every write. Markers expire
after the server's request TTL, 24 hours by default.

### Pagination

Listings take a page size — `nil` for the default of 20, `rociadb.Limit(n)`
otherwise — and a cursor, `""` for the first page. They return a `Page[T]`
(`Items`, `NextCursor`), or a `DocumentPage` that adds `IDs` and `TotalCount`.
**An empty `NextCursor` is the only end-of-list signal**: a page can be short,
or even empty, in the middle of a listing.

<!-- example: Example_pagination -->
```go
ctx := context.Background()
client, err := rociadb.New(ctx)
if err != nil {
	log.Fatal(err)
}
defer client.Close()

cursor := ""
for {
	page, err := client.ListDocuments(ctx, "tenant-1", "products", rociadb.Limit(100), cursor)
	if err != nil {
		log.Fatal(err)
	}
	for i, document := range page.Items {
		// A server older than 1.0.0 sends no ids, so IDs may be empty.
		if len(page.IDs) == len(page.Items) {
			fmt.Printf("%s: ", page.IDs[i])
		}
		fmt.Printf("%s\n", document)
	}
	if page.NextCursor == "" {
		break
	}
	cursor = page.NextCursor
}
```

See [pagination](docs/pagination.md) for limits, cursor scoping and what
`TotalCount` costs.

### Errors

Every failure a client method returns is a `*rociadb.Error` (`Retry` wraps
it with the context error when it gives up waiting, and the download
stream's `Read` also returns `io.EOF` and, after `Close`, `fs.ErrClosed`, as
an `io.Reader` does; `errors.As` finds the `*rociadb.Error` either way). Its
`Kind` says what failed, and for a
call the server refused, `Code()`, `Reason()` and `Status()` say how. The
`Is*` predicates cover the codes worth branching on — `IsUnauthenticated`,
`IsPermissionDenied`, `IsNotFound`, `IsInvalidArgument`, `IsAlreadyExists`
and `IsAborted`:

<!-- example: ExampleIsNotFound -->
```go
ctx := context.Background()
client, err := rociadb.New(ctx)
if err != nil {
	log.Fatal(err)
}
defer client.Close()

var product map[string]any
err = client.GetDocument(ctx, "tenant-1", "products", "sku-123", &product)
switch {
case err == nil:
	fmt.Println(product)
case rociadb.IsNotFound(err):
	// "Absent" is usually a value in the caller's domain, not a failure.
	fmt.Println("no such product")
case rociadb.IsPermissionDenied(err):
	// A valid token without the scope: refreshing it will not help.
	log.Fatal(err)
default:
	log.Fatal(err)
}
```

`ABORTED` is the one status every caller must replay, reads included.
`rociadb.Retry` does it with exponential backoff and full jitter; build the
idempotency key **once, outside the operation**, so every attempt carries the
same one:

<!-- example: ExampleRetry -->
```go
ctx := context.Background()
client, err := rociadb.New(ctx)
if err != nil {
	log.Fatal(err)
}
defer client.Close()

policy := rociadb.DefaultRetryPolicy()
policy.MaxAttempts = 5
policy.BaseDelay = 50 * time.Millisecond

// The key is built once, outside the operation, so every attempt
// carries the same one and the server can recognise a replay.
opts := rociadb.WriteOptions{RequestID: "import-batch-7:node-1"}

_, err = rociadb.Retry(ctx, policy, func(ctx context.Context) (struct{}, error) {
	return struct{}{}, client.PutNode(ctx, "tenant-1", "catalog", "node-1",
		map[string]any{"ok": true}, opts)
})
if err != nil {
	log.Fatal(err)
}
```

See [errors and retries](docs/errors-and-retries.md).

### Authentication happens on its own

Auth is on by default. The credentials come from `WithClientCredentials`, or
else from `AUTH_TOKEN_URL`, `AUTH_CLIENT_ID` and `AUTH_CLIENT_SECRET`. `New`
fetches the first token; a background loop refreshes it before it expires;
**every unary call answered `UNAUTHENTICATED` refreshes the token and replays
itself exactly once**, as do `UploadFile` and the call that opens a download;
and every streaming call refreshes first when the token is about to expire.
Only `UploadFileChunked` and `UploadFileStream` are left to recover by hand,
since their source cannot be read twice. `WithoutAuth` turns all of it off for
a controlled local deployment. See [authentication](docs/authentication.md).

### Timeouts

`WithConnectTimeout` bounds the dial (10 seconds by default) and
`WithRequestTimeout` puts a per-attempt deadline on every unary call (no
default). File transfers are deliberately not covered: bound them with the
context you pass.

<!-- example: ExampleWithRequestTimeout -->
```go
ctx := context.Background()
client, err := rociadb.New(ctx,
	rociadb.WithHost("https://rociadb.internal:443"),
	rociadb.WithConnectTimeout(3*time.Second),
	rociadb.WithRequestTimeout(10*time.Second),
)
if err != nil {
	log.Fatal(err)
}
defer client.Close()

// A file transfer is bounded by its context, never by the request timeout.
ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
defer cancel()
data, err := client.DownloadFile(ctx, "tenant-1", "reports", "large-report.csv")
if err != nil {
	log.Fatal(err)
}
fmt.Println(len(data), "bytes")
```

### Logging

The client is silent unless `WithLogger` hands it a `*slog.Logger`: one debug
line per call, and a warning only for a condition the result of a call would
not reveal. It never logs a token, the client secret, the client id, the token
URL or a payload.

## Guides

[Authentication](docs/authentication.md) ·
[errors and retries](docs/errors-and-retries.md) ·
[documents](docs/documents.md) ·
[graph](docs/graph.md) ·
[files](docs/files.md) ·
[pagination](docs/pagination.md) ·
[tenancy and authorization](docs/tenancy.md) ·
[transport and TLS](docs/transport.md).

Every Go block in this README and in the guides is the body of an `Example`
function in [`example_test.go`](example_test.go), so it is compiled against the
current API by `go test`.

## Development

```bash
gofmt -l .
go vet ./...
go test -race ./...
```

[`AGENTS.md`](AGENTS.md) has the full list of checks and the contribution,
release and protobuf rules; [`CHANGELOG.md`](CHANGELOG.md) lists what each
release changed.

## Licence

Apache-2.0; see [`LICENSE`](LICENSE).
