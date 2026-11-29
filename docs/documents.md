# Documents

Seven methods on `*Client`: `PutDocument`, `GetDocument`, `DeleteDocument`,
`ListDocuments`, `SearchDocuments`, `QueryDocuments` and `ListCollections`.
Every one takes `ctx`, then `tenantID`, then (except `ListCollections`) the
collection.

## Writing and reading one document

<!-- example: ExampleClient_PutDocument -->
```go
ctx := context.Background()
client, err := rociadb.New(ctx)
if err != nil {
	log.Fatal(err)
}
defer client.Close()

type Product struct {
	SKU   string `json:"sku"`
	Label string `json:"label"`
}

product := Product{SKU: "sku-123", Label: "Widget"}
err = client.PutDocument(ctx, "tenant-1", "products", "sku-123", product,
	rociadb.DocumentWriteOptions{})
if err != nil {
	log.Fatal(err)
}

// Decodes straight into the value given; a map[string]any works too.
var stored Product
if err := client.GetDocument(ctx, "tenant-1", "products", "sku-123", &stored); err != nil {
	log.Fatal(err)
}
fmt.Println(stored.SKU, "/", stored.Label)

err = client.DeleteDocument(ctx, "tenant-1", "products", "sku-123", rociadb.WriteOptions{})
if err != nil {
	log.Fatal(err)
}
```

A value is encoded with `encoding/json`, so struct tags, `json.Marshaler` and
`map[string]any` all work as they do with `json.Marshal`. A value that cannot
be encoded is a `KindEncode` error, reported before anything is sent.
`GetDocument` decodes into `out`, which must be a non-nil pointer: anything
else is a `KindDecode` error, also reported before anything is sent, and so is
a document that does not fit `out` (which may then be partly filled).

`PutDocument` is a **complete replacement, not a partial merge**: the value
becomes the document's entire body. Writing an object that leaves out fields
the current version has deletes them, the way writing a shorter file over a
longer one truncates what followed. The server has no merge or patch
operation: read the document with `GetDocument`, change the decoded value, and
write the complete result back.

`DeleteDocument` is **idempotent**: deleting an id that does not exist
succeeds rather than returning `NOT_FOUND`, and so do `DeleteEdge` and
`DeleteFile`. No deletion in this API reports a missing target, so a caller
who got the collection or the id wrong is not told so. Read the document
first when you need to know whether it was there.

An unknown id on `GetDocument` is `NOT_FOUND` (`rociadb.IsNotFound`) — see
[errors and retries](errors-and-retries.md).

## Binding a graph node to a document

`DocumentWriteOptions.NodeBinding` makes the same call also upsert the graph
node `"{Label}:{documentID}"` in the binding's graph, carrying
`{"collection": .., "id": ..}` as its properties, so the document can be
reached by graph traversal:

<!-- example: ExampleClient_PutDocument_nodeBinding -->
```go
ctx := context.Background()
client, err := rociadb.New(ctx)
if err != nil {
	log.Fatal(err)
}
defer client.Close()

err = client.PutDocument(ctx, "tenant-1", "products", "sku-123",
	map[string]any{"sku": "sku-123", "label": "Widget"},
	rociadb.DocumentWriteOptions{
		RequestID:   "reindex-job-42:sku-123",
		NodeBinding: &rociadb.NodeBinding{Label: "product", Graph: "catalog"},
	})
if err != nil {
	log.Fatal(err)
}
// The node written above is "product:sku-123" in the "catalog" graph.
```

`NodeBinding` carries `Label` and `Graph` as one value, so a binding with one
and not the other cannot be expressed by leaving an argument out, and the
two same-typed strings are named rather than positional.

**The second write is not atomic with the first.** The document is written
first and the node second, so a failed node write leaves the document in place
without its binding. Both writes deliberately share one request ID — the
server's deduplication scope includes the operation, so the `PutDoc` and
`PutNode` markers cannot collide — which makes replaying the whole call safe.
Callers that need both or neither either retry, or treat a document without
its expected node as needing repair.

When `RequestID` is empty the generated key is
`"put_document:{collection}:<uuid>"`; `DeleteDocument` generates
`"delete_document:{collection}:<uuid>"`.

## Listing, searching and querying

Three reads return a `*DocumentPage` and follow the shared rules in
[pagination](pagination.md). Its `Items` are the documents as raw JSON
(`json.RawMessage`), decoded one at a time with `Decode(i, &v)` or all at once
with `DecodeAll(&slice)`.

<!-- example: ExampleClient_QueryDocuments -->
```go
ctx := context.Background()
client, err := rociadb.New(ctx)
if err != nil {
	log.Fatal(err)
}
defer client.Close()

// Every document in a collection.
listed, err := client.ListDocuments(ctx, "tenant-1", "products", rociadb.Limit(50), "")
if err != nil {
	log.Fatal(err)
}
fmt.Println(len(listed.Items), "of", listed.TotalCount)

// Exact match on one indexed field.
matched, err := client.SearchDocuments(ctx, "tenant-1", "products", "sku", "sku-123", nil, "")
if err != nil {
	log.Fatal(err)
}
fmt.Println(len(matched.Items), "match")

// Several filters, combined with AND, plus sorting.
filters := []rociadb.QueryFilter{
	{Field: "status", Operator: rociadb.QueryEq, Values: []any{"active"}},
	{Field: "tier", Operator: rociadb.QueryIn, Values: []any{"gold", "silver"}},
}
sort := []rociadb.QuerySort{{Field: "label", Direction: rociadb.SortAsc}}
queried, err := client.QueryDocuments(ctx, "tenant-1", "products", filters, sort, rociadb.Limit(50), "")
if err != nil {
	log.Fatal(err)
}
fmt.Println(len(queried.Items), "of", queried.TotalCount)
```

`QueryEq`, `QueryIn` and `QueryContains` are the operators; `SortAsc` and
`SortDesc` the directions. How many values an operator expects is the
server's contract, not the client's: `QueryEq` and `QueryContains` take one,
`QueryIn` takes the set to match. Each value is encoded with `encoding/json`.
Filters combine with logical **AND**, the sort list applies in order, and
results are always tie-broken by document id, so the ordering is total and
stable across pages.

### Which document is which: `IDs`

A document's id lives in its key, not in its body, so `IDs[i]` is the id
`Items[i]` is stored under — the only way to learn it for a document whose
JSON does not repeat it, or whose own `id` field names something else. The
order is the page's, which for `QueryDocuments` is the sort order. A server
older than rocia-db 1.0.0 does not send ids, and `IDs` is then empty; from
1.0.0 on it always has the length of `Items`, and any other length is refused
with a `KindDecode` error rather than handed over as a list that would pair
documents with the wrong ids.

<!-- example: ExampleDocumentPage_DecodeAll -->
```go
ctx := context.Background()
client, err := rociadb.New(ctx)
if err != nil {
	log.Fatal(err)
}
defer client.Close()

page, err := client.ListDocuments(ctx, "tenant-1", "products", nil, "")
if err != nil {
	log.Fatal(err)
}
var products []struct {
	Label string `json:"label"`
}
if err := page.DecodeAll(&products); err != nil {
	log.Fatal(err)
}
// IDs[i] is the id Items[i] is stored under; empty from a server older
// than rocia-db 1.0.0.
for i, id := range page.IDs {
	fmt.Println(id, products[i].Label)
}
```

`DecodeAll` replaces the slice with one element per document, in page order.
It stops at the first document that does not fit, names its zero-based
position on the page in the error, and leaves the slice untouched.

### What `TotalCount` costs

It is the number of documents matching the request before pagination, and it
is not equally cheap on the three methods, because the server computes it
differently for each:

| Method | Cost |
| ------ | ---- |
| `ListDocuments` (`ListDoc`) | **free** — a running per-collection counter, updated on every write |
| `SearchDocuments` (`FindByField`) | a count over the matching field-index entries |
| `QueryDocuments` (`QueryDoc`) | **expensive** — the server only knows the total once it has filtered the *complete* candidate set, on every single call |

Never call `QueryDocuments` in a loop just to get a number; fetch it once and
cache it if the same query is issued repeatedly. Prefer `ListDocuments` when
there is nothing to filter.

## Listing collections

`ListCollections` returns a `*Page[*CollectionInfo]`, and each entry's count
is that maintained counter — free to read whatever the collection's size,
which makes this the natural starting point for a dashboard:

<!-- example: ExampleClient_ListCollections -->
```go
ctx := context.Background()
client, err := rociadb.New(ctx)
if err != nil {
	log.Fatal(err)
}
defer client.Close()

collections, err := client.ListCollections(ctx, "tenant-1", rociadb.Limit(50), "")
if err != nil {
	log.Fatal(err)
}
for _, info := range collections.Items {
	fmt.Println(info.GetCollection(), "holds", info.GetCount(), "documents")
}
```

Only collections holding at least one document are listed.

## Server-side rules

These are enforced by the server and, except where noted, not re-checked by
the client, so they surface as `INVALID_ARGUMENT` or `NOT_FOUND` from the call
itself.

| Rule | Detail |
| ---- | ------ |
| Identifier length (all RPCs) | Every field that becomes a storage-key segment — tenant id, collection, document id, field, graph, node id, edge id, from, to, label, bucket, file id, request id — is rejected beyond **256 UTF-8 bytes** with `INVALID_ARGUMENT`, naming the field and the limit. Length counts bytes as sent, not characters, so a multi-byte identifier is capped sooner than its character count suggests. |
| JSON payload size | The encoded payload of `PutDocument`, `PutNode` and `AddEdge` must not exceed the server's `limits.max_doc_bytes`, **2 MiB by default**. Larger payloads are `INVALID_ARGUMENT`. |
| `SearchDocuments` value | Must encode to a JSON **scalar** — a string, number, bool or null. An object or array is `INVALID_ARGUMENT`. |
| `QueryContains` | A case-insensitive substring match, but a term shorter than **3 characters is not indexable**. A query in which *no* filter is indexable is refused with `INVALID_ARGUMENT` rather than served from a full scan: pair a short term with a `QueryEq` or `QueryIn` filter on another field. |
| Page limits | A limit of zero is refused by the client with a `KindValidation` error; the server's own ceiling (`limits.max_page_size`, 200 by default) is its to enforce. See [pagination](pagination.md). |
| Message size | A page of documents arrives as one gRPC message, which the client decodes up to 4 MiB unless `WithMaxDecodingMessageSize` says otherwise; a larger one fails with `RESOURCE_EXHAUSTED`. Lower the limit, or raise the ceiling, when documents are large. |

The graph-side rules — node payloads having to be JSON objects, edge endpoints
having to exist, and the `(from, label, to)` uniqueness rule — are in
[graph](graph.md).
