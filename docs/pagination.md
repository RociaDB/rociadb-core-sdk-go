# Pagination

Every paginated read takes a page size and a cursor as its last two
arguments: `limit *uint32` (`nil` for the default, `rociadb.Limit(n)` for an
explicit one) and `cursor string` (`""` for the first page).

| Returns | Fields | Methods |
| ------- | ------ | ------- |
| `*DocumentPage` | `Items`, `IDs`, `NextCursor`, `TotalCount` | `ListDocuments`, `SearchDocuments`, `QueryDocuments` |
| `*Page[T]` | `Items`, `NextCursor` | `ListCollections`, `ListGraphs`, `ListNodes`, `NeighborsOut`, `NeighborsIn`, `NeighborNodesOut`, `NeighborNodesIn`, `ListBuckets`, `ListFiles`, `ListTenants` |

## The loop

<!-- example: ExamplePage -->
```go
ctx := context.Background()
client, err := rociadb.New(ctx)
if err != nil {
	log.Fatal(err)
}
defer client.Close()

cursor := ""
seen := 0
for {
	page, err := client.ListFiles(ctx, "tenant-1", "assets", rociadb.Limit(100), cursor)
	if err != nil {
		log.Fatal(err)
	}
	seen += len(page.Items)
	for _, fileID := range page.Items {
		fmt.Println(fileID)
	}
	// The only correct stop condition: not an empty page, not a page
	// shorter than the limit.
	if page.NextCursor == "" {
		break
	}
	cursor = page.NextCursor
}
fmt.Println(seen, "files")
```

## Limits

- **A limit of zero is refused by the client, immediately**, with a
  `KindValidation` error (`page limit must be greater than zero`) and no round
  trip to the server.
- **The server enforces its own ceiling**, `limits.max_page_size`, **200 by
  default but configurable per deployment**. The client does not duplicate
  it: any limit of one or more is sent unchanged, and the server rejects one
  above its ceiling with `INVALID_ARGUMENT`.
- **A nil limit sends 20.** That is the client's default, not the server's,
  which is 50. The wire field is optional, so leaving it out would make the
  server apply its own; the client always sends an explicit limit instead, so
  the page size you get never depends on the server's configuration.

## An empty `NextCursor` is the only end-of-list signal

**A page can be short, or even empty, in the middle of a listing** — an index
entry surviving a document or node that was since deleted, for example — while
still carrying a cursor. Do not stop because a page had few or no items; stop
only when `NextCursor` comes back empty.

One consequence in the other direction: when the total is an exact multiple of
the limit, the last full page still carries a cursor, and the next call
returns an empty page with none. That is expected — the server cannot know it
just handed out the last item.

Cursors are **opaque**: never build or parse one, only pass back what the
server gave you, and do not keep one beyond the pagination pass it belongs
to.

### Cursors are scoped

A cursor belongs to the exact call that issued it. The neighbour listings make
this sharpest: a cursor from `NeighborsOut` is scoped to
`(tenant, graph, node, label, direction)`, and `NeighborsIn` walks a distinct
index that never accepts it. Passing a cursor back after changing any of those
is rejected with `INVALID_ARGUMENT` rather than silently served against the
new combination — start again with an empty cursor. The same holds for
`NeighborNodesOut` and `NeighborNodesIn`, which issue and take exactly those
cursors. See [graph](graph.md).

## `TotalCount`

On a `DocumentPage`, `TotalCount` is the number of documents matching the
request **before** pagination. It describes the same instant as `Items` —
both come from a single state of the store — but nothing is promised from one
call to the next.

What it costs differs sharply between the three methods that report it: free
on `ListDocuments`, an index count on `SearchDocuments`, and proportional to
the whole candidate set on `QueryDocuments`. The details are in
[documents](documents.md#what-totalcount-costs).

For collections, the count on each `CollectionInfo` that `ListCollections`
returns is a maintained counter, free to read whatever the collection's size.
The other listings report no total at all.

## Loading every page at once

The client does this itself in exactly two places, `GetOutgoingNeighborNodes`
and `GetIncomingNeighborNodes`, which are documented as unbounded for that
reason. Everywhere else the loop is yours, so you decide how much to hold in
memory. See [graph](graph.md#neighbours-with-their-node-payloads) for the
bounded alternative.
