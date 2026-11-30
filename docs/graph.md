# Graph

Nodes and edges live under a `(tenantID, graph)` pair. A graph has no
independent existence in the server's data model: it comes into being the
moment its first node is written, and disappears when its last one is removed.

## Nodes

<!-- example: ExampleClient_PutNode -->
```go
ctx := context.Background()
client, err := rociadb.New(ctx)
if err != nil {
	log.Fatal(err)
}
defer client.Close()

err = client.PutNode(ctx, "tenant-1", "catalog", "product:sku-1",
	map[string]any{"sku": "sku-1"}, rociadb.WriteOptions{})
if err != nil {
	log.Fatal(err)
}

// Decodes into any value; a map[string]any or a json.RawMessage when the
// shape is not known up front.
var node map[string]any
if err := client.GetNode(ctx, "tenant-1", "catalog", "product:sku-1", &node); err != nil {
	log.Fatal(err)
}
fmt.Println(node)

// A batch, with bounded concurrency and one idempotency key per item.
err = client.PutNodes(ctx, "tenant-1", "catalog", []rociadb.NodeInput{
	{NodeID: "product:sku-2", Value: map[string]any{"sku": "sku-2"}},
	{NodeID: "product:sku-3", Value: map[string]any{"sku": "sku-3"}, RequestID: "import-42:sku-3"},
})
if err != nil {
	log.Fatal(err)
}
```

A node id is the **complete** id (`"product:sku-1"`), not a `(label, id)` pair
for the client to reassemble: `label:id` is a usage convention that the server
does not enforce and the client does not recompose. An unknown node id on
`GetNode` is `NOT_FOUND`.

Like a document write, `PutNode` replaces the node's properties outright
rather than merging them. The server requires the payload to be a JSON
**object** — never a scalar or an array. When `WriteOptions.RequestID` is
empty the generated key is `"put_node:<uuid>"`.

## Edges

<!-- example: ExampleClient_GetEdge -->
```go
ctx := context.Background()
client, err := rociadb.New(ctx)
if err != nil {
	log.Fatal(err)
}
defer client.Close()

err = client.AddEdge(ctx, "tenant-1", "catalog", rociadb.EdgeInput{
	EdgeID: "edge-1",
	From:   "product:sku-1",
	To:     "group:grp-1",
	Label:  "belongs_to",
	Value:  map[string]any{"weight": 1},
})
if err != nil {
	log.Fatal(err)
}

edge, err := client.GetEdge(ctx, "tenant-1", "catalog", "edge-1")
if err != nil {
	log.Fatal(err)
}
var props struct {
	Weight int `json:"weight"`
}
if err := edge.Decode(&props); err != nil {
	log.Fatal(err)
}
fmt.Printf("%s -[%s]-> %s (%d)\n", edge.From, edge.Label, edge.To, props.Weight)

// An Edge carries exactly what an EdgeInput does, in the same
// orientation, so an edge read back feeds straight into a write.
err = client.AddEdge(ctx, "tenant-1", "catalog", rociadb.EdgeInput{
	EdgeID: edge.EdgeID,
	From:   edge.From,
	To:     edge.To,
	Label:  edge.Label,
	Value:  map[string]any{"weight": props.Weight + 1},
})
if err != nil {
	log.Fatal(err)
}

err = client.DeleteEdge(ctx, "tenant-1", "catalog", "edge-1", rociadb.WriteOptions{})
if err != nil {
	log.Fatal(err)
}
```

`EdgeInput` names `From` and `To` as fields rather than taking them
positionally for a reason: they are both strings, and a transposed pair
persists the edge in the reverse direction with no error whenever both
endpoint nodes exist. `EdgeID` is raw — do not prefix it with `Label`. When
`EdgeInput.RequestID` is empty the generated key is `"add_edge:<uuid>"`, and
`DeleteEdge` generates `"delete_edge:<uuid>"`.

`GetEdge` is the only read that returns an edge's **properties**:
`NeighborsOut` and `NeighborsIn` name the neighbour and the edge id only, so
the JSON carried on a relation — a weight, a status, a date — has no other way
back. The properties come back in the shape they were written in, not as the
bytes originally sent: the server normalises JSON on write (object keys
sorted, whitespace stripped). `Edge.EdgeID` is echoed from the argument the
read was made with; the server does not repeat it. Unlike `GetNode`, this read
is not served from a server-side cache: every call reaches storage.

An unknown edge id is `NOT_FOUND`. An edge id is scoped to one
`(tenantID, graph)` pair: the same id under another graph, or for another
tenant, is a different edge and therefore absent.

`DeleteEdge` is **idempotent**: deleting an edge that is not there succeeds
and touches nothing, so a wrong edge id is not reported either. Read the edge
first — with `GetEdge`, `NeighborsOut` or `NeighborsIn` — when you need to
know whether it existed.

### Endpoints must exist

`AddEdge` and `AddEdges` fail with `NOT_FOUND` if `From` or `To` does not
already exist as a node in the graph. Create both endpoint nodes first.

### A `(from, label, to)` triplet names at most one edge

The adjacency index is keyed by the triplet and does **not** carry the edge
id. So:

- adding a *second* edge over a triplet another edge already holds fails with
  `ALREADY_EXISTS` (`rociadb.IsAlreadyExists`). The same arguments fail the
  same way every time: use a different `Label` or `To`, or update the edge
  that already holds the triplet.
- reusing the **same** `EdgeID` over its own triplet is allowed and replaces
  that edge's properties — which is what makes replaying a successful
  `AddEdge` harmless.
- a known `EdgeID` may also change endpoints or label: its former adjacency is
  retracted in the same transaction.

<!-- example: ExampleIsAlreadyExists -->
```go
ctx := context.Background()
client, err := rociadb.New(ctx)
if err != nil {
	log.Fatal(err)
}
defer client.Close()

err = client.AddEdge(ctx, "tenant-1", "catalog", rociadb.EdgeInput{
	EdgeID: "edge-2",
	From:   "product:sku-1",
	To:     "group:grp-1",
	Label:  "belongs_to",
})
switch {
case err == nil:
	fmt.Println("added")
case rociadb.IsAlreadyExists(err):
	// Another edge already holds (product:sku-1, belongs_to,
	// group:grp-1); the same arguments fail the same way every time.
	fmt.Println("these two nodes are already related by belongs_to")
case rociadb.IsNotFound(err):
	// One of the endpoint nodes does not exist yet.
	fmt.Println("create both nodes first")
default:
	log.Fatal(err)
}
```

## Batches

`PutNodes` takes a `[]NodeInput` and `AddEdges` a `[]EdgeInput`, and each
keeps at most **10 calls in flight at once**. Every value is encoded before
the first call is made, so an unencodable item is a `KindEncode` error and
nothing is sent.

Items are consumed in the order given, and duplicate ids are **not** merged:
both are sent. Items with different ids run concurrently, but items sharing an
id are dispatched strictly one after another — the next call for that id is
not sent until the previous one's response is back. That makes last item wins
genuinely true for a duplicate id, rather than a race between two in-flight
calls whose completion order the network decides.

**Neither batch is atomic, and each stops at the first error.** The remaining
calls are cancelled, the first error is returned, and it does not say which
items had already succeeded. To resume, replay the same items with the same
`RequestID` values used the first time: the server deduplicates on
`(tenant, operation, target, request id)`, so writes already applied are
recognised and skipped, and only the ones that never landed happen. The
target — the node id or the edge id — is part of that key, so two different
items are never confused even if they shared a request ID.

An item with an empty `RequestID` gets a fresh generated key, which is exactly
what a replay cannot deduplicate. Set it on any batch that might have to be
replayed.

## Neighbours

`NeighborsOut` and `NeighborsIn` return one `*Page[*Neighbor]`, each
`Neighbor` carrying a node id and an edge id and nothing else:

<!-- example: ExampleClient_NeighborsOut -->
```go
ctx := context.Background()
client, err := rociadb.New(ctx)
if err != nil {
	log.Fatal(err)
}
defer client.Close()

page, err := client.NeighborsOut(ctx, "tenant-1", "catalog", "product:sku-1", "belongs_to",
	rociadb.Limit(50), "")
if err != nil {
	log.Fatal(err)
}
for _, neighbor := range page.Items {
	fmt.Println("edge", neighbor.GetEdgeId(), "-> node", neighbor.GetNodeId())
}
fmt.Println("next cursor:", page.NextCursor)
```

A cursor returned here is scoped to the exact
`(tenant, graph, node, label, direction)` it was issued for — direction
meaning `NeighborsOut` versus `NeighborsIn`, which walk two distinct indexes
and never accept each other's cursor. Passing it back after changing the node,
the label or the direction is rejected with `INVALID_ARGUMENT` rather than
silently served against the new combination: start again from the first page,
with an empty cursor.

### Neighbours with their node payloads

Two shapes, and the paged one is the one to reach for by default.

**`NeighborNodesOut` and `NeighborNodesIn`** take the same arguments as
`NeighborsOut` and `NeighborsIn` and return a `*Page[NeighborNode]`: exactly
one neighbour listing for the page asked for, then one `GetNode` per neighbour
*on that page* (at most 10 in flight, order preserved). The work is bounded by
the limit rather than by the node's degree, and `NextCursor` drives the next
page with the same scoping rules as above. `NeighborNode.Value` is the
neighbour's raw JSON; `NeighborNode.Decode` decodes it.

<!-- example: ExampleClient_NeighborNodesOut -->
```go
ctx := context.Background()
client, err := rociadb.New(ctx)
if err != nil {
	log.Fatal(err)
}
defer client.Close()

cursor := ""
for {
	page, err := client.NeighborNodesOut(ctx, "tenant-1", "catalog", "product:sku-1", "belongs_to",
		rociadb.Limit(50), cursor)
	if err != nil {
		log.Fatal(err)
	}
	for _, neighbor := range page.Items {
		fmt.Printf("%s via %s = %s\n", neighbor.NodeID, neighbor.EdgeID, neighbor.Value)
	}
	if page.NextCursor == "" {
		break
	}
	cursor = page.NextCursor
}
```

**`GetOutgoingNeighborNodes` and `GetIncomingNeighborNodes`** are the
all-pages variants: no limit, no cursor, and a `[]NeighborNode`. They are
**unbounded by design** — they walk every page of neighbours (50 per page, not
tunable) and issue one `GetNode` per neighbour, collecting the lot in memory,
so cost and memory scale with the node's degree and nothing caps either. Use
them only when "all of them" is genuinely what you mean and the degree is
known to be small.

Pagination inside them stops only when the next cursor comes back empty —
never merely because a page was short or empty, which the server can produce
in the middle of a listing (a stale index entry pointing at a deleted node,
for example). As a safety net they also stop if a cursor repeats **any**
cursor already used in the same pass, which catches a cycle of any length.

Either shape fails the whole page with `NOT_FOUND` if a neighbour's node is
deleted between the two calls, since the page is loaded as a unit.

## Listing graphs and nodes

<!-- example: ExampleClient_ListNodes -->
```go
ctx := context.Background()
client, err := rociadb.New(ctx)
if err != nil {
	log.Fatal(err)
}
defer client.Close()

graphs, err := client.ListGraphs(ctx, "tenant-1", nil, "")
if err != nil {
	log.Fatal(err)
}
nodes, err := client.ListNodes(ctx, "tenant-1", "catalog", rociadb.Limit(100), "")
if err != nil {
	log.Fatal(err)
}
fmt.Println(len(graphs.Items), "graphs,", len(nodes.Items), "nodes on this page")
```

`ListGraphs` lists the names of graphs holding at least one node.

`ListNodes` against an unknown graph — or one belonging to another tenant —
returns an empty page and no cursor, never an error. Because a graph has no
separate record, "this graph does not exist" and "this graph exists but is
empty" are the same observable state from here. A caller that needs to tell
them apart checks the name against `ListGraphs`, or writes a node to it.
