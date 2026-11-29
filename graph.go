package rociadb

import (
	"context"
	"encoding/json"
	"sync"

	"google.golang.org/grpc/status"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"
)

// batchConcurrency is the number of calls a batch write, or the fan-out that
// loads neighbour payloads, keeps in flight at once.
const batchConcurrency = 10

// neighborPageSize is the page size [Client.GetOutgoingNeighborNodes] and
// [Client.GetIncomingNeighborNodes] request while walking every page of
// neighbours.
//
// It is not caller-tunable: those two methods load the complete neighbour
// list, so the page size only trades the number of round trips against the
// size of each response and never changes the result. 50 sits between the
// SDK's own default page size (20, tuned for a single interactive page) and
// the server's default maximum page size (200), which a deployment may
// lower.
const neighborPageSize uint32 = 50

// NeighborNode is a graph neighbour together with its node payload.
type NeighborNode struct {
	// EdgeID is the id of the edge that reaches the node.
	EdgeID string
	// NodeID is the id of the neighbouring node.
	NodeID string
	// Value is the raw JSON of the neighbouring node's own properties;
	// decode it with [NeighborNode.Decode].
	Value json.RawMessage
}

// Decode unmarshals the node's properties into v, which must be a non-nil
// pointer. Anything else, or a payload that does not fit v, is a
// [KindDecode] error.
func (n *NeighborNode) Decode(v any) error {
	return decodeRaw("neighbor node json", n.Value, v)
}

// Edge is one graph edge, endpoints and label included, as [Client.GetEdge]
// returns it.
//
// Its fields are exactly what an [EdgeInput] carries, in the same
// orientation, so an edge read back can be fed straight into
// [Client.AddEdge]: Value carries the edge's own properties, never the
// envelope the server stores them in.
//
// EdgeID is echoed from the argument the read was made with, because the
// server does not repeat it in the response; From, To, Label and Value come
// from the server.
type Edge struct {
	// EdgeID is the id of the edge, echoed from the argument the read was
	// made with.
	EdgeID string
	// From is the id of the node the edge starts from.
	From string
	// To is the id of the node the edge points to.
	To string
	// Label is the type of relation the edge carries.
	Label string
	// Value is the raw JSON of the edge's own properties. Their JSON form
	// is normalised on write (object keys sorted, whitespace removed), so
	// what comes back is the JSON that was stored, not the original bytes.
	// Decode it with [Edge.Decode].
	Value json.RawMessage
}

// Decode unmarshals the edge's properties into v, which must be a non-nil
// pointer. Anything else, or a payload that does not fit v, is a
// [KindDecode] error.
func (e *Edge) Decode(v any) error {
	return decodeRaw("edge json", e.Value, v)
}

// decodeRaw unmarshals raw into v, after checking that v is a usable target.
func decodeRaw(what string, raw []byte, v any) error {
	if err := checkTarget(v); err != nil {
		return decodeError(what, err)
	}
	if err := json.Unmarshal(raw, v); err != nil {
		return decodeError(what, err)
	}
	return nil
}

// NodeInput is one node to upsert with [Client.PutNodes].
//
// NodeID is the complete node id (for example "product:sku-1"), not a
// (label, id) pair for the SDK to reassemble: "label:id" remains a usage
// convention, not something the server enforces or the SDK recomposes.
type NodeInput struct {
	// NodeID is the complete id of the node to upsert, for example
	// "product:sku-1".
	NodeID string
	// Value holds the properties to store on the node, encoded with
	// encoding/json. The server requires a JSON object, never a scalar or
	// an array.
	Value any
	// RequestID is the idempotency key for this item's PutNode call. Empty
	// lets the SDK generate "put_node:<uuid>", the same default
	// [Client.PutNode] applies to a single write (see [WriteOptions]).
	// Provide it, and reuse the same value on a retry, so a batch replayed
	// after a timeout resumes safely: the server deduplicates on (tenant,
	// operation, target, request id), so a repeated key is recognised as
	// the same write rather than a new one.
	RequestID string
}

// EdgeInput is one edge to upsert with [Client.AddEdge] or
// [Client.AddEdges].
//
// EdgeID is raw and must not be prefixed with Label. From and To are named
// fields rather than positional arguments for a reason: they are same-typed,
// and a transposed pair persists the edge in the reverse direction with no
// error whenever both endpoint nodes exist.
type EdgeInput struct {
	// EdgeID is the id of the edge to upsert. Raw: do not prefix it with
	// Label.
	EdgeID string
	// From is the id of the node the edge starts from. It must already
	// exist, or the write fails with NOT_FOUND.
	From string
	// To is the id of the node the edge points to. It must already exist,
	// or the write fails with NOT_FOUND.
	To string
	// Label is the type of relation the edge carries. A (From, Label, To)
	// triplet names at most one edge: a second edge over a triplet another
	// edge already holds fails with ALREADY_EXISTS, while reusing the same
	// EdgeID over its own triplet replaces the edge's properties.
	Label string
	// Value holds the properties to store on the edge, encoded with
	// encoding/json.
	Value any
	// RequestID is the idempotency key for this item's AddEdge call. Empty
	// lets the SDK generate "add_edge:<uuid>". See [NodeInput.RequestID]
	// for why reusing it on a retry matters.
	RequestID string
}

// buildPutNodeRequest encodes one [NodeInput] into its wire request,
// generating the idempotency key when none was given. It is shared by the
// single and the batch write so the key's prefix never depends on which path
// produced the call.
func buildPutNodeRequest(tenantID, graph string, node NodeInput) (*pb.PutNodeRequest, error) {
	body, err := json.Marshal(node.Value)
	if err != nil {
		return nil, encodeError("node json", err)
	}
	return &pb.PutNodeRequest{
		TenantId:  tenantID,
		Graph:     graph,
		NodeId:    node.NodeID,
		Json:      body,
		RequestId: requestKey(node.RequestID, "put_node:"),
	}, nil
}

// buildAddEdgeRequest encodes one [EdgeInput] into its wire request,
// generating the idempotency key when none was given. From and To are two
// same-typed fields carried straight across, which is why the mapping has a
// test of its own.
func buildAddEdgeRequest(tenantID, graph string, edge EdgeInput) (*pb.AddEdgeRequest, error) {
	body, err := json.Marshal(edge.Value)
	if err != nil {
		return nil, encodeError("edge json", err)
	}
	return &pb.AddEdgeRequest{
		TenantId:  tenantID,
		Graph:     graph,
		EdgeId:    edge.EdgeID,
		From:      edge.From,
		To:        edge.To,
		Label:     edge.Label,
		Json:      body,
		RequestId: requestKey(edge.RequestID, "add_edge:"),
	}, nil
}

// edgeFromResponse assembles an [Edge] from a GetEdge response and the id the
// read was made with.
func edgeFromResponse(edgeID string, resp *pb.GetEdgeResponse) *Edge {
	return &Edge{
		EdgeID: edgeID,
		From:   resp.From,
		To:     resp.To,
		Label:  resp.Label,
		Value:  json.RawMessage(resp.Json),
	}
}

// groupPreservingOrder splits items into groups sharing the same key,
// preserving each group's internal order, and returns the groups in order of
// first appearance. The batch writes use it to let items with different ids
// fan out fully concurrently while items sharing an id are dispatched
// strictly one after another: only the order within a group is observable to
// the caller, since items with different ids touch unrelated server state.
func groupPreservingOrder[T any](items []T, key func(T) string) [][]T {
	index := make(map[string]int, len(items))
	var groups [][]T
	for _, item := range items {
		k := key(item)
		i, ok := index[k]
		if !ok {
			i = len(groups)
			index[k] = i
			groups = append(groups, nil)
		}
		groups[i] = append(groups[i], item)
	}
	return groups
}

// nextPaginationCursor decides whether neighbour pagination keeps going,
// given every cursor already used in this pass (seen, which the caller has
// already added the cursor just used to) and the next cursor the last page
// came back with. It continues on any fresh cursor, including when the page
// that carried it was empty or short, since the server can legitimately hand
// back a short or empty page mid-listing followed by more data. It stops
// when there is no next cursor, or when the cursor repeats any cursor used
// earlier in the pass, not just the previous one: a two-cursor cycle
// (A, B, A, B...) would otherwise pass an "is it the previous cursor" test
// forever. A cursor that never repeats never stops the walk, so a long but
// genuine listing is never truncated.
func nextPaginationCursor(seen map[string]struct{}, next string) (string, bool) {
	if next == "" {
		return "", false
	}
	if _, dup := seen[next]; dup {
		return "", false
	}
	return next, true
}

// forEachBounded runs fn for every index in [0, n) with at most
// batchConcurrency calls in flight, and returns the first error any call
// returned. On the first error it cancels the context the remaining and
// in-flight calls see and launches nothing more; errors those calls return
// because of that cancellation do not replace it. If the caller's ctx ends
// before every index was started and no call failed, the result is its
// cancellation, never a silent success, and wraps the caller's context
// error as every other call's does.
func forEachBounded(parent context.Context, op string, n int, fn func(ctx context.Context, i int) error) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		first error
		sem   = make(chan struct{}, batchConcurrency)
	)
	fail := func(err error) {
		mu.Lock()
		defer mu.Unlock()
		if first == nil {
			first = err
			cancel()
		}
	}
	started := 0
	for i := 0; i < n; i++ {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
		}
		if ctx.Err() != nil {
			break
		}
		started++
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := fn(ctx, i); err != nil {
				fail(err)
			}
		}(i)
	}
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	if first != nil {
		return first
	}
	if started < n {
		return streamStatusError(parent, op, status.FromContextError(parent.Err()).Err(), nil)
	}
	return nil
}

// PutNode creates or replaces one node, using its complete node id (for
// example "product:sku-1").
//
// Like a document write, this replaces the node's properties outright rather
// than merging them. value is encoded with encoding/json (an unencodable one
// is a [KindEncode] error, reported before anything is sent) and the server
// requires it to be a JSON object. See [WriteOptions] for the idempotency
// key; when opts.RequestID is empty the SDK generates "put_node:<uuid>".
func (c *Client) PutNode(ctx context.Context, tenantID, graph, nodeID string, value any, opts WriteOptions) error {
	c.logger.Debug("upserting graph node", "tenant_id", tenantID, "graph", graph, "node_id", nodeID)
	req, err := buildPutNodeRequest(tenantID, graph, NodeInput{NodeID: nodeID, Value: value, RequestID: opts.RequestID})
	if err != nil {
		return err
	}
	_, err = unary(c, ctx, "failed to upsert node", req, c.graph.PutNode)
	return err
}

// PutNodes upserts a batch of nodes in a graph with bounded concurrency: at
// most 10 PutNode calls are in flight at once. nodes is consumed in the
// order given, and duplicate node ids are not merged: both are sent. Items
// with different node ids run concurrently against each other, but items
// sharing a node id are dispatched strictly one after another, in the order
// given, so the next PutNode for that id is not sent until the previous
// one's response is back. That makes last-item-wins genuinely true for a
// duplicate id, rather than a race between two in-flight calls whose
// completion order the network decides.
//
// Every value is encoded before the first call is made, so an unencodable
// item is a [KindEncode] error and nothing is sent.
//
// The batch is not atomic and stops at the first error: on failure, the
// remaining calls are cancelled, the first error is returned, and it does
// not say which items had already succeeded. To resume after a failure,
// replay the same nodes with the same [NodeInput.RequestID] values you used
// the first time: the server deduplicates on (tenant, operation, target,
// request id), so writes already applied are recognised and skipped.
func (c *Client) PutNodes(ctx context.Context, tenantID, graph string, nodes []NodeInput) error {
	requests := make([]*pb.PutNodeRequest, 0, len(nodes))
	for _, node := range nodes {
		req, err := buildPutNodeRequest(tenantID, graph, node)
		if err != nil {
			return err
		}
		requests = append(requests, req)
	}
	c.logger.Debug("upserting graph nodes batch", "tenant_id", tenantID, "graph", graph, "node_count", len(requests))
	groups := groupPreservingOrder(requests, func(r *pb.PutNodeRequest) string { return r.NodeId })
	return forEachBounded(ctx, "failed to upsert node", len(groups), func(ctx context.Context, i int) error {
		for _, req := range groups[i] {
			if _, err := unary(c, ctx, "failed to upsert node", req, c.graph.PutNode); err != nil {
				return err
			}
		}
		return nil
	})
}

// GetNode fetches one node and decodes its JSON properties into out, which
// must be a non-nil pointer; anything else is a [KindDecode] error, reported
// before anything is sent. A payload that does not fit out is a [KindDecode]
// error too, and out may then be partly filled.
//
// nodeID is the complete node id, "label:id" by convention (for example
// "product:sku-1"). Decode into a map[string]any or a json.RawMessage when
// the shape is not known up front. An unknown nodeID is NOT_FOUND (see
// [IsNotFound]).
func (c *Client) GetNode(ctx context.Context, tenantID, graph, nodeID string, out any) error {
	if err := checkTarget(out); err != nil {
		return decodeError("node json", err)
	}
	c.logger.Debug("loading graph node", "tenant_id", tenantID, "graph", graph, "node_id", nodeID)
	req := &pb.GetNodeRequest{TenantId: tenantID, Graph: graph, NodeId: nodeID}
	resp, err := unary(c, ctx, "failed to load node", req, c.graph.GetNode)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(resp.Json, out); err != nil {
		return decodeError("node json", err)
	}
	return nil
}

// AddEdge creates one edge, or replaces the one edge.EdgeID already names.
//
// The server returns NOT_FOUND if edge.From or edge.To does not already
// exist as a node in graph: create both endpoint nodes before adding an edge
// between them.
//
// A (from, label, to) triplet names at most one edge. The adjacency index is
// keyed by that triplet and does not carry the edge id, so adding a second
// edge over a triplet another edge already holds fails with ALREADY_EXISTS
// (see [IsAlreadyExists]). Reusing the same EdgeID over its own triplet stays
// allowed and replaces its properties, which is what makes replaying a
// successful AddEdge harmless. A known EdgeID may also change endpoints or
// label: its former adjacency is retracted in the same transaction.
//
// edge.Value is encoded with encoding/json (an unencodable one is a
// [KindEncode] error, reported before anything is sent). See
// [EdgeInput.RequestID] for the idempotency key.
func (c *Client) AddEdge(ctx context.Context, tenantID, graph string, edge EdgeInput) error {
	req, err := buildAddEdgeRequest(tenantID, graph, edge)
	if err != nil {
		return err
	}
	c.logger.Debug("upserting graph edge", "tenant_id", tenantID, "graph", graph,
		"edge_id", req.EdgeId, "from", req.From, "to", req.To, "label", req.Label)
	_, err = unary(c, ctx, "failed to add edge", req, c.graph.AddEdge)
	return err
}

// AddEdges upserts a batch of edges with bounded concurrency: at most 10
// AddEdge calls are in flight at once. edges is consumed in the order given,
// and duplicate edge ids are not merged: both are sent. Items with different
// edge ids run concurrently against each other, but items sharing an edge id
// are dispatched strictly one after another, in the order given, so the
// last item for an id really is the last write the server applies.
//
// The server returns NOT_FOUND for any edge whose From or To node does not
// already exist in graph: create both endpoint nodes first. It returns
// ALREADY_EXISTS for any edge that would be a second one over a (from,
// label, to) triplet another edge already holds; see [Client.AddEdge].
//
// Every value is encoded before the first call is made, so an unencodable
// item is a [KindEncode] error and nothing is sent.
//
// The batch is not atomic and stops at the first error: on failure, the
// remaining calls are cancelled, the first error is returned, and it does
// not say which items had already succeeded. To resume after a failure,
// replay the same edges with the same [EdgeInput.RequestID] values you used
// the first time; the server recognises and skips the writes it already
// applied.
func (c *Client) AddEdges(ctx context.Context, tenantID, graph string, edges []EdgeInput) error {
	requests := make([]*pb.AddEdgeRequest, 0, len(edges))
	for _, edge := range edges {
		req, err := buildAddEdgeRequest(tenantID, graph, edge)
		if err != nil {
			return err
		}
		requests = append(requests, req)
	}
	c.logger.Debug("upserting graph edges batch", "tenant_id", tenantID, "graph", graph, "edge_count", len(requests))
	groups := groupPreservingOrder(requests, func(r *pb.AddEdgeRequest) string { return r.EdgeId })
	return forEachBounded(ctx, "failed to add edge", len(groups), func(ctx context.Context, i int) error {
		for _, req := range groups[i] {
			if _, err := unary(c, ctx, "failed to add edge", req, c.graph.AddEdge); err != nil {
				return err
			}
		}
		return nil
	})
}

// GetEdge fetches one edge by id.
//
// This is the only read that returns an edge's properties: [Client.NeighborsOut]
// and [Client.NeighborsIn] name the neighbour and the edge id only, so the JSON
// carried on a relation (a weight, a status, a date) has no other way back.
//
// The server returns NOT_FOUND for an unknown edgeID, just as
// [Client.GetNode] does for a missing node. An edge id is scoped to one
// (tenant, graph) pair: the same id under another graph, or for another
// tenant, is a different edge and therefore absent.
//
// The properties come back in the shape they were written in, not as the
// bytes originally sent: the server normalises JSON on write (object keys
// sorted, whitespace stripped). Unlike [Client.GetNode], this read is not
// served from a server-side cache: every call reaches storage.
func (c *Client) GetEdge(ctx context.Context, tenantID, graph, edgeID string) (*Edge, error) {
	c.logger.Debug("loading graph edge", "tenant_id", tenantID, "graph", graph, "edge_id", edgeID)
	req := &pb.GetEdgeRequest{TenantId: tenantID, Graph: graph, EdgeId: edgeID}
	resp, err := unary(c, ctx, "failed to load edge", req, c.graph.GetEdge)
	if err != nil {
		return nil, err
	}
	return edgeFromResponse(edgeID, resp), nil
}

// DeleteEdge deletes one edge by id.
//
// It is idempotent: deleting an edgeID that does not exist succeeds rather
// than returning NOT_FOUND, exactly like [Client.DeleteDocument]. The cost of
// that is real: a caller that got the edgeID wrong is not told so. Read the
// edge first, with [Client.GetEdge], [Client.NeighborsOut] or
// [Client.NeighborsIn], when you need to know whether it existed.
//
// See [WriteOptions] for the idempotency key; when opts.RequestID is empty
// the SDK generates "delete_edge:<uuid>".
func (c *Client) DeleteEdge(ctx context.Context, tenantID, graph, edgeID string, opts WriteOptions) error {
	c.logger.Debug("deleting graph edge", "tenant_id", tenantID, "graph", graph, "edge_id", edgeID)
	req := &pb.DeleteEdgeRequest{
		TenantId:  tenantID,
		Graph:     graph,
		EdgeId:    edgeID,
		RequestId: requestKey(opts.RequestID, "delete_edge:"),
	}
	_, err := unary(c, ctx, "failed to delete edge", req, c.graph.DeleteEdge)
	return err
}

// NeighborsOut returns one page of the outgoing neighbours of node from over
// label. A nil limit selects the default page size of 20; an empty cursor
// asks for the first page. label is sent as given.
//
// The returned cursor is scoped to the exact (tenant, graph, from, label,
// direction) it was issued for, direction included: [Client.NeighborsIn]
// walks a distinct index and never accepts a cursor from here. Replaying it
// after changing from or label, or swapping in NeighborsIn, is rejected with
// INVALID_ARGUMENT rather than silently served against the new combination:
// restart the traversal with an empty cursor instead.
func (c *Client) NeighborsOut(ctx context.Context, tenantID, graph, from, label string, limit *uint32, cursor string) (*Page[*Neighbor], error) {
	c.logger.Debug("listing outgoing neighbors", "tenant_id", tenantID, "graph", graph, "from", from,
		"label", label, "limit", effectiveLimit(limit), "cursor", cursor)
	page, err := pageRequest(limit, cursor)
	if err != nil {
		return nil, err
	}
	req := &pb.NeighborsOutRequest{TenantId: tenantID, Graph: graph, From: from, Label: label, Page: page}
	resp, err := unary(c, ctx, "failed to get outgoing neighbors", req, c.graph.NeighborsOut)
	if err != nil {
		return nil, err
	}
	return &Page[*Neighbor]{Items: resp.Neighbors, NextCursor: nextCursor(resp.Page)}, nil
}

// NeighborsIn returns one page of the incoming neighbours of node to over
// label. A nil limit selects the default page size of 20; an empty cursor
// asks for the first page. label is sent as given.
//
// The returned cursor is scoped to the exact (tenant, graph, to, label,
// direction) it was issued for, direction included: [Client.NeighborsOut]
// walks a distinct index and never accepts a cursor from here. Replaying it
// after changing to or label, or swapping in NeighborsOut, is rejected with
// INVALID_ARGUMENT rather than silently served against the new combination:
// restart the traversal with an empty cursor instead.
func (c *Client) NeighborsIn(ctx context.Context, tenantID, graph, to, label string, limit *uint32, cursor string) (*Page[*Neighbor], error) {
	c.logger.Debug("listing incoming neighbors", "tenant_id", tenantID, "graph", graph, "to", to,
		"label", label, "limit", effectiveLimit(limit), "cursor", cursor)
	page, err := pageRequest(limit, cursor)
	if err != nil {
		return nil, err
	}
	req := &pb.NeighborsInRequest{TenantId: tenantID, Graph: graph, To: to, Label: label, Page: page}
	resp, err := unary(c, ctx, "failed to get incoming neighbors", req, c.graph.NeighborsIn)
	if err != nil {
		return nil, err
	}
	return &Page[*Neighbor]{Items: resp.Neighbors, NextCursor: nextCursor(resp.Page)}, nil
}

// ListGraphs returns one page of the names of the graphs of a tenant that
// hold at least one node. A nil limit selects the default page size of 20.
func (c *Client) ListGraphs(ctx context.Context, tenantID string, limit *uint32, cursor string) (*Page[string], error) {
	c.logger.Debug("listing graphs", "tenant_id", tenantID, "limit", effectiveLimit(limit), "cursor", cursor)
	page, err := pageRequest(limit, cursor)
	if err != nil {
		return nil, err
	}
	req := &pb.ListGraphsRequest{TenantId: tenantID, Page: page}
	resp, err := unary(c, ctx, "failed to list graphs", req, c.graph.ListGraphs)
	if err != nil {
		return nil, err
	}
	return &Page[string]{Items: resp.Graphs, NextCursor: nextCursor(resp.Page)}, nil
}

// ListNodes returns one page of the node ids stored in one graph. A nil
// limit selects the default page size of 20.
//
// An unknown graph name, or one that belongs to another tenant, returns an
// empty page and no cursor, never an error. A graph has no independent
// existence in the server's data model: it comes into being the moment its
// first node is written by [Client.PutNode], and there is no separate record
// of it for a lookup to have failed against. That makes "this graph does not
// exist" and "this graph exists but is empty" the same observable state from
// here. A caller that needs to tell the two apart cannot do so from this call
// alone: check the name against [Client.ListGraphs], or write a node to it,
// instead.
func (c *Client) ListNodes(ctx context.Context, tenantID, graph string, limit *uint32, cursor string) (*Page[string], error) {
	c.logger.Debug("listing graph nodes", "tenant_id", tenantID, "graph", graph,
		"limit", effectiveLimit(limit), "cursor", cursor)
	page, err := pageRequest(limit, cursor)
	if err != nil {
		return nil, err
	}
	req := &pb.ListNodesRequest{TenantId: tenantID, Graph: graph, Page: page}
	resp, err := unary(c, ctx, "failed to list nodes", req, c.graph.ListNodes)
	if err != nil {
		return nil, err
	}
	return &Page[string]{Items: resp.NodeIds, NextCursor: nextCursor(resp.Page)}, nil
}

// NeighborNodesOut returns one page of the outgoing neighbours of nodeID over
// label, each with its node payload.
//
// It is the bounded counterpart of [Client.GetOutgoingNeighborNodes], and the
// one to reach for by default: exactly one [Client.NeighborsOut] call for the
// page asked for, followed by one GetNode per neighbour on that page (at most
// 10 in flight, order preserved). The work is therefore bounded by limit, not
// by the node's degree, and NextCursor drives the next page exactly as it
// does for NeighborsOut, scoping rules included: a cursor belongs to the
// (tenant, graph, nodeID, label, direction) it was issued for and is
// rejected anywhere else.
//
// A neighbour whose node has been deleted between the two calls makes the
// whole page fail with NOT_FOUND, since the page is loaded as a unit; the
// same holds for the all-pages variants.
func (c *Client) NeighborNodesOut(ctx context.Context, tenantID, graph, nodeID, label string, limit *uint32, cursor string) (*Page[NeighborNode], error) {
	page, err := c.NeighborsOut(ctx, tenantID, graph, nodeID, label, limit, cursor)
	if err != nil {
		return nil, err
	}
	items, err := c.fetchNeighborNodes(ctx, tenantID, graph, page.Items)
	if err != nil {
		return nil, err
	}
	return &Page[NeighborNode]{Items: items, NextCursor: page.NextCursor}, nil
}

// NeighborNodesIn returns one page of the incoming neighbours of nodeID over
// label, each with its node payload.
//
// It is the incoming counterpart of [Client.NeighborNodesOut], built on
// [Client.NeighborsIn]; see it for the cost and the cursor rules, which are
// identical.
func (c *Client) NeighborNodesIn(ctx context.Context, tenantID, graph, nodeID, label string, limit *uint32, cursor string) (*Page[NeighborNode], error) {
	page, err := c.NeighborsIn(ctx, tenantID, graph, nodeID, label, limit, cursor)
	if err != nil {
		return nil, err
	}
	items, err := c.fetchNeighborNodes(ctx, tenantID, graph, page.Items)
	if err != nil {
		return nil, err
	}
	return &Page[NeighborNode]{Items: items, NextCursor: page.NextCursor}, nil
}

// GetOutgoingNeighborNodes loads every outgoing neighbour of nodeID over
// label, each with its node payload.
//
// It is unbounded by design: it walks every page of [Client.NeighborsOut]
// (50 neighbours per page, not caller-tunable) and then issues one GetNode
// per neighbour, at most 10 in flight, collecting the lot in memory. Cost and
// memory therefore scale with the node's degree, and nothing here caps
// either: there is no limit to pass and no cursor to stop on.
//
// Prefer [Client.NeighborNodesOut], which does the same work one page at a
// time, whenever the node's degree is not something you control; use this
// one only when "all of them" is genuinely what you mean and the degree is
// known to be small.
func (c *Client) GetOutgoingNeighborNodes(ctx context.Context, tenantID, graph, nodeID, label string) ([]NeighborNode, error) {
	return c.getNeighborNodes(ctx, tenantID, graph, nodeID, label, func(limit *uint32, cursor string) (*Page[*Neighbor], error) {
		return c.NeighborsOut(ctx, tenantID, graph, nodeID, label, limit, cursor)
	})
}

// GetIncomingNeighborNodes loads every incoming neighbour of nodeID over
// label, each with its node payload.
//
// It is the incoming counterpart of [Client.GetOutgoingNeighborNodes], with
// the same unbounded cost: see it for what that means for a high-degree
// node, and reach for [Client.NeighborNodesIn] instead when the degree is
// not yours to control.
func (c *Client) GetIncomingNeighborNodes(ctx context.Context, tenantID, graph, nodeID, label string) ([]NeighborNode, error) {
	return c.getNeighborNodes(ctx, tenantID, graph, nodeID, label, func(limit *uint32, cursor string) (*Page[*Neighbor], error) {
		return c.NeighborsIn(ctx, tenantID, graph, nodeID, label, limit, cursor)
	})
}

// getNeighborNodes walks every page of neighbours through list, then loads
// their payloads. An empty or short page never ends the walk by itself, and
// seen (every cursor used so far, not just the latest) is what lets a
// multi-step cursor cycle be caught; see [nextPaginationCursor].
func (c *Client) getNeighborNodes(ctx context.Context, tenantID, graph, nodeID, label string, list func(limit *uint32, cursor string) (*Page[*Neighbor], error)) ([]NeighborNode, error) {
	var (
		neighbors []*Neighbor
		cursor    string
		seen      = map[string]struct{}{}
	)
	limit := neighborPageSize
	for {
		if cursor != "" {
			seen[cursor] = struct{}{}
		}
		page, err := list(&limit, cursor)
		if err != nil {
			return nil, err
		}
		neighbors = append(neighbors, page.Items...)
		next, more := nextPaginationCursor(seen, page.NextCursor)
		if !more {
			break
		}
		cursor = next
	}
	c.logger.Debug("walked every neighbor page", "tenant_id", tenantID, "graph", graph, "node_id", nodeID,
		"label", label, "neighbor_count", len(neighbors))
	return c.fetchNeighborNodes(ctx, tenantID, graph, neighbors)
}

// fetchNeighborNodes loads the node payload of each neighbour: the fan-out
// that both the paged reads and the all-pages ones end in, so the
// concurrency bound and the ordering guarantee are defined once. Results
// keep the order the server returned the neighbours in, which for a
// paginated read is also the order the next page continues from.
//
// Each GetNode goes through unary, so every one carries the per-RPC deadline
// and the refresh-and-retry on UNAUTHENTICATED individually. One failure
// aborts the whole fan-out and the in-flight calls are cancelled.
func (c *Client) fetchNeighborNodes(ctx context.Context, tenantID, graph string, neighbors []*Neighbor) ([]NeighborNode, error) {
	c.logger.Debug("loading neighbor nodes", "tenant_id", tenantID, "graph", graph, "neighbor_count", len(neighbors))
	out := make([]NeighborNode, len(neighbors))
	err := forEachBounded(ctx, "failed to get neighbor node", len(neighbors), func(ctx context.Context, i int) error {
		n := neighbors[i]
		req := &pb.GetNodeRequest{TenantId: tenantID, Graph: graph, NodeId: n.NodeId}
		resp, err := unary(c, ctx, "failed to get neighbor node", req, c.graph.GetNode)
		if err != nil {
			return err
		}
		out[i] = NeighborNode{EdgeID: n.EdgeId, NodeID: n.NodeId, Value: json.RawMessage(resp.Json)}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
