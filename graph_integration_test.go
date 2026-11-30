package rociadb_test

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"
	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/testharness"

	rociadb "github.com/RociaDB/rociadb-core-sdk-go/v2"
)

const (
	getNodeM      = "/rocia.v1.GraphService/GetNode"
	addEdgeM      = "/rocia.v1.GraphService/AddEdge"
	getEdgeM      = "/rocia.v1.GraphService/GetEdge"
	delEdgeM      = "/rocia.v1.GraphService/DeleteEdge"
	neighborsOutM = "/rocia.v1.GraphService/NeighborsOut"
	neighborsInM  = "/rocia.v1.GraphService/NeighborsIn"
	graphTenant   = "tenant-1"
	graphName     = "catalog"
	// batchCap is the documented number of batch calls in flight.
	batchCap = 10
)

type nodeBody struct {
	Name string `json:"name"`
	Rank int    `json:"rank"`
}

type edgeBody struct {
	Weight int `json:"weight"`
}

func putNodes(t *testing.T, c *rociadb.Client, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if err := c.PutNode(context.Background(), graphTenant, graphName, id, map[string]any{}, rociadb.WriteOptions{}); err != nil {
			t.Fatalf("put node %s: %v", id, err)
		}
	}
}

// seedStar writes one hub node with count outgoing "member" edges to
// leaf:NNN nodes. Ids are zero-padded so the server's key order, which is
// the pagination order, matches creation order.
func seedStar(t *testing.T, c *rociadb.Client, count int) {
	t.Helper()
	ctx := context.Background()
	if err := c.PutNode(ctx, graphTenant, graphName, "hub:1", nodeBody{Name: "hub"}, rociadb.WriteOptions{}); err != nil {
		t.Fatal(err)
	}
	nodes := make([]rociadb.NodeInput, count)
	edges := make([]rociadb.EdgeInput, count)
	for i := 0; i < count; i++ {
		nodes[i] = rociadb.NodeInput{NodeID: fmt.Sprintf("leaf:%03d", i), Value: nodeBody{Name: fmt.Sprintf("leaf-%03d", i), Rank: i}}
		edges[i] = rociadb.EdgeInput{
			EdgeID: fmt.Sprintf("edge-%03d", i), From: "hub:1", To: fmt.Sprintf("leaf:%03d", i),
			Label: "member", Value: edgeBody{Weight: i},
		}
	}
	if err := c.PutNodes(ctx, graphTenant, graphName, nodes); err != nil {
		t.Fatalf("seed nodes: %v", err)
	}
	if err := c.AddEdges(ctx, graphTenant, graphName, edges); err != nil {
		t.Fatalf("seed edges: %v", err)
	}
}

func TestPutNodeGetNodeRoundTrips(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	ctx := context.Background()
	want := nodeBody{Name: "widget", Rank: 7}
	if err := c.PutNode(ctx, graphTenant, graphName, "product:sku-1", want, rociadb.WriteOptions{}); err != nil {
		t.Fatal(err)
	}
	var got nodeBody
	if err := c.GetNode(ctx, graphTenant, graphName, "product:sku-1", &got); err != nil || got != want {
		t.Fatalf("got %+v, %v", got, err)
	}
	var generic map[string]any
	if err := c.GetNode(ctx, graphTenant, graphName, "product:sku-1", &generic); err != nil || generic["name"] != "widget" {
		t.Fatalf("generic %v, %v", generic, err)
	}
	err := c.GetNode(ctx, graphTenant, graphName, "product:absent", &got)
	if !rociadb.IsNotFound(err) {
		t.Fatalf("err = %v", err)
	}
	if e := wantKind(t, err, rociadb.KindStatus); e.Reason() != "not_found" {
		t.Fatalf("reason %q", e.Reason())
	}
}

func TestGetNodeRejectsABadTargetBeforeSending(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	putNodes(t, c, "n:1")
	var nilPtr *nodeBody
	for _, out := range []any{nodeBody{}, nilPtr, nil} {
		wantKind(t, c.GetNode(context.Background(), graphTenant, graphName, "n:1", out), rociadb.KindDecode)
	}
	if s.CallCount(getNodeM) != 0 {
		t.Fatal("a request was sent")
	}
	var wrong []int
	wantKind(t, c.GetNode(context.Background(), graphTenant, graphName, "n:1", &wrong), rociadb.KindDecode)
}

func TestPutNodeKeys(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	ctx := context.Background()
	if err := c.PutNode(ctx, graphTenant, graphName, "n:1", map[string]int{"v": 1}, rociadb.WriteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutNode(ctx, graphTenant, graphName, "n:2", map[string]int{"v": 1}, rociadb.WriteOptions{RequestID: "mine"}); err != nil {
		t.Fatal(err)
	}
	reqs := s.Requests(putNodeM)
	first := reqs[0].Message.(*pb.PutNodeRequest)
	if !regexp.MustCompile(`^put_node:` + uuidSuffix).MatchString(first.RequestId) {
		t.Fatalf("generated key %q", first.RequestId)
	}
	if first.TenantId != graphTenant || first.Graph != graphName || first.NodeId != "n:1" || string(first.Json) != `{"v":1}` {
		t.Fatalf("request = %v", first)
	}
	if got := reqs[1].Message.(*pb.PutNodeRequest).RequestId; got != "mine" {
		t.Fatalf("caller key %q", got)
	}
}

func TestPutNodeUnencodable(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	wantKind(t, c.PutNode(context.Background(), graphTenant, graphName, "n:1", make(chan int), rociadb.WriteOptions{}), rociadb.KindEncode)
	if s.CallCount(putNodeM) != 0 {
		t.Fatal("a request was sent")
	}
}

func TestReplayedPutNodeKeyIsAbsorbed(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	ctx := context.Background()
	opts := rociadb.WriteOptions{RequestID: "write-once"}
	if err := c.PutNode(ctx, graphTenant, graphName, "n:1", map[string]int{"v": 1}, opts); err != nil {
		t.Fatal(err)
	}
	if err := c.PutNode(ctx, graphTenant, graphName, "n:1", map[string]int{"v": 2}, opts); err != nil {
		t.Fatalf("a replay must be answered ok: %v", err)
	}
	var got map[string]int
	if err := c.GetNode(ctx, graphTenant, graphName, "n:1", &got); err != nil || got["v"] != 1 {
		t.Fatalf("the replay overwrote the first write: %v %v", got, err)
	}
	if n := s.CallCount(putNodeM); n != 2 {
		t.Fatalf("both calls must reach the server, got %d", n)
	}
	// The same key on another node is another write.
	if err := c.PutNode(ctx, graphTenant, graphName, "n:2", map[string]int{"v": 3}, opts); err != nil {
		t.Fatal(err)
	}
	if err := c.GetNode(ctx, graphTenant, graphName, "n:2", &got); err != nil || got["v"] != 3 {
		t.Fatalf("n:2 = %v %v", got, err)
	}
}

func TestAddEdgeKeyFormat(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	putNodes(t, c, "a", "b")
	if err := c.AddEdge(context.Background(), graphTenant, graphName,
		rociadb.EdgeInput{EdgeID: "e1", From: "a", To: "b", Label: "knows", Value: map[string]int{"since": 2024}}); err != nil {
		t.Fatal(err)
	}
	m := s.Requests(addEdgeM)[0].Message.(*pb.AddEdgeRequest)
	if !regexp.MustCompile(`^add_edge:` + uuidSuffix).MatchString(m.RequestId) {
		t.Fatalf("key %q", m.RequestId)
	}
	if m.TenantId != graphTenant || m.Graph != graphName || m.EdgeId != "e1" || m.From != "a" || m.To != "b" || m.Label != "knows" || string(m.Json) != `{"since":2024}` {
		t.Fatalf("request = %v", m)
	}
}

func TestAddEdgeCallerKeyAndUnencodable(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	putNodes(t, c, "a", "b")
	ctx := context.Background()
	if err := c.AddEdge(ctx, graphTenant, graphName, rociadb.EdgeInput{EdgeID: "e1", From: "a", To: "b", Label: "l", RequestID: "edge-key"}); err != nil {
		t.Fatal(err)
	}
	m := s.Requests(addEdgeM)[0].Message.(*pb.AddEdgeRequest)
	if m.RequestId != "edge-key" || string(m.Json) != `null` {
		t.Fatalf("request = %v", m)
	}
	wantKind(t, c.AddEdge(ctx, graphTenant, graphName, rociadb.EdgeInput{EdgeID: "e2", From: "a", To: "b", Label: "x", Value: make(chan int)}), rociadb.KindEncode)
	if s.CallCount(addEdgeM) != 1 {
		t.Fatal("an unencodable edge was sent")
	}
}

func TestGetEdgeDecodes(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	putNodes(t, c, "user:1", "user:2")
	ctx := context.Background()
	if err := c.AddEdge(ctx, graphTenant, graphName,
		rociadb.EdgeInput{EdgeID: "edge-1", From: "user:1", To: "user:2", Label: "follows", Value: edgeBody{Weight: 3}}); err != nil {
		t.Fatal(err)
	}
	edge, err := c.GetEdge(ctx, graphTenant, graphName, "edge-1")
	if err != nil {
		t.Fatal(err)
	}
	// Each field on its own: from and to are same-typed, so a transposition
	// would still compile.
	if edge.EdgeID != "edge-1" || edge.From != "user:1" || edge.To != "user:2" || edge.Label != "follows" {
		t.Fatalf("edge = %+v", edge)
	}
	var body edgeBody
	if err := edge.Decode(&body); err != nil || body.Weight != 3 {
		t.Fatalf("decode: %+v %v", body, err)
	}
	wantKind(t, edge.Decode(body), rociadb.KindDecode)
	var wrong []int
	wantKind(t, edge.Decode(&wrong), rociadb.KindDecode)

	_, err = c.GetEdge(ctx, graphTenant, graphName, "edge-absent")
	if !rociadb.IsNotFound(err) {
		t.Fatalf("err = %v", err)
	}
	if s.CallCount(getEdgeM) != 2 {
		t.Fatalf("GetEdge calls = %d", s.CallCount(getEdgeM))
	}
}

func TestAddEdgeOverATakenTripletIsAlreadyExists(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	putNodes(t, c, "user:1", "user:2")
	ctx := context.Background()
	add := func(id string, weight int) error {
		return c.AddEdge(ctx, graphTenant, graphName,
			rociadb.EdgeInput{EdgeID: id, From: "user:1", To: "user:2", Label: "follows", Value: edgeBody{Weight: weight}})
	}
	if err := add("edge-1", 1); err != nil {
		t.Fatal(err)
	}
	err := add("edge-2", 1)
	if !rociadb.IsAlreadyExists(err) {
		t.Fatalf("err = %v", err)
	}
	if e := wantKind(t, err, rociadb.KindStatus); e.Reason() != "already_exists" {
		t.Fatalf("reason %q", e.Reason())
	}
	// The same edge id over its own triplet replaces its properties.
	if err := add("edge-1", 9); err != nil {
		t.Fatalf("rewrite: %v", err)
	}
	edge, err := c.GetEdge(ctx, graphTenant, graphName, "edge-1")
	if err != nil {
		t.Fatal(err)
	}
	var body edgeBody
	if err := edge.Decode(&body); err != nil || body.Weight != 9 {
		t.Fatalf("rewritten edge %+v %v", body, err)
	}
}

func TestAddEdgeToAMissingEndpointIsNotFound(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	putNodes(t, c, "user:1")
	err := c.AddEdge(context.Background(), graphTenant, graphName,
		rociadb.EdgeInput{EdgeID: "e1", From: "user:1", To: "user:missing", Label: "follows"})
	if !rociadb.IsNotFound(err) {
		t.Fatalf("err = %v", err)
	}
	if e := wantKind(t, err, rociadb.KindStatus); e.Reason() != "not_found" {
		t.Fatalf("reason %q", e.Reason())
	}
}

// An edge the server rejects from inside its handler burns no request id:
// the marker is written after the store write, so the retry, made once the
// missing endpoint exists, is applied rather than absorbed.
func TestARejectedEdgeBurnsNoRequestID(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	putNodes(t, c, "a")
	ctx := context.Background()
	edge := rociadb.EdgeInput{EdgeID: "e1", From: "a", To: "b", Label: "knows", Value: map[string]int{"v": 1}, RequestID: "edge-once"}
	if err := c.AddEdge(ctx, graphTenant, graphName, edge); !rociadb.IsNotFound(err) {
		t.Fatalf("err = %v", err)
	}
	putNodes(t, c, "b")
	if err := c.AddEdge(ctx, graphTenant, graphName, edge); err != nil {
		t.Fatalf("the retry must be applied: %v", err)
	}
	if _, err := c.GetEdge(ctx, graphTenant, graphName, "e1"); err != nil {
		t.Fatalf("the edge must exist after the retry: %v", err)
	}
}

func TestReplayedAddEdgeKeyIsAbsorbed(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	putNodes(t, c, "a", "b")
	ctx := context.Background()
	edge := rociadb.EdgeInput{EdgeID: "e1", From: "a", To: "b", Label: "knows", Value: map[string]int{"v": 1}, RequestID: "once"}
	if err := c.AddEdge(ctx, graphTenant, graphName, edge); err != nil {
		t.Fatal(err)
	}
	edge.Value = map[string]int{"v": 2}
	if err := c.AddEdge(ctx, graphTenant, graphName, edge); err != nil {
		t.Fatalf("a replay must be answered ok: %v", err)
	}
	got, err := c.GetEdge(ctx, graphTenant, graphName, "e1")
	if err != nil || string(got.Value) != `{"v":1}` {
		t.Fatalf("the replay changed the edge: %s %v", got.Value, err)
	}
}

func TestDeleteEdgeIsIdempotent(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	putNodes(t, c, "user:1", "user:2")
	ctx := context.Background()
	if err := c.AddEdge(ctx, graphTenant, graphName, rociadb.EdgeInput{EdgeID: "edge-1", From: "user:1", To: "user:2", Label: "follows"}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := c.DeleteEdge(ctx, graphTenant, graphName, "edge-1", rociadb.WriteOptions{}); err != nil {
			t.Fatalf("delete %d: %v", i, err)
		}
	}
	if err := c.DeleteEdge(ctx, graphTenant, graphName, "edge-never", rociadb.WriteOptions{}); err != nil {
		t.Fatalf("deleting an edge that never existed: %v", err)
	}
	if _, err := c.GetEdge(ctx, graphTenant, graphName, "edge-1"); !rociadb.IsNotFound(err) {
		t.Fatalf("the deleted edge must be gone: %v", err)
	}
	for _, r := range s.Requests(delEdgeM) {
		if k := r.Message.(*pb.DeleteEdgeRequest).RequestId; !regexp.MustCompile(`^delete_edge:` + uuidSuffix).MatchString(k) {
			t.Fatalf("key %q", k)
		}
	}
}

func TestReplayedDeleteEdgeKeyIsAbsorbed(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	putNodes(t, c, "a", "b")
	ctx := context.Background()
	edge := rociadb.EdgeInput{EdgeID: "e1", From: "a", To: "b", Label: "knows"}
	if err := c.AddEdge(ctx, graphTenant, graphName, edge); err != nil {
		t.Fatal(err)
	}
	opts := rociadb.WriteOptions{RequestID: "delete-once"}
	if err := c.DeleteEdge(ctx, graphTenant, graphName, "e1", opts); err != nil {
		t.Fatal(err)
	}
	if got := s.Requests(delEdgeM)[0].Message.(*pb.DeleteEdgeRequest).RequestId; got != "delete-once" {
		t.Fatalf("caller key %q", got)
	}
	// Re-create the edge, then replay the delete: it is absorbed.
	if err := c.AddEdge(ctx, graphTenant, graphName, edge); err != nil {
		t.Fatal(err)
	}
	if err := c.DeleteEdge(ctx, graphTenant, graphName, "e1", opts); err != nil {
		t.Fatalf("a replay must be answered ok: %v", err)
	}
	if _, err := c.GetEdge(ctx, graphTenant, graphName, "e1"); err != nil {
		t.Fatalf("the replayed delete must not have been applied: %v", err)
	}
}

func TestNeighborsPageInBothDirections(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	seedStar(t, c, 5)
	ctx := context.Background()
	var walked []string
	cursor := ""
	for pages := 0; ; pages++ {
		if pages > 5 {
			t.Fatal("runaway pagination")
		}
		page, err := c.NeighborsOut(ctx, graphTenant, graphName, "hub:1", "member", rociadb.Limit(2), cursor)
		if err != nil {
			t.Fatal(err)
		}
		for _, n := range page.Items {
			walked = append(walked, n.NodeId+"/"+n.EdgeId)
		}
		if cursor == "" && (len(page.Items) != 2 || page.NextCursor == "") {
			t.Fatalf("first page = %v cursor %q", page.Items, page.NextCursor)
		}
		if cursor = page.NextCursor; cursor == "" {
			break
		}
	}
	want := []string{"leaf:000/edge-000", "leaf:001/edge-001", "leaf:002/edge-002", "leaf:003/edge-003", "leaf:004/edge-004"}
	if strings.Join(walked, ",") != strings.Join(want, ",") {
		t.Fatalf("walked %v", walked)
	}

	in, err := c.NeighborsIn(ctx, graphTenant, graphName, "leaf:003", "member", nil, "")
	if err != nil || len(in.Items) != 1 || in.Items[0].NodeId != "hub:1" || in.Items[0].EdgeId != "edge-003" || in.NextCursor != "" {
		t.Fatalf("incoming %+v %v", in, err)
	}
	empty, err := c.NeighborsOut(ctx, graphTenant, graphName, "hub:1", "no-such-label", nil, "")
	if err != nil || len(empty.Items) != 0 || empty.NextCursor != "" {
		t.Fatalf("unmatched label %+v %v", empty, err)
	}
	// The label travels verbatim, an empty one included, and the default
	// page size applies.
	if _, err := c.NeighborsOut(ctx, graphTenant, graphName, "hub:1", "", nil, ""); err != nil {
		t.Fatal(err)
	}
	reqs := s.Requests(neighborsOutM)
	last := reqs[len(reqs)-1].Message.(*pb.NeighborsOutRequest)
	if last.Label != "" || last.From != "hub:1" || last.Page.GetLimit() != 20 {
		t.Fatalf("request = %v", last)
	}
}

func TestPutNodesSendsEveryItemInOrder(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	ctx := context.Background()
	err := c.PutNodes(ctx, graphTenant, graphName, []rociadb.NodeInput{
		{NodeID: "product:1", Value: map[string]int{"v": 1}, RequestID: "batch-1:a"},
		{NodeID: "product:2", Value: map[string]int{"v": 2}, RequestID: "batch-1:b"},
		// A duplicate id: both are sent, in order, and the last survives.
		{NodeID: "product:1", Value: map[string]int{"v": 3}, RequestID: "batch-1:c"},
		{NodeID: "product:3", Value: map[string]int{"v": 4}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if n := s.CallCount(putNodeM); n != 4 {
		t.Fatalf("calls = %d, no item may be merged away", n)
	}
	var forOne []string
	keys := map[string]bool{}
	for _, r := range s.Requests(putNodeM) {
		m := r.Message.(*pb.PutNodeRequest)
		keys[m.RequestId] = true
		if m.NodeId == "product:1" {
			forOne = append(forOne, string(m.Json))
		}
	}
	if strings.Join(forOne, " ") != `{"v":1} {"v":3}` {
		t.Fatalf("items sharing an id must keep the caller's order: %v", forOne)
	}
	for _, k := range []string{"batch-1:a", "batch-1:b", "batch-1:c"} {
		if !keys[k] {
			t.Fatalf("key %s did not reach the wire: %v", k, keys)
		}
	}
	if len(keys) != 4 {
		t.Fatalf("each item needs its own key: %v", keys)
	}
	for k := range keys {
		if !strings.HasPrefix(k, "batch-1:") && !regexp.MustCompile(`^put_node:`+uuidSuffix).MatchString(k) {
			t.Fatalf("default key %q", k)
		}
	}
	var got map[string]int
	if err := c.GetNode(ctx, graphTenant, graphName, "product:1", &got); err != nil || got["v"] != 3 {
		t.Fatalf("last write must win: %v %v", got, err)
	}
	// An empty batch is a no-op.
	if err := c.PutNodes(ctx, graphTenant, graphName, nil); err != nil {
		t.Fatal(err)
	}
}

func TestAddEdgesKeepsDuplicateIDsInOrder(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	putNodes(t, c, "a", "b", "c")
	ctx := context.Background()
	err := c.AddEdges(ctx, graphTenant, graphName, []rociadb.EdgeInput{
		{EdgeID: "e1", From: "a", To: "b", Label: "knows", Value: map[string]int{"v": 1}, RequestID: "batch-2:a"},
		{EdgeID: "e2", From: "b", To: "c", Label: "knows", Value: map[string]int{"v": 2}, RequestID: "batch-2:b"},
		// Same edge id, same triplet: a rewrite, not a conflict.
		{EdgeID: "e1", From: "a", To: "b", Label: "knows", Value: map[string]int{"v": 3}, RequestID: "batch-2:c"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if n := s.CallCount(addEdgeM); n != 3 {
		t.Fatalf("calls = %d", n)
	}
	var forE1 []string
	for _, r := range s.Requests(addEdgeM) {
		if m := r.Message.(*pb.AddEdgeRequest); m.EdgeId == "e1" {
			forE1 = append(forE1, string(m.Json))
		}
	}
	if strings.Join(forE1, " ") != `{"v":1} {"v":3}` {
		t.Fatalf("order %v", forE1)
	}
	if e, err := c.GetEdge(ctx, graphTenant, graphName, "e1"); err != nil || string(e.Value) != `{"v":3}` {
		t.Fatalf("e1 = %+v %v", e, err)
	}
}

func TestAddEdgesSurfacesAMissingEndpoint(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	putNodes(t, c, "a")
	err := c.AddEdges(context.Background(), graphTenant, graphName,
		[]rociadb.EdgeInput{{EdgeID: "e1", From: "a", To: "missing", Label: "knows"}})
	if !rociadb.IsNotFound(err) {
		t.Fatalf("err = %v", err)
	}
}

func TestBatchEncodesEverythingBeforeSending(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	putNodes(t, c, "a")
	s.ClearRequests()
	ctx := context.Background()
	err := c.PutNodes(ctx, graphTenant, graphName, []rociadb.NodeInput{
		{NodeID: "ok", Value: 1}, {NodeID: "bad", Value: make(chan int)},
	})
	wantKind(t, err, rociadb.KindEncode)
	err = c.AddEdges(ctx, graphTenant, graphName, []rociadb.EdgeInput{
		{EdgeID: "e1", From: "a", To: "a", Label: "x"}, {EdgeID: "e2", From: "a", To: "a", Label: "y", Value: make(chan int)},
	})
	wantKind(t, err, rociadb.KindEncode)
	if s.CallCount(putNodeM) != 0 || s.CallCount(addEdgeM) != 0 {
		t.Fatal("a request was sent although an item could not be encoded")
	}
}

// waitForCalls blocks until the server has received n calls of method.
func waitForCalls(t *testing.T, s *testharness.Server, method string, n int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for s.CallCount(method) < n {
		if time.Now().After(deadline) {
			t.Fatalf("only %d of %d %s calls arrived", s.CallCount(method), n, method)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestPutNodesConcurrencyCap(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	release := s.Hold(putNodeM)
	defer release()
	nodes := make([]rociadb.NodeInput, 40)
	for i := range nodes {
		nodes[i] = rociadb.NodeInput{NodeID: fmt.Sprintf("n:%02d", i), Value: i}
	}
	done := make(chan error, 1)
	go func() { done <- c.PutNodes(context.Background(), graphTenant, graphName, nodes) }()
	waitForCalls(t, s, putNodeM, 10)
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if n := s.CallCount(putNodeM); n != 40 {
		t.Fatalf("calls = %d", n)
	}
	if peak := s.MaxInFlight(putNodeM); peak != 10 {
		t.Fatalf("peak in flight = %d, want exactly 10", peak)
	}
}

func TestAddEdgesConcurrencyCap(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	putNodes(t, c, "a")
	release := s.Hold(addEdgeM)
	defer release()
	edges := make([]rociadb.EdgeInput, 30)
	for i := range edges {
		edges[i] = rociadb.EdgeInput{EdgeID: fmt.Sprintf("e%02d", i), From: "a", To: "a", Label: fmt.Sprintf("l%02d", i)}
	}
	done := make(chan error, 1)
	go func() { done <- c.AddEdges(context.Background(), graphTenant, graphName, edges) }()
	waitForCalls(t, s, addEdgeM, 10)
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if peak := s.MaxInFlight(addEdgeM); peak != 10 {
		t.Fatalf("peak in flight = %d, want exactly 10", peak)
	}
}

// The batch must abandon the rest of its work once one item fails. Every
// healthy call is held, so the scripted failure is the first call to end;
// it cancels the batch before its own slot frees, and the held calls end
// only through that cancellation, so no slot ever frees while the batch is
// live and no more than the first 10 calls can ever be made. A batch that
// ran to completion would make 64.
func TestAddEdgesAbandonsTheBatchAfterAFailure(t *testing.T) {
	const total = 64
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	putNodes(t, c, "a")
	edges := make([]rociadb.EdgeInput, total)
	for i := range edges {
		edges[i] = rociadb.EdgeInput{EdgeID: fmt.Sprintf("e%d", i), From: "a", To: "a", Label: fmt.Sprintf("knows%d", i)}
	}
	release := s.Hold(addEdgeM)
	defer release()
	s.FailNext(addEdgeM, 1, codes.Internal, "boom")
	// The held calls end only when the batch cancels them; the deadline turns a
	// regression into a failure instead of a hang.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	wantCode(t, c.AddEdges(ctx, graphTenant, graphName, edges), codes.Internal)
	if n := s.CallCount(addEdgeM); n > batchCap {
		t.Fatalf("%d edges were attempted, the bound is %d", n, batchCap)
	}
}

// Edges sharing an id are one sequential group: a failure on the first stops
// the group before its second call is ever sent.
func TestAddEdgesStopsAGroupAtItsFirstFailure(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	putNodes(t, c, "a")
	edges := make([]rociadb.EdgeInput, 8)
	for i := range edges {
		edges[i] = rociadb.EdgeInput{EdgeID: "same", From: "a", To: "a", Label: fmt.Sprintf("l%d", i)}
	}
	s.FailNext(addEdgeM, 1, codes.Internal, "boom")
	wantCode(t, c.AddEdges(context.Background(), graphTenant, graphName, edges), codes.Internal)
	if n := s.CallCount(addEdgeM); n != 1 {
		t.Fatalf("calls = %d, want exactly 1", n)
	}
}

// The error returned is the first failure, not the cancellation it caused in
// the calls still held in flight; the same bound of 10 as for edges proves
// the rest of the batch was cancelled.
func TestPutNodesReturnsTheFirstError(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	release := s.Hold(putNodeM)
	defer release()
	s.FailNext(putNodeM, 1, codes.PermissionDenied, "no")
	nodes := make([]rociadb.NodeInput, 64)
	for i := range nodes {
		nodes[i] = rociadb.NodeInput{NodeID: fmt.Sprintf("n:%02d", i), Value: i}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	wantCode(t, c.PutNodes(ctx, graphTenant, graphName, nodes), codes.PermissionDenied)
	if n := s.CallCount(putNodeM); n > batchCap {
		t.Fatalf("%d nodes were attempted, the bound is %d", n, batchCap)
	}
}

func TestBatchStopsWhenTheCallerCancels(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	release := s.Hold(putNodeM)
	defer release()
	nodes := make([]rociadb.NodeInput, 30)
	for i := range nodes {
		nodes[i] = rociadb.NodeInput{NodeID: fmt.Sprintf("n:%02d", i), Value: i}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.PutNodes(ctx, graphTenant, graphName, nodes) }()
	waitForCalls(t, s, putNodeM, 10)
	cancel()
	wantCode(t, <-done, codes.Canceled)
	if n := s.CallCount(putNodeM); n >= 30 {
		t.Fatalf("all %d nodes were attempted", n)
	}
}

func TestNeighborNodesOutReturnsOnePageWithPayloads(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	seedStar(t, c, 5)
	s.ClearRequests()
	ctx := context.Background()
	var names []string
	cursor := ""
	for first := true; ; first = false {
		page, err := c.NeighborNodesOut(ctx, graphTenant, graphName, "hub:1", "member", rociadb.Limit(2), cursor)
		if err != nil {
			t.Fatal(err)
		}
		if first {
			if len(page.Items) != 2 || page.Items[0].NodeID != "leaf:000" || page.Items[0].EdgeID != "edge-000" {
				t.Fatalf("first page = %+v", page.Items)
			}
			// Bounded by the limit: one neighbours call plus one GetNode
			// per neighbour on the page.
			if s.CallCount(neighborsOutM) != 1 || s.CallCount(getNodeM) != 2 {
				t.Fatalf("calls: %d neighbours, %d nodes", s.CallCount(neighborsOutM), s.CallCount(getNodeM))
			}
		}
		for _, n := range page.Items {
			var b nodeBody
			if err := n.Decode(&b); err != nil {
				t.Fatal(err)
			}
			names = append(names, b.Name)
		}
		if cursor = page.NextCursor; cursor == "" {
			break
		}
	}
	if strings.Join(names, ",") != "leaf-000,leaf-001,leaf-002,leaf-003,leaf-004" {
		t.Fatalf("the fan-out must keep the server's order: %v", names)
	}
}

func TestNeighborNodesInReadsTheIncomingIndex(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	seedStar(t, c, 3)
	page, err := c.NeighborNodesIn(context.Background(), graphTenant, graphName, "leaf:001", "member", rociadb.Limit(10), "")
	if err != nil || len(page.Items) != 1 || page.NextCursor != "" {
		t.Fatalf("%+v %v", page, err)
	}
	n := page.Items[0]
	var b nodeBody
	if n.NodeID != "hub:1" || n.EdgeID != "edge-001" || n.Decode(&b) != nil || b.Name != "hub" {
		t.Fatalf("neighbour %+v %+v", n, b)
	}
	wantKind(t, n.Decode(b), rociadb.KindDecode)
}

func TestNeighborHelpersFetchPayloads(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	seedStar(t, c, 3)
	s.ClearRequests()
	got, err := c.GetOutgoingNeighborNodes(context.Background(), graphTenant, graphName, "hub:1", "member")
	if err != nil || len(got) != 3 {
		t.Fatalf("%v %v", got, err)
	}
	for i, n := range got {
		var b nodeBody
		if err := n.Decode(&b); err != nil || b.Rank != i || n.NodeID != fmt.Sprintf("leaf:%03d", i) {
			t.Fatalf("neighbour %d = %+v %+v %v", i, n, b, err)
		}
	}
	in, err := c.GetIncomingNeighborNodes(context.Background(), graphTenant, graphName, "leaf:001", "member")
	if err != nil || len(in) != 1 || in[0].NodeID != "hub:1" {
		t.Fatalf("incoming %+v %v", in, err)
	}
	none, err := c.GetOutgoingNeighborNodes(context.Background(), graphTenant, graphName, "hub:1", "no-such-label")
	if err != nil || len(none) != 0 {
		t.Fatalf("unmatched label %v %v", none, err)
	}
	// Every GetNode asked for the right graph and tenant.
	for _, r := range s.Requests(getNodeM) {
		if m := r.Message.(*pb.GetNodeRequest); m.TenantId != graphTenant || m.Graph != graphName {
			t.Fatalf("GetNode = %v", m)
		}
	}
}

func TestGetOutgoingNeighborNodesAllPages(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	seedStar(t, c, 120)
	s.ClearRequests()
	got, err := c.GetOutgoingNeighborNodes(context.Background(), graphTenant, graphName, "hub:1", "member")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 120 || got[0].NodeID != "leaf:000" || got[119].NodeID != "leaf:119" {
		t.Fatalf("got %d neighbours", len(got))
	}
	for i, n := range got {
		if n.NodeID != fmt.Sprintf("leaf:%03d", i) {
			t.Fatalf("neighbour %d is %s: the order must be preserved", i, n.NodeID)
		}
	}
	reqs := s.Requests(neighborsOutM)
	if len(reqs) != 3 {
		t.Fatalf("120 neighbours at 50 per page need 3 requests, got %d", len(reqs))
	}
	for i, r := range reqs {
		m := r.Message.(*pb.NeighborsOutRequest)
		if m.Page.GetLimit() != 50 {
			t.Fatalf("page %d limit %d", i, m.Page.GetLimit())
		}
		if (i == 0) != (m.Page.GetCursor() == "") {
			t.Fatalf("page %d cursor %q", i, m.Page.GetCursor())
		}
	}
	if s.CallCount(getNodeM) != 120 {
		t.Fatalf("GetNode calls = %d", s.CallCount(getNodeM))
	}
	if peak := s.MaxInFlight(getNodeM); peak > 10 {
		t.Fatalf("peak GetNode in flight = %d", peak)
	}
}

func TestGetIncomingNeighborNodesAllPages(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	putNodes(t, c, "sink")
	ctx := context.Background()
	const n = 105
	nodes := make([]rociadb.NodeInput, n)
	edges := make([]rociadb.EdgeInput, n)
	for i := 0; i < n; i++ {
		nodes[i] = rociadb.NodeInput{NodeID: fmt.Sprintf("src:%03d", i), Value: i}
		edges[i] = rociadb.EdgeInput{EdgeID: fmt.Sprintf("e%03d", i), From: fmt.Sprintf("src:%03d", i), To: "sink", Label: "feeds"}
	}
	if err := c.PutNodes(ctx, graphTenant, graphName, nodes); err != nil {
		t.Fatal(err)
	}
	if err := c.AddEdges(ctx, graphTenant, graphName, edges); err != nil {
		t.Fatal(err)
	}
	s.ClearRequests()
	got, err := c.GetIncomingNeighborNodes(ctx, graphTenant, graphName, "sink", "feeds")
	if err != nil || len(got) != n {
		t.Fatalf("%d neighbours, %v", len(got), err)
	}
	if s.CallCount(neighborsInM) != 3 {
		t.Fatalf("neighbour pages = %d", s.CallCount(neighborsInM))
	}
}

func TestNeighborFanOutIsBoundedAndBlamesItsOperation(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	seedStar(t, c, 25)
	s.ClearRequests()
	release := s.Hold(getNodeM)
	defer release()
	done := make(chan error, 1)
	go func() {
		_, err := c.NeighborNodesOut(context.Background(), graphTenant, graphName, "hub:1", "member", rociadb.Limit(25), "")
		done <- err
	}()
	waitForCalls(t, s, getNodeM, 10)
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if peak := s.MaxInFlight(getNodeM); peak != 10 {
		t.Fatalf("peak = %d, want exactly 10", peak)
	}
}

func TestNeighborNodesFailTheWholePageWhenOneNodeFails(t *testing.T) {
	// One of the three GetNode calls answers NOT_FOUND, as a neighbour whose
	// node vanished between the two calls would. The page is decoded as a
	// unit, so the read fails instead of returning a short page.
	//
	// Each variant gets a server of its own: the fan-out cancels the two
	// healthy calls once the third fails, and a cancelled call can still
	// reach the server afterwards and consume a failure scripted for the
	// next variant.
	newFailing := func(t *testing.T) *rociadb.Client {
		s := testharness.NewServer(t)
		c := plainClient(t, s)
		seedStar(t, c, 3)
		s.FailNext(getNodeM, 1, codes.NotFound, "gone")
		return c
	}
	t.Run("page", func(t *testing.T) {
		c := newFailing(t)
		page, err := c.NeighborNodesOut(context.Background(), graphTenant, graphName, "hub:1", "member", rociadb.Limit(3), "")
		if !rociadb.IsNotFound(err) || page != nil {
			t.Fatalf("page %v, err %v", page, err)
		}
		if !strings.Contains(err.Error(), "failed to get neighbor node") {
			t.Fatalf("the fan-out must name its own operation: %v", err)
		}
	})
	t.Run("all pages", func(t *testing.T) {
		c := newFailing(t)
		if _, err := c.GetOutgoingNeighborNodes(context.Background(), graphTenant, graphName, "hub:1", "member"); !rociadb.IsNotFound(err) {
			t.Fatalf("all-pages variant: %v", err)
		}
	})
}

func TestListGraphsAndListNodes(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	seedStar(t, c, 5)
	if err := c.PutNode(context.Background(), graphTenant, "other", "n:1", map[string]int{}, rociadb.WriteOptions{}); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	graphs, err := c.ListGraphs(ctx, graphTenant, nil, "")
	if err != nil || strings.Join(graphs.Items, ",") != "catalog,other" || graphs.NextCursor != "" {
		t.Fatalf("graphs %+v %v", graphs, err)
	}
	one, err := c.ListGraphs(ctx, graphTenant, rociadb.Limit(1), "")
	if err != nil || len(one.Items) != 1 || one.NextCursor == "" {
		t.Fatalf("first graph page %+v %v", one, err)
	}
	rest, err := c.ListGraphs(ctx, graphTenant, rociadb.Limit(1), one.NextCursor)
	if err != nil || strings.Join(rest.Items, ",") != "other" || rest.NextCursor != "" {
		t.Fatalf("second graph page %+v %v", rest, err)
	}

	var ids []string
	cursor := ""
	for pages := 0; ; pages++ {
		if pages > 6 {
			t.Fatal("runaway pagination")
		}
		page, err := c.ListNodes(ctx, graphTenant, graphName, rociadb.Limit(2), cursor)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, page.Items...)
		if cursor = page.NextCursor; cursor == "" {
			break
		}
	}
	if strings.Join(ids, ",") != "hub:1,leaf:000,leaf:001,leaf:002,leaf:003,leaf:004" {
		t.Fatalf("nodes %v", ids)
	}
	// An unknown graph is an empty page, never NOT_FOUND.
	unknown, err := c.ListNodes(ctx, graphTenant, "no-such-graph", nil, "")
	if err != nil || len(unknown.Items) != 0 || unknown.NextCursor != "" {
		t.Fatalf("unknown graph %+v %v", unknown, err)
	}
}

func TestGraphZeroLimitsRejectedBeforeSending(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	ctx := context.Background()
	zero := rociadb.Limit(0)
	_, e1 := c.NeighborsOut(ctx, graphTenant, graphName, "a", "l", zero, "")
	_, e2 := c.NeighborsIn(ctx, graphTenant, graphName, "a", "l", zero, "")
	_, e3 := c.ListGraphs(ctx, graphTenant, zero, "")
	_, e4 := c.ListNodes(ctx, graphTenant, graphName, zero, "")
	_, e5 := c.NeighborNodesOut(ctx, graphTenant, graphName, "a", "l", zero, "")
	_, e6 := c.NeighborNodesIn(ctx, graphTenant, graphName, "a", "l", zero, "")
	for _, err := range []error{e1, e2, e3, e4, e5, e6} {
		wantKind(t, err, rociadb.KindValidation)
	}
	for _, m := range []string{neighborsOutM, neighborsInM, "/rocia.v1.GraphService/ListGraphs", "/rocia.v1.GraphService/ListNodes"} {
		if s.CallCount(m) != 0 {
			t.Fatalf("%s was called", m)
		}
	}
}

func TestGraphCallsAfterCloseFail(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	_ = c.Close()
	ctx := context.Background()
	var out int
	wantKind(t, c.GetNode(ctx, graphTenant, graphName, "n", &out), rociadb.KindConnection)
	wantKind(t, c.PutNodes(ctx, graphTenant, graphName, []rociadb.NodeInput{{NodeID: "n", Value: 1}}), rociadb.KindConnection)
	_, err := c.GetOutgoingNeighborNodes(ctx, graphTenant, graphName, "n", "l")
	wantKind(t, err, rociadb.KindConnection)
}
