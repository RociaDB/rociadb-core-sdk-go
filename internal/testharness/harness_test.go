package testharness

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"
)

const (
	putDoc    = "/rocia.v1.DocumentService/PutDoc"
	getDoc    = "/rocia.v1.DocumentService/GetDoc"
	listDoc   = "/rocia.v1.DocumentService/ListDoc"
	upload    = "/rocia.v1.FileService/Upload"
	download  = "/rocia.v1.FileService/Download"
	listTenID = "/rocia.v1.TenantService/ListTenants"
)

// conn dials the harness with a plaintext loopback connection.
func conn(t *testing.T, s *Server) *grpc.ClientConn {
	t.Helper()
	cc, err := grpc.NewClient(strings.TrimPrefix(s.Addr(), "http://"),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return cc
}

func bearer(token string) context.Context {
	return metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+token)
}

func wantCode(t *testing.T, err error, code codes.Code) {
	t.Helper()
	if got := status.Code(err); got != code {
		t.Fatalf("code = %v (%v), want %v", got, err, code)
	}
}

func limit(n uint32) *uint32 { return &n }

func TestHarnessRoundTrip(t *testing.T) {
	s := NewServer(t)
	if !strings.HasPrefix(s.Addr(), "http://127.0.0.1:") {
		t.Fatalf("Addr() = %q", s.Addr())
	}
	docs := pb.NewDocumentServiceClient(conn(t, s))
	ctx := bearer("token-1")

	body := []byte(`{"name":"Ada"}`)
	if _, err := docs.PutDoc(ctx, &pb.PutDocRequest{TenantId: "t", Collection: "c", Id: "1", Json: body}); err != nil {
		t.Fatalf("PutDoc: %v", err)
	}
	got, err := docs.GetDoc(ctx, &pb.GetDocRequest{TenantId: "t", Collection: "c", Id: "1"})
	if err != nil {
		t.Fatalf("GetDoc: %v", err)
	}
	if !bytes.Equal(got.Json, body) {
		t.Fatalf("GetDoc json = %s, want %s", got.Json, body)
	}

	s.FailNext(getDoc, 1, codes.Aborted, "busy")
	var trailer metadata.MD
	_, err = docs.GetDoc(ctx, &pb.GetDocRequest{TenantId: "t", Collection: "c", Id: "1"}, grpc.Trailer(&trailer))
	wantCode(t, err, codes.Aborted)
	if r := trailer.Get("reason"); len(r) != 1 || r[0] != "conflict" {
		t.Fatalf("reason trailer = %v, want [conflict]", r)
	}
	if _, err := docs.GetDoc(ctx, &pb.GetDocRequest{TenantId: "t", Collection: "c", Id: "1"}); err != nil {
		t.Fatalf("GetDoc after scripted failure: %v", err)
	}

	reqs := s.Requests(getDoc)
	if len(reqs) != 3 {
		t.Fatalf("recorded %d GetDoc calls, want 3", len(reqs))
	}
	for _, r := range reqs {
		if r.Authorization != "Bearer token-1" {
			t.Fatalf("Authorization = %q", r.Authorization)
		}
		if r.Message.(*pb.GetDocRequest).GetId() != "1" {
			t.Fatalf("recorded message = %v", r.Message)
		}
	}
	if put := s.Requests(putDoc); len(put) != 1 || !bytes.Equal(put[0].Message.(*pb.PutDocRequest).Json, body) {
		t.Fatalf("PutDoc record = %v", put)
	}
}

func TestRecordedMessagesAreCopies(t *testing.T) {
	s := NewServer(t)
	docs := pb.NewDocumentServiceClient(conn(t, s))
	if _, err := docs.PutDoc(context.Background(), &pb.PutDocRequest{TenantId: "t", Collection: "c", Id: "1", Json: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	first := s.Requests(putDoc)[0].Message.(*pb.PutDocRequest)
	first.Id = "mutated"
	if got := s.Requests(putDoc)[0].Message.(*pb.PutDocRequest).Id; got != "1" {
		t.Fatalf("record mutated through a returned copy: %q", got)
	}
	if got := s.Requests(putDoc)[0].Authorization; got != "" {
		t.Fatalf("Authorization without a header = %q, want empty", got)
	}
}

func TestFailNextWithReason(t *testing.T) {
	s := NewServer(t)
	docs := pb.NewDocumentServiceClient(conn(t, s))
	s.FailNextWithReason(getDoc, 2, codes.FailedPrecondition, "nope", "quota_exceeded")
	for i := 0; i < 2; i++ {
		var trailer metadata.MD
		_, err := docs.GetDoc(context.Background(), &pb.GetDocRequest{TenantId: "t", Collection: "c", Id: "x"}, grpc.Trailer(&trailer))
		wantCode(t, err, codes.FailedPrecondition)
		if status.Convert(err).Message() != "nope" {
			t.Fatalf("message = %q", status.Convert(err).Message())
		}
		if r := trailer.Get("reason"); len(r) != 1 || r[0] != "quota_exceeded" {
			t.Fatalf("reason = %v", r)
		}
	}
	// Then the store answers: the document does not exist.
	var trailer metadata.MD
	_, err := docs.GetDoc(context.Background(), &pb.GetDocRequest{TenantId: "t", Collection: "c", Id: "x"}, grpc.Trailer(&trailer))
	wantCode(t, err, codes.NotFound)
	if r := trailer.Get("reason"); len(r) != 1 || r[0] != "not_found" {
		t.Fatalf("reason = %v", r)
	}

	// A code the server never produces itself carries no reason.
	s.FailNext(getDoc, 1, codes.Unavailable, "down")
	trailer = nil
	_, err = docs.GetDoc(context.Background(), &pb.GetDocRequest{}, grpc.Trailer(&trailer))
	wantCode(t, err, codes.Unavailable)
	if r := trailer.Get("reason"); len(r) != 0 {
		t.Fatalf("UNAVAILABLE carried reason %v", r)
	}
}

func TestRequireToken(t *testing.T) {
	s := NewServer(t)
	tenants := pb.NewTenantServiceClient(conn(t, s))
	s.RequireToken("token-2")
	s.FailNext(listTenID, 1, codes.Internal, "boom")

	_, err := tenants.ListTenants(bearer("token-1"), &pb.ListTenantsRequest{})
	wantCode(t, err, codes.Unauthenticated)
	_, err = tenants.ListTenants(context.Background(), &pb.ListTenantsRequest{})
	wantCode(t, err, codes.Unauthenticated)
	// A rejected token did not consume the scripted failure.
	_, err = tenants.ListTenants(bearer("token-2"), &pb.ListTenantsRequest{})
	wantCode(t, err, codes.Internal)
	if _, err := tenants.ListTenants(bearer("token-2"), &pb.ListTenantsRequest{}); err != nil {
		t.Fatalf("accepted token: %v", err)
	}
	if n := len(s.Requests(listTenID)); n != 4 {
		t.Fatalf("recorded %d calls, want 4 (rejected ones too)", n)
	}
}

func TestDelayHonoursDeadline(t *testing.T) {
	s := NewServer(t)
	docs := pb.NewDocumentServiceClient(conn(t, s))
	s.Delay(getDoc, time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := docs.GetDoc(ctx, &pb.GetDocRequest{})
	wantCode(t, err, codes.DeadlineExceeded)
	if time.Since(start) > 900*time.Millisecond {
		t.Fatalf("deadline not honoured")
	}
}

func TestMaxInFlight(t *testing.T) {
	s := NewServer(t)
	docs := pb.NewDocumentServiceClient(conn(t, s))
	release := s.Hold(putDoc)
	defer release()
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := docs.PutDoc(context.Background(), &pb.PutDocRequest{TenantId: "t", Collection: "c", Id: "x"}); err != nil {
				t.Error(err)
			}
		}()
	}
	// Every call is parked in the server until released, so once all four
	// have arrived they are all in flight at once.
	deadline := time.Now().Add(10 * time.Second)
	for s.CallCount(putDoc) < 4 {
		if time.Now().After(deadline) {
			t.Fatalf("only %d calls arrived", s.CallCount(putDoc))
		}
		time.Sleep(time.Millisecond)
	}
	if got := s.MaxInFlight(putDoc); got != 4 {
		t.Fatalf("MaxInFlight while held = %d, want 4", got)
	}
	release()
	wg.Wait()
	if got := s.MaxInFlight(putDoc); got != 4 {
		t.Fatalf("MaxInFlight = %d, want 4", got)
	}
	if got := s.MaxInFlight(getDoc); got != 0 {
		t.Fatalf("MaxInFlight(GetDoc) = %d, want 0", got)
	}
}

// A call that takes a scripted failure is never held: it fails at once while
// every other call of the method stays parked. The batch tests rely on this,
// and without it they would hang instead of failing.
func TestScriptedFailureIsNotHeld(t *testing.T) {
	s := NewServer(t)
	docs := pb.NewDocumentServiceClient(conn(t, s))
	defer s.Hold(getDoc)()
	s.FailNext(getDoc, 1, codes.Internal, "boom")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	_, err := docs.GetDoc(ctx, &pb.GetDocRequest{})
	wantCode(t, err, codes.Internal)
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("the failing call took %v: it was held", d)
	}
}

func TestHoldHonoursDeadline(t *testing.T) {
	s := NewServer(t)
	docs := pb.NewDocumentServiceClient(conn(t, s))
	defer s.Hold(getDoc)()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := docs.GetDoc(ctx, &pb.GetDocRequest{})
	wantCode(t, err, codes.DeadlineExceeded)
}

func TestJSONNumberKinds(t *testing.T) {
	s := NewServer(t)
	docs := pb.NewDocumentServiceClient(conn(t, s))
	ctx := context.Background()
	for _, d := range []struct{ id, json string }{
		{"int", `{"n":1}`},
		{"float", `{"n":1.0}`},
		{"big1", `{"n":9007199254740993}`},
		{"big2", `{"n":9007199254740992}`},
		{"neg", `{"n":-1}`},
		{"arr", `{"n":[1,2.5]}`},
	} {
		if _, err := docs.PutDoc(ctx, &pb.PutDocRequest{TenantId: "t", Collection: "c", Id: d.id, Json: []byte(d.json)}); err != nil {
			t.Fatal(err)
		}
	}
	find := func(value string) string {
		t.Helper()
		r, err := docs.FindByField(ctx, &pb.FindByFieldRequest{TenantId: "t", Collection: "c", Field: "n", ValueJson: []byte(value)})
		if err != nil {
			t.Fatalf("FindByField(%s): %v", value, err)
		}
		return strings.Join(r.Ids, ",")
	}
	for value, want := range map[string]string{
		`1`:                "int",
		`1.0`:              "float",
		`1.00`:             "float",
		`1e0`:              "float",
		`-1`:               "neg",
		`9007199254740993`: "big1",
		`9007199254740992`: "big2",
		`[1,2.5]`:          "arr",
		`[1.0,2.5]`:        "",
	} {
		if got := find(value); got != want {
			t.Errorf("FindByField(%s) = %q, want %q", value, got, want)
		}
	}
	_, err := docs.FindByField(ctx, &pb.FindByFieldRequest{TenantId: "t", Collection: "c", Field: "n", ValueJson: []byte(`1 2`)})
	wantCode(t, err, codes.InvalidArgument)

	// IN follows the same rule; sorting still compares numbers numerically
	// across kinds.
	q, err := docs.QueryDoc(ctx, &pb.QueryDocRequest{
		TenantId: "t", Collection: "c",
		Filters: []*pb.QueryFilter{{Field: "n", Operator: pb.QueryOperator_QUERY_OPERATOR_IN, ValuesJson: [][]byte{[]byte(`1`), []byte(`-1`), []byte(`9007199254740993`)}}},
		Sort:    []*pb.QuerySort{{Field: "n", Direction: pb.SortDirection_SORT_DIRECTION_ASC}},
	})
	if err != nil || strings.Join(q.Ids, ",") != "neg,int,big1" {
		t.Fatalf("QueryDoc = %v, %v", q, err)
	}
}

func TestDocumentListingsAndPagination(t *testing.T) {
	s := NewServer(t)
	docs := pb.NewDocumentServiceClient(conn(t, s))
	ctx := context.Background()
	for _, d := range []struct{ id, json string }{
		{"a", `{"n":3,"tag":"Red Fox"}`}, {"b", `{"n":1,"tag":"blue"}`}, {"c", `{"n":2,"tag":"red"}`},
	} {
		if _, err := docs.PutDoc(ctx, &pb.PutDocRequest{TenantId: "t", Collection: "c", Id: d.id, Json: []byte(d.json)}); err != nil {
			t.Fatal(err)
		}
	}
	page1, err := docs.ListDoc(ctx, &pb.ListDocRequest{TenantId: "t", Collection: "c", Page: &pb.PageRequest{Limit: limit(2)}})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(page1.Ids, ",") != "a,b" || page1.TotalCount != 3 || page1.Page.NextCursor != "b" {
		t.Fatalf("page1 = %v", page1)
	}
	page2, err := docs.ListDoc(ctx, &pb.ListDocRequest{TenantId: "t", Collection: "c", Page: &pb.PageRequest{Limit: limit(2), Cursor: "b"}})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(page2.Ids, ",") != "c" || page2.Page.NextCursor != "" || string(page2.Json[0]) != `{"n":2,"tag":"red"}` {
		t.Fatalf("page2 = %v", page2)
	}
	_, err = docs.ListDoc(ctx, &pb.ListDocRequest{TenantId: "t", Collection: "c", Page: &pb.PageRequest{Cursor: "zz"}})
	wantCode(t, err, codes.InvalidArgument)
	_, err = docs.ListDoc(ctx, &pb.ListDocRequest{TenantId: "t", Collection: "c", Page: &pb.PageRequest{Limit: limit(0)}})
	wantCode(t, err, codes.InvalidArgument)

	found, err := docs.FindByField(ctx, &pb.FindByFieldRequest{TenantId: "t", Collection: "c", Field: "n", ValueJson: []byte(`1`)})
	if err != nil || strings.Join(found.Ids, ",") != "b" || found.TotalCount != 1 {
		t.Fatalf("FindByField = %v, %v", found, err)
	}
	_, err = docs.FindByField(ctx, &pb.FindByFieldRequest{TenantId: "t", Collection: "c", Field: "n", ValueJson: []byte(`{`)})
	wantCode(t, err, codes.InvalidArgument)

	q, err := docs.QueryDoc(ctx, &pb.QueryDocRequest{
		TenantId: "t", Collection: "c",
		Filters: []*pb.QueryFilter{{Field: "tag", Operator: pb.QueryOperator_QUERY_OPERATOR_CONTAINS, ValuesJson: [][]byte{[]byte(`"RED"`)}}},
		Sort:    []*pb.QuerySort{{Field: "n", Direction: pb.SortDirection_SORT_DIRECTION_DESC}},
	})
	if err != nil || strings.Join(q.Ids, ",") != "a,c" || q.TotalCount != 2 {
		t.Fatalf("QueryDoc = %v, %v", q, err)
	}
	q, err = docs.QueryDoc(ctx, &pb.QueryDocRequest{
		TenantId: "t", Collection: "c",
		Filters: []*pb.QueryFilter{{Field: "n", Operator: pb.QueryOperator_QUERY_OPERATOR_IN, ValuesJson: [][]byte{[]byte(`1`), []byte(`2`)}}},
		Sort:    []*pb.QuerySort{{Field: "n", Direction: pb.SortDirection_SORT_DIRECTION_ASC}},
	})
	if err != nil || strings.Join(q.Ids, ",") != "b,c" {
		t.Fatalf("QueryDoc IN = %v, %v", q, err)
	}
	_, err = docs.QueryDoc(ctx, &pb.QueryDocRequest{TenantId: "t", Collection: "c", Filters: []*pb.QueryFilter{{Field: "n"}}})
	wantCode(t, err, codes.InvalidArgument)

	cols, err := docs.ListCollections(ctx, &pb.ListCollectionsRequest{TenantId: "t"})
	if err != nil || len(cols.Collections) != 1 || cols.Collections[0].Collection != "c" || cols.Collections[0].Count != 3 {
		t.Fatalf("ListCollections = %v, %v", cols, err)
	}

	// Deletes are idempotent; tenants register on every write.
	for i := 0; i < 2; i++ {
		if _, err := docs.DeleteDoc(ctx, &pb.DeleteDocRequest{TenantId: "u", Collection: "c", Id: "a"}); err != nil {
			t.Fatal(err)
		}
	}
	ten, err := pb.NewTenantServiceClient(conn(t, s)).ListTenants(ctx, &pb.ListTenantsRequest{})
	if err != nil || strings.Join(ten.TenantIds, ",") != "t,u" {
		t.Fatalf("ListTenants = %v, %v", ten, err)
	}
}

func TestRequestIDDeduplication(t *testing.T) {
	s := NewServer(t)
	docs := pb.NewDocumentServiceClient(conn(t, s))
	ctx := context.Background()
	put := func(id, json, key string) {
		t.Helper()
		if _, err := docs.PutDoc(ctx, &pb.PutDocRequest{TenantId: "t", Collection: "c", Id: id, Json: []byte(json), RequestId: key}); err != nil {
			t.Fatal(err)
		}
	}
	get := func(id string) string {
		t.Helper()
		r, err := docs.GetDoc(ctx, &pb.GetDocRequest{TenantId: "t", Collection: "c", Id: id})
		if err != nil {
			t.Fatal(err)
		}
		return string(r.Json)
	}
	put("1", `{"v":1}`, "k")
	put("1", `{"v":2}`, "k") // replay: absorbed
	if got := get("1"); got != `{"v":1}` {
		t.Fatalf("replay applied: %s", got)
	}
	put("2", `{"v":3}`, "k") // same key, other target: applied
	if got := get("2"); got != `{"v":3}` {
		t.Fatalf("other target absorbed: %s", got)
	}
	put("1", `{"v":4}`, "") // no key: applied
	if got := get("1"); got != `{"v":4}` {
		t.Fatalf("keyless write absorbed: %s", got)
	}
	// A rejected call burns no key.
	s.FailNext(putDoc, 1, codes.Internal, "x")
	_, err := docs.PutDoc(ctx, &pb.PutDocRequest{TenantId: "t", Collection: "c", Id: "3", Json: []byte(`{"v":5}`), RequestId: "k3"})
	wantCode(t, err, codes.Internal)
	put("3", `{"v":5}`, "k3")
	if got := get("3"); got != `{"v":5}` {
		t.Fatalf("retry after failure absorbed: %s", got)
	}
}

func TestGraph(t *testing.T) {
	s := NewServer(t)
	g := pb.NewGraphServiceClient(conn(t, s))
	ctx := context.Background()
	for _, n := range []string{"a", "b", "c"} {
		if _, err := g.PutNode(ctx, &pb.PutNodeRequest{TenantId: "t", Graph: "g", NodeId: n, Json: []byte(`{}`)}); err != nil {
			t.Fatal(err)
		}
	}
	_, err := g.AddEdge(ctx, &pb.AddEdgeRequest{TenantId: "t", Graph: "g", EdgeId: "e0", From: "a", To: "missing", Label: "knows", RequestId: "k"})
	wantCode(t, err, codes.NotFound)
	for _, e := range []struct{ id, from, to string }{{"e1", "a", "b"}, {"e2", "a", "c"}, {"e3", "c", "b"}} {
		if _, err := g.AddEdge(ctx, &pb.AddEdgeRequest{TenantId: "t", Graph: "g", EdgeId: e.id, From: e.from, To: e.to, Label: "knows"}); err != nil {
			t.Fatal(err)
		}
	}
	_, err = g.AddEdge(ctx, &pb.AddEdgeRequest{TenantId: "t", Graph: "g", EdgeId: "e9", From: "a", To: "b", Label: "knows"})
	wantCode(t, err, codes.AlreadyExists)
	// The edge holding the triplet may be rewritten.
	if _, err := g.AddEdge(ctx, &pb.AddEdgeRequest{TenantId: "t", Graph: "g", EdgeId: "e1", From: "a", To: "b", Label: "knows", Json: []byte(`{"w":1}`)}); err != nil {
		t.Fatal(err)
	}
	e, err := g.GetEdge(ctx, &pb.GetEdgeRequest{TenantId: "t", Graph: "g", EdgeId: "e1"})
	if err != nil || e.From != "a" || e.To != "b" || string(e.Json) != `{"w":1}` {
		t.Fatalf("GetEdge = %v, %v", e, err)
	}
	out, err := g.NeighborsOut(ctx, &pb.NeighborsOutRequest{TenantId: "t", Graph: "g", From: "a", Label: "knows", Page: &pb.PageRequest{Limit: limit(1)}})
	if err != nil || len(out.Neighbors) != 1 || out.Neighbors[0].NodeId != "b" || out.Neighbors[0].EdgeId != "e1" || out.Page.NextCursor != "e1" {
		t.Fatalf("NeighborsOut = %v, %v", out, err)
	}
	in, err := g.NeighborsIn(ctx, &pb.NeighborsInRequest{TenantId: "t", Graph: "g", To: "b", Label: "knows"})
	if err != nil || len(in.Neighbors) != 2 || in.Neighbors[1].NodeId != "c" {
		t.Fatalf("NeighborsIn = %v, %v", in, err)
	}
	if _, err := g.DeleteEdge(ctx, &pb.DeleteEdgeRequest{TenantId: "t", Graph: "g", EdgeId: "nope"}); err != nil {
		t.Fatalf("idempotent DeleteEdge: %v", err)
	}
	nodes, err := g.ListNodes(ctx, &pb.ListNodesRequest{TenantId: "t", Graph: "g"})
	if err != nil || strings.Join(nodes.NodeIds, ",") != "a,b,c" {
		t.Fatalf("ListNodes = %v, %v", nodes, err)
	}
	empty, err := g.ListNodes(ctx, &pb.ListNodesRequest{TenantId: "t", Graph: "unknown"})
	if err != nil || len(empty.NodeIds) != 0 {
		t.Fatalf("ListNodes(unknown) = %v, %v", empty, err)
	}
	graphs, err := g.ListGraphs(ctx, &pb.ListGraphsRequest{TenantId: "t"})
	if err != nil || strings.Join(graphs.Graphs, ",") != "g" {
		t.Fatalf("ListGraphs = %v, %v", graphs, err)
	}
	if _, err := g.GetNode(ctx, &pb.GetNodeRequest{TenantId: "t", Graph: "g", NodeId: "zz"}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetNode missing = %v", err)
	}
}

func uploadFile(ctx context.Context, f pb.FileServiceClient, head *pb.UploadRequest, data []byte, chunk int) error {
	stream, err := f.Upload(ctx)
	if err != nil {
		return err
	}
	first := true
	for off := 0; off < len(data) || first; off += chunk {
		end := min(off+chunk, len(data))
		msg := &pb.UploadRequest{Chunk: data[off:end]}
		if first {
			msg = proto.Clone(head).(*pb.UploadRequest)
			msg.Chunk = data[off:end]
			first = false
		}
		if err := stream.Send(msg); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return err
		}
	}
	_, err = stream.CloseAndRecv()
	return err
}

func readAll(t *testing.T, stream grpc.ServerStreamingClient[pb.DownloadResponse]) ([]byte, []int, error) {
	t.Helper()
	var out []byte
	var sizes []int
	for {
		m, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return out, sizes, nil
		}
		if err != nil {
			return out, sizes, err
		}
		out = append(out, m.Chunk...)
		sizes = append(sizes, len(m.Chunk))
	}
}

func TestFiles(t *testing.T) {
	s := NewServer(t)
	f := pb.NewFileServiceClient(conn(t, s))
	ctx := context.Background()
	data := Payload(200_000)
	sum := sha256.Sum256(data)
	head := &pb.UploadRequest{TenantId: "t", Bucket: "b", FileId: "f", SizeBytes: uint64(len(data)), ContentType: "application/octet-stream", Checksum: sum[:], RequestId: "u1"}

	if err := uploadFile(ctx, f, head, data, 100_000); err != nil {
		t.Fatalf("Upload: %v", err)
	}
	if recs := s.Requests(upload); len(recs) != 2 || recs[0].Message.(*pb.UploadRequest).FileId != "f" || len(recs[1].Message.(*pb.UploadRequest).Chunk) != 100_000 {
		t.Fatalf("upload records = %d", len(recs))
	}
	if s.CallCount(upload) != 1 {
		t.Fatalf("CallCount(Upload) = %d", s.CallCount(upload))
	}
	st, err := f.Stat(ctx, &pb.StatRequest{TenantId: "t", Bucket: "b", FileId: "f"})
	if err != nil {
		t.Fatal(err)
	}
	want := FormatTimestamp(NthWriteTime(1))
	if st.SizeBytes != uint64(len(data)) || !bytes.Equal(st.Checksum, sum[:]) || st.CreatedAt != want || st.UpdatedAt != want || st.CreatedAt != "2024-01-01T00:00:01Z" {
		t.Fatalf("Stat = %v", st)
	}

	// A replay is absorbed and does not advance the clock; a replacement keeps created_at.
	if err := uploadFile(ctx, f, head, data, 100_000); err != nil {
		t.Fatal(err)
	}
	head2 := proto.Clone(head).(*pb.UploadRequest)
	head2.RequestId = "u2"
	if err := uploadFile(ctx, f, head2, data, 100_000); err != nil {
		t.Fatal(err)
	}
	st, _ = f.Stat(ctx, &pb.StatRequest{TenantId: "t", Bucket: "b", FileId: "f"})
	if st.CreatedAt != "2024-01-01T00:00:01Z" || st.UpdatedAt != "2024-01-01T00:00:02Z" {
		t.Fatalf("replacement timestamps = %s / %s", st.CreatedAt, st.UpdatedAt)
	}

	stream, err := f.Download(ctx, &pb.DownloadRequest{TenantId: "t", Bucket: "b", FileId: "f"})
	if err != nil {
		t.Fatal(err)
	}
	got, sizes, err := readAll(t, stream)
	if err != nil || !bytes.Equal(got, data) || sizes[0] != DownloadChunkSize {
		t.Fatalf("download: %v, %d bytes, sizes %v", err, len(got), sizes)
	}

	bad := proto.Clone(head).(*pb.UploadRequest)
	bad.RequestId, bad.Checksum = "", sum[:31]
	wantCode(t, uploadFile(ctx, f, bad, data, 100_000), codes.InvalidArgument)
	bad = proto.Clone(head).(*pb.UploadRequest)
	bad.RequestId, bad.SizeBytes = "", 1
	wantCode(t, uploadFile(ctx, f, bad, data, 100_000), codes.InvalidArgument)
	bad = proto.Clone(head).(*pb.UploadRequest)
	bad.RequestId, bad.CreatedAt = "", "2020-01-01T00:00:00Z"
	wantCode(t, uploadFile(ctx, f, bad, data, 100_000), codes.InvalidArgument)
	big := Payload(MaxUploadChunk + 1)
	bad = proto.Clone(head).(*pb.UploadRequest)
	bad.RequestId, bad.SizeBytes = "", uint64(len(big))
	wantCode(t, uploadFile(ctx, f, bad, big, len(big)), codes.InvalidArgument)

	// Caller-supplied dates are stored as written.
	dated := proto.Clone(head).(*pb.UploadRequest)
	dated.FileId, dated.RequestId, dated.CreatedAt, dated.UpdatedAt = "g", "", "2020-01-01T00:00:00Z", "2021-01-01T00:00:00Z"
	if err := uploadFile(ctx, f, dated, data, 100_000); err != nil {
		t.Fatal(err)
	}
	st, _ = f.Stat(ctx, &pb.StatRequest{TenantId: "t", Bucket: "b", FileId: "g"})
	if st.CreatedAt != "2020-01-01T00:00:00Z" || st.UpdatedAt != "2021-01-01T00:00:00Z" {
		t.Fatalf("dated Stat = %v", st)
	}

	files, err := f.ListFiles(ctx, &pb.ListFilesRequest{TenantId: "t", Bucket: "b"})
	if err != nil || strings.Join(files.FileIds, ",") != "f,g" {
		t.Fatalf("ListFiles = %v, %v", files, err)
	}
	buckets, err := f.ListBuckets(ctx, &pb.ListBucketsRequest{TenantId: "t"})
	if err != nil || strings.Join(buckets.Buckets, ",") != "b" {
		t.Fatalf("ListBuckets = %v, %v", buckets, err)
	}
	for i := 0; i < 2; i++ {
		if _, err := f.Delete(ctx, &pb.DeleteRequest{TenantId: "t", Bucket: "b", FileId: "g"}); err != nil {
			t.Fatal(err)
		}
	}
	_, err = f.Stat(ctx, &pb.StatRequest{TenantId: "t", Bucket: "b", FileId: "g"})
	wantCode(t, err, codes.NotFound)
	stream, _ = f.Download(ctx, &pb.DownloadRequest{TenantId: "t", Bucket: "b", FileId: "g"})
	_, _, err = readAll(t, stream)
	wantCode(t, err, codes.NotFound)
}

func TestFileFaultsAndCorruption(t *testing.T) {
	s := NewServer(t)
	f := pb.NewFileServiceClient(conn(t, s))
	ctx := context.Background()
	data := Payload(3*DownloadChunkSize + 10)
	sum := sha256.Sum256(data)
	head := &pb.UploadRequest{TenantId: "t", Bucket: "b", FileId: "f", SizeBytes: uint64(len(data)), Checksum: sum[:]}
	if err := uploadFile(ctx, f, head, data, MaxUploadChunk); err != nil {
		t.Fatal(err)
	}

	s.FailDownloadAfterChunks(2, codes.Internal)
	stream, err := f.Download(ctx, &pb.DownloadRequest{TenantId: "t", Bucket: "b", FileId: "f"})
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := readAll(t, stream)
	wantCode(t, err, codes.Internal)
	if len(got) != 2*DownloadChunkSize {
		t.Fatalf("received %d bytes before the failure", len(got))
	}

	s.DelayDownloadChunks(30 * time.Millisecond)
	start := time.Now()
	stream, _ = f.Download(ctx, &pb.DownloadRequest{TenantId: "t", Bucket: "b", FileId: "f"})
	if got, _, err = readAll(t, stream); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("delayed download: %v", err)
	}
	if time.Since(start) < 100*time.Millisecond {
		t.Fatalf("chunks were not delayed")
	}
	s.DelayDownloadChunks(0)

	s.FailUploadBeforeReading(codes.ResourceExhausted)
	wantCode(t, uploadFile(ctx, f, head, data, MaxUploadChunk), codes.ResourceExhausted)

	s.CorruptStoredBytes("t", "b", "f")
	s.CorruptStoredChecksum("t", "b", "f")
	s.DropStoredByte("t", "b", "f")
	stored, ok := s.StoredFile("t", "b", "f")
	if !ok || len(stored.Bytes) != len(data)-1 || stored.SizeBytes != uint64(len(data)) || stored.Bytes[0] == data[0] || stored.Checksum[0] == sum[0] {
		t.Fatalf("stored = ok %v, %d bytes", ok, len(stored.Bytes))
	}

	s.EmitNonRFC3339Timestamps()
	other := proto.Clone(head).(*pb.UploadRequest)
	other.FileId = "h"
	if err := uploadFile(ctx, f, other, data, MaxUploadChunk); err != nil {
		t.Fatal(err)
	}
	st, _ := f.Stat(ctx, &pb.StatRequest{TenantId: "t", Bucket: "b", FileId: "h"})
	if st.CreatedAt != "2024-01-01 00:00:02" {
		t.Fatalf("non-RFC 3339 timestamp = %q", st.CreatedAt)
	}
}

func TestClearRequests(t *testing.T) {
	s := NewServer(t)
	docs := pb.NewDocumentServiceClient(conn(t, s))
	_, _ = docs.ListDoc(context.Background(), &pb.ListDocRequest{})
	s.ClearRequests()
	if len(s.Requests(listDoc)) != 0 || s.CallCount(listDoc) != 0 {
		t.Fatal("ClearRequests left records behind")
	}
}
