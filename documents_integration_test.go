package rociadb_test

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"
	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/testharness"

	rociadb "github.com/RociaDB/rociadb-core-sdk-go/v2"
)

const (
	putDocM    = "/rocia.v1.DocumentService/PutDoc"
	getDocM    = "/rocia.v1.DocumentService/GetDoc"
	delDocM    = "/rocia.v1.DocumentService/DeleteDoc"
	queryDocM  = "/rocia.v1.DocumentService/QueryDoc"
	findByM    = "/rocia.v1.DocumentService/FindByField"
	putNodeM   = "/rocia.v1.GraphService/PutNode"
	docTenant  = "tenant-1"
	uuidSuffix = `[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`
)

type product struct {
	SKU    string `json:"sku"`
	Price  int    `json:"price"`
	Active bool   `json:"active"`
}

func seedProducts(t *testing.T, c *rociadb.Client, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		p := product{SKU: fmt.Sprintf("sku-%03d", i), Price: (i + 1) * 10, Active: i%2 == 0}
		if err := c.PutDocument(context.Background(), docTenant, "products", p.SKU, p, rociadb.DocumentWriteOptions{}); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}
}

func TestPutDocumentGeneratesKey(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	if err := c.PutDocument(context.Background(), docTenant, "products", "p1", product{SKU: "p1"}, rociadb.DocumentWriteOptions{}); err != nil {
		t.Fatal(err)
	}
	reqs := s.Requests(putDocM)
	if len(reqs) != 1 {
		t.Fatalf("recorded %d", len(reqs))
	}
	m := reqs[0].Message.(*pb.PutDocRequest)
	if !regexp.MustCompile(`^put_document:products:` + uuidSuffix).MatchString(m.RequestId) {
		t.Fatalf("request id %q", m.RequestId)
	}
	if m.TenantId != docTenant || m.Collection != "products" || m.Id != "p1" || string(m.Json) != `{"sku":"p1","price":0,"active":false}` {
		t.Fatalf("request = %v", m)
	}
	if n := s.CallCount(putNodeM); n != 0 {
		t.Fatalf("no binding wrote %d nodes", n)
	}
}

func TestPutDocumentCallerKeyReachesTheWire(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	ctx := context.Background()
	if err := c.PutDocument(ctx, docTenant, "c", "1", 1, rociadb.DocumentWriteOptions{RequestID: "mine"}); err != nil {
		t.Fatal(err)
	}
	if err := c.DeleteDocument(ctx, docTenant, "c", "1", rociadb.WriteOptions{RequestID: "mine-del"}); err != nil {
		t.Fatal(err)
	}
	if got := s.Requests(putDocM)[0].Message.(*pb.PutDocRequest).RequestId; got != "mine" {
		t.Fatalf("put key %q", got)
	}
	if got := s.Requests(delDocM)[0].Message.(*pb.DeleteDocRequest).RequestId; got != "mine-del" {
		t.Fatalf("delete key %q", got)
	}
}

func TestNodeBindingSharesKey(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	opts := rociadb.DocumentWriteOptions{NodeBinding: &rociadb.NodeBinding{Label: "product", Graph: "catalog"}}
	if err := c.PutDocument(context.Background(), docTenant, "products", "p1", product{SKU: "p1"}, opts); err != nil {
		t.Fatal(err)
	}
	doc := s.Requests(putDocM)[0].Message.(*pb.PutDocRequest)
	node := s.Requests(putNodeM)[0].Message.(*pb.PutNodeRequest)
	if doc.RequestId == "" || doc.RequestId != node.RequestId {
		t.Fatalf("keys %q vs %q", doc.RequestId, node.RequestId)
	}
	if node.NodeId != "product:p1" || node.Graph != "catalog" || node.TenantId != docTenant || string(node.Json) != `{"collection":"products","id":"p1"}` {
		t.Fatalf("node = %v", node)
	}
}

func TestNodeBindingFailureLeavesTheDocument(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	s.FailNext(putNodeM, 1, codes.InvalidArgument, "bad node")
	opts := rociadb.DocumentWriteOptions{NodeBinding: &rociadb.NodeBinding{Label: "l", Graph: "g"}}
	err := c.PutDocument(context.Background(), docTenant, "c", "1", 1, opts)
	if !rociadb.IsInvalidArgument(err) {
		t.Fatalf("err = %v", err)
	}
	var out int
	if err := c.GetDocument(context.Background(), docTenant, "c", "1", &out); err != nil || out != 1 {
		t.Fatalf("document missing: %v %d", err, out)
	}
}

func TestPutDocumentUnencodable(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	err := c.PutDocument(context.Background(), docTenant, "c", "1", make(chan int), rociadb.DocumentWriteOptions{})
	wantKind(t, err, rociadb.KindEncode)
	if s.CallCount(putDocM) != 0 {
		t.Fatal("a request was sent")
	}
}

func TestGetDocumentDecodes(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	seedProducts(t, c, 1)
	var got product
	if err := c.GetDocument(context.Background(), docTenant, "products", "sku-000", &got); err != nil {
		t.Fatal(err)
	}
	if got != (product{SKU: "sku-000", Price: 10, Active: true}) {
		t.Fatalf("got %+v", got)
	}
	var generic map[string]any
	if err := c.GetDocument(context.Background(), docTenant, "products", "sku-000", &generic); err != nil || generic["sku"] != "sku-000" {
		t.Fatalf("generic %v %v", generic, err)
	}
}

func TestGetDocumentNotFound(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	var out product
	err := c.GetDocument(context.Background(), docTenant, "products", "nope", &out)
	if !rociadb.IsNotFound(err) {
		t.Fatalf("err = %v", err)
	}
	wantKind(t, err, rociadb.KindStatus)
}

func TestGetDocumentNonPointer(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	seedProducts(t, c, 1)
	s.ClearRequests()
	var nilPtr *product
	for name, out := range map[string]any{"value": product{}, "nil pointer": nilPtr, "untyped nil": nil} {
		err := c.GetDocument(context.Background(), docTenant, "products", "sku-000", out)
		if e := wantKind(t, err, rociadb.KindDecode); e == nil {
			t.Fatalf("%s: no error", name)
		}
	}
	if s.CallCount(getDocM) != 0 {
		t.Fatal("a request was sent")
	}
}

func TestGetDocumentTypeMismatchIsDecode(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	seedProducts(t, c, 1)
	var out []int
	wantKind(t, c.GetDocument(context.Background(), docTenant, "products", "sku-000", &out), rociadb.KindDecode)
}

func TestDeleteDocumentIsIdempotent(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	seedProducts(t, c, 1)
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if err := c.DeleteDocument(ctx, docTenant, "products", "sku-000", rociadb.WriteOptions{}); err != nil {
			t.Fatalf("delete %d: %v", i, err)
		}
	}
	if err := c.DeleteDocument(ctx, docTenant, "products", "never-existed", rociadb.WriteOptions{}); err != nil {
		t.Fatal(err)
	}
	var out product
	if !rociadb.IsNotFound(c.GetDocument(ctx, docTenant, "products", "sku-000", &out)) {
		t.Fatal("document still there")
	}
	key := s.Requests(delDocM)[0].Message.(*pb.DeleteDocRequest).RequestId
	if !regexp.MustCompile(`^delete_document:products:` + uuidSuffix).MatchString(key) {
		t.Fatalf("key %q", key)
	}
}

func TestListDocumentsPaginates(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	seedProducts(t, c, 25)
	s.ClearRequests()
	ctx := context.Background()
	first, err := c.ListDocuments(ctx, docTenant, "products", nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Items) != 20 || len(first.IDs) != 20 || first.NextCursor == "" || first.TotalCount != 25 || first.IDs[0] != "sku-000" {
		t.Fatalf("first = %d items, %d ids, cursor %q, total %d", len(first.Items), len(first.IDs), first.NextCursor, first.TotalCount)
	}
	second, err := c.ListDocuments(ctx, docTenant, "products", nil, first.NextCursor)
	if err != nil {
		t.Fatal(err)
	}
	if len(second.Items) != 5 || second.NextCursor != "" || second.TotalCount != 25 {
		t.Fatalf("second = %d items, cursor %q", len(second.Items), second.NextCursor)
	}
	var ps []product
	if err := second.DecodeAll(&ps); err != nil || len(ps) != 5 || ps[0].SKU != "sku-020" {
		t.Fatalf("DecodeAll: %v %+v", err, ps)
	}
	if p := s.Requests("/rocia.v1.DocumentService/ListDoc")[0].Message.(*pb.ListDocRequest).Page; p.GetLimit() != 20 {
		t.Fatalf("default limit %d", p.GetLimit())
	}
}

func TestZeroLimitRejectedBeforeSending(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	_, err := c.ListDocuments(context.Background(), docTenant, "products", rociadb.Limit(0), "")
	wantKind(t, err, rociadb.KindValidation)
	if s.CallCount("/rocia.v1.DocumentService/ListDoc") != 0 {
		t.Fatal("a request was sent")
	}
}

func TestSearchDocuments(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	seedProducts(t, c, 6)
	page, err := c.SearchDocuments(context.Background(), docTenant, "products", "active", true, rociadb.Limit(2), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 2 || page.TotalCount != 3 || page.NextCursor == "" {
		t.Fatalf("page = %+v", page)
	}
	if got := string(s.Requests(findByM)[0].Message.(*pb.FindByFieldRequest).ValueJson); got != "true" {
		t.Fatalf("value_json %q", got)
	}
	wantKind(t, errOf(c.SearchDocuments(context.Background(), docTenant, "products", "f", make(chan int), nil, "")), rociadb.KindEncode)
}

func errOf(_ *rociadb.DocumentPage, err error) error { return err }

func TestQueryDocumentsFiltersAndSort(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	seedProducts(t, c, 10)
	ctx := context.Background()
	page, err := c.QueryDocuments(ctx, docTenant, "products",
		[]rociadb.QueryFilter{{Field: "active", Operator: rociadb.QueryEq, Values: []any{true}}},
		[]rociadb.QuerySort{{Field: "price", Direction: rociadb.SortDesc}}, rociadb.Limit(3), "")
	if err != nil {
		t.Fatal(err)
	}
	var ps []product
	if err := page.DecodeAll(&ps); err != nil {
		t.Fatal(err)
	}
	if page.TotalCount != 5 || len(ps) != 3 || ps[0].SKU != "sku-008" || ps[2].SKU != "sku-004" || page.NextCursor == "" {
		t.Fatalf("total %d, %+v", page.TotalCount, ps)
	}
	req := s.Requests(queryDocM)[0].Message.(*pb.QueryDocRequest)
	f := req.Filters[0]
	if f.Operator != pb.QueryOperator_QUERY_OPERATOR_EQ || string(f.ValuesJson[0]) != "true" || req.Sort[0].Direction != pb.SortDirection_SORT_DIRECTION_DESC {
		t.Fatalf("request = %v", req)
	}

	in, err := c.QueryDocuments(ctx, docTenant, "products",
		[]rociadb.QueryFilter{{Field: "sku", Operator: rociadb.QueryIn, Values: []any{"sku-001", "sku-002", "zzz"}}}, nil, nil, "")
	if err != nil || len(in.Items) != 2 {
		t.Fatalf("in: %v %+v", err, in)
	}
	contains, err := c.QueryDocuments(ctx, docTenant, "products",
		[]rociadb.QueryFilter{{Field: "sku", Operator: rociadb.QueryContains, Values: []any{"SKU-00"}}}, nil, nil, "")
	if err != nil || len(contains.Items) != 10 {
		t.Fatalf("contains: %v %+v", err, contains)
	}
	_, err = c.QueryDocuments(ctx, docTenant, "products",
		[]rociadb.QueryFilter{{Field: "f", Operator: rociadb.QueryEq, Values: []any{make(chan int)}}}, nil, nil, "")
	wantKind(t, err, rociadb.KindEncode)
}

func TestIDsReportTheKeyEvenWhenTheBodyOmitsIt(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	if err := c.PutDocument(context.Background(), docTenant, "c", "key-1", map[string]string{"name": "x"}, rociadb.DocumentWriteOptions{}); err != nil {
		t.Fatal(err)
	}
	page, err := c.QueryDocuments(context.Background(), docTenant, "c",
		[]rociadb.QueryFilter{{Field: "name", Operator: rociadb.QueryEq, Values: []any{"x"}}}, nil, nil, "")
	if err != nil || len(page.IDs) != 1 || page.IDs[0] != "key-1" {
		t.Fatalf("%v %+v", err, page)
	}
}

func TestListCollections(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	seedProducts(t, c, 3)
	if err := c.PutDocument(context.Background(), docTenant, "orders", "o1", 1, rociadb.DocumentWriteOptions{}); err != nil {
		t.Fatal(err)
	}
	page, err := c.ListCollections(context.Background(), docTenant, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]uint64{}
	for _, ci := range page.Items {
		counts[ci.Collection] = ci.Count
	}
	if len(counts) != 2 || counts["products"] != 3 || counts["orders"] != 1 || page.NextCursor != "" {
		t.Fatalf("counts %v cursor %q", counts, page.NextCursor)
	}
	wantKind(t, errOf2(c.ListCollections(context.Background(), docTenant, rociadb.Limit(0), "")), rociadb.KindValidation)
}

func errOf2(_ *rociadb.Page[*rociadb.CollectionInfo], err error) error { return err }

func TestDocumentCallsAfterCloseFail(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	_ = c.Close()
	var out int
	wantKind(t, c.GetDocument(context.Background(), docTenant, "c", "1", &out), rociadb.KindConnection)
}

func getJSON(t *testing.T, c *rociadb.Client, collection, id string) string {
	t.Helper()
	var raw json.RawMessage
	if err := c.GetDocument(context.Background(), docTenant, collection, id, &raw); err != nil {
		t.Fatalf("get %s: %v", id, err)
	}
	return string(raw)
}

func TestReplayedRequestIDOnTheSameTargetIsAbsorbed(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	ctx := context.Background()
	opts := rociadb.DocumentWriteOptions{RequestID: "write-once"}
	if err := c.PutDocument(ctx, docTenant, "products", "sku-1", map[string]int{"v": 1}, opts); err != nil {
		t.Fatal(err)
	}
	if err := c.PutDocument(ctx, docTenant, "products", "sku-1", map[string]int{"v": 2}, opts); err != nil {
		t.Fatalf("replay must be answered ok: %v", err)
	}
	if got := getJSON(t, c, "products", "sku-1"); got != `{"v":1}` {
		t.Fatalf("replay overwrote the first write: %s", got)
	}
	if n := s.CallCount(putDocM); n != 2 {
		t.Fatalf("both calls must reach the server, got %d", n)
	}
}

func TestOneRequestIDAcrossTwoDocumentsPerformsBoth(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	opts := rociadb.DocumentWriteOptions{RequestID: "shared-key"}
	for _, id := range []string{"sku-1", "sku-2"} {
		if err := c.PutDocument(context.Background(), docTenant, "products", id, map[string]string{"id": id}, opts); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{"sku-1", "sku-2"} {
		if got := getJSON(t, c, "products", id); got != `{"id":"`+id+`"}` {
			t.Fatalf("%s = %s", id, got)
		}
	}
}

func TestOneRequestIDAcrossPutAndDeletePerformsBoth(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	ctx := context.Background()
	if err := c.PutDocument(ctx, docTenant, "products", "sku-1", 1, rociadb.DocumentWriteOptions{RequestID: "same"}); err != nil {
		t.Fatal(err)
	}
	if err := c.DeleteDocument(ctx, docTenant, "products", "sku-1", rociadb.WriteOptions{RequestID: "same"}); err != nil {
		t.Fatal(err)
	}
	var out int
	if !rociadb.IsNotFound(c.GetDocument(ctx, docTenant, "products", "sku-1", &out)) {
		t.Fatal("the delete was absorbed")
	}
}

func TestRejectedWriteBurnsNoRequestID(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	s.FailNext(putDocM, 1, codes.InvalidArgument, "rejected")
	opts := rociadb.DocumentWriteOptions{RequestID: "retry-me"}
	if err := c.PutDocument(context.Background(), docTenant, "products", "sku-1", 1, opts); err == nil {
		t.Fatal("scripted failure did not reach the caller")
	}
	if err := c.PutDocument(context.Background(), docTenant, "products", "sku-1", 2, opts); err != nil {
		t.Fatal(err)
	}
	if got := getJSON(t, c, "products", "sku-1"); got != "2" {
		t.Fatalf("retry was absorbed: %s", got)
	}
}

func TestBoundWriteWithCallerKeyAndReplay(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	ctx := context.Background()
	opts := rociadb.DocumentWriteOptions{RequestID: "bound-1", NodeBinding: &rociadb.NodeBinding{Label: "product", Graph: "catalog"}}
	if err := c.PutDocument(ctx, docTenant, "products", "p1", map[string]int{"v": 1}, opts); err != nil {
		t.Fatal(err)
	}
	if got := getJSON(t, c, "products", "p1"); got != `{"v":1}` {
		t.Fatalf("document = %s", got)
	}
	g := pb.NewGraphServiceClient(rawConn(t, s.Addr()))
	node, err := g.GetNode(ctx, &pb.GetNodeRequest{TenantId: docTenant, Graph: "catalog", NodeId: "product:p1"})
	if err != nil || string(node.Json) != `{"collection":"products","id":"p1"}` {
		t.Fatalf("node = %v, %v", node, err)
	}
	if s.Requests(putDocM)[0].Message.(*pb.PutDocRequest).RequestId != "bound-1" ||
		s.Requests(putNodeM)[0].Message.(*pb.PutNodeRequest).RequestId != "bound-1" {
		t.Fatal("recorded writes do not carry the caller's key")
	}
	// A replay with different content is absorbed for both writes.
	if err := c.PutDocument(ctx, docTenant, "products", "p1", map[string]int{"v": 2}, opts); err != nil {
		t.Fatal(err)
	}
	if got := getJSON(t, c, "products", "p1"); got != `{"v":1}` {
		t.Fatalf("document replay not absorbed: %s", got)
	}
	if n := s.CallCount(putNodeM); n != 2 {
		t.Fatalf("node writes = %d", n)
	}
}

func TestGetDocumentNotFoundCarriesReason(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	s.FailNextWithReason(getDocM, 1, codes.NotFound, "no such document", "document_not_found")
	var out int
	err := c.GetDocument(context.Background(), docTenant, "c", "x", &out)
	e := wantKind(t, err, rociadb.KindStatus)
	if !rociadb.IsNotFound(err) || e.Reason() != "document_not_found" {
		t.Fatalf("err = %v, reason %q", err, e.Reason())
	}
}

func TestDecodeLimit(t *testing.T) {
	s := testharness.NewServer(t)
	doc := map[string]string{"blob": strings.Repeat("x", 5*1024*1024)}
	c := plainClient(t, s)
	if err := c.PutDocument(context.Background(), docTenant, "blobs", "big", doc, rociadb.DocumentWriteOptions{}); err != nil {
		t.Fatalf("write: %v", err)
	}
	var out map[string]string
	err := c.GetDocument(context.Background(), docTenant, "blobs", "big", &out)
	e := wantKind(t, err, rociadb.KindStatus)
	if e.Status().Code() != codes.ResourceExhausted {
		t.Fatalf("code = %v, err = %v", e.Status().Code(), err)
	}
	raised := plainClient(t, s, rociadb.WithMaxDecodingMessageSize(16*1024*1024))
	if err := raised.GetDocument(context.Background(), docTenant, "blobs", "big", &out); err != nil || len(out["blob"]) != 5*1024*1024 {
		t.Fatalf("raised read: %v", err)
	}
}

func TestSearchAndQueryFollowCursors(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		if err := c.PutDocument(ctx, docTenant, "items", fmt.Sprintf("key-%d", i), map[string]string{"kind": "a", "name": fmt.Sprint("n", i)}, rociadb.DocumentWriteOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{"key-0", "key-1", "key-2", "key-3", "key-4"}
	collect := func(next func(cursor string) (*rociadb.DocumentPage, error)) []string {
		var ids []string
		cursor := ""
		for pages := 0; pages < 10; pages++ {
			p, err := next(cursor)
			if err != nil {
				t.Fatal(err)
			}
			if p.TotalCount != 5 || len(p.IDs) != len(p.Items) {
				t.Fatalf("page total %d ids %d items %d", p.TotalCount, len(p.IDs), len(p.Items))
			}
			ids = append(ids, p.IDs...)
			if p.NextCursor == "" {
				if pages != 2 {
					t.Fatalf("finished after %d pages, want 3", pages+1)
				}
				return ids
			}
			cursor = p.NextCursor
		}
		t.Fatal("cursor never ended")
		return nil
	}
	got := collect(func(cur string) (*rociadb.DocumentPage, error) {
		return c.SearchDocuments(ctx, docTenant, "items", "kind", "a", rociadb.Limit(2), cur)
	})
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("search ids = %v", got)
	}
	got = collect(func(cur string) (*rociadb.DocumentPage, error) {
		return c.QueryDocuments(ctx, docTenant, "items",
			[]rociadb.QueryFilter{{Field: "kind", Operator: rociadb.QueryEq, Values: []any{"a"}}}, nil, rociadb.Limit(2), cur)
	})
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("query ids = %v", got)
	}
	got = collect(func(cur string) (*rociadb.DocumentPage, error) {
		return c.ListDocuments(ctx, docTenant, "items", rociadb.Limit(2), cur)
	})
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("list ids = %v", got)
	}
}
