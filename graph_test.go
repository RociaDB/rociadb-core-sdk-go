package rociadb

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc/codes"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"
)

func seen(cursors ...string) map[string]struct{} {
	m := map[string]struct{}{}
	for _, c := range cursors {
		m[c] = struct{}{}
	}
	return m
}

func TestNextPaginationCursor(t *testing.T) {
	for _, tc := range []struct {
		name string
		seen map[string]struct{}
		next string
		want string
		more bool
	}{
		{"absent cursor stops", seen(), "", "", false},
		{"absent cursor stops after pages", seen("c1"), "", "", false},
		{"a fresh cursor continues, even after an empty page", seen(), "c1", "c1", true},
		{"another fresh cursor continues", seen("c1"), "c2", "c2", true},
		{"an immediate repeat stops", seen("c1"), "c1", "", false},
		{"a cycle longer than one step stops", seen("a", "b"), "a", "", false},
		{"many distinct cursors never stop it", seen("c1", "c2", "c3"), "c4", "c4", true},
	} {
		got, more := nextPaginationCursor(tc.seen, tc.next)
		if got != tc.want || more != tc.more {
			t.Errorf("%s: got (%q, %v), want (%q, %v)", tc.name, got, more, tc.want, tc.more)
		}
	}
}

func TestBuildPutNodeRequest(t *testing.T) {
	req, err := buildPutNodeRequest("tenant", "catalog", NodeInput{NodeID: "product:sku-1", Value: map[string]int{"n": 1}, RequestID: "k"})
	if err != nil {
		t.Fatal(err)
	}
	if req.TenantId != "tenant" || req.Graph != "catalog" || req.NodeId != "product:sku-1" || string(req.Json) != `{"n":1}` || req.RequestId != "k" {
		t.Fatalf("req = %v", req)
	}
	gen, err := buildPutNodeRequest("t", "g", NodeInput{NodeID: "n", Value: 1})
	if err != nil || len(gen.RequestId) <= len("put_node:") || gen.RequestId[:9] != "put_node:" {
		t.Fatalf("generated key %q %v", gen.RequestId, err)
	}
	_, err = buildPutNodeRequest("t", "g", NodeInput{NodeID: "n", Value: make(chan int)})
	wantKind(t, err, KindEncode)
}

func TestBuildAddEdgeRequestDoesNotSwapEndpoints(t *testing.T) {
	req, err := buildAddEdgeRequest("tenant-a", "social", EdgeInput{
		EdgeID: "edge-1", From: "user:1", To: "user:2", Label: "follows", Value: map[string]int{"since": 2024},
	})
	if err != nil {
		t.Fatal(err)
	}
	if req.TenantId != "tenant-a" || req.Graph != "social" || req.EdgeId != "edge-1" ||
		req.From != "user:1" || req.To != "user:2" || req.Label != "follows" || string(req.Json) != `{"since":2024}` {
		t.Fatalf("req = %v", req)
	}
	if req.RequestId[:9] != "add_edge:" {
		t.Fatalf("key %q", req.RequestId)
	}
	_, err = buildAddEdgeRequest("t", "g", EdgeInput{Value: make(chan int)})
	wantKind(t, err, KindEncode)
}

func TestEdgeFromResponseDoesNotSwapEndpoints(t *testing.T) {
	e := edgeFromResponse("edge-1", &pb.GetEdgeResponse{From: "user:1", To: "user:2", Label: "follows", Json: []byte(`42`)})
	if e.EdgeID != "edge-1" || e.From != "user:1" || e.To != "user:2" || e.Label != "follows" || string(e.Value) != "42" {
		t.Fatalf("edge = %+v", e)
	}
	var n int
	if err := e.Decode(&n); err != nil || n != 42 {
		t.Fatalf("decode %d %v", n, err)
	}
}

func TestGroupPreservingOrderKeepsEachGroupsOrder(t *testing.T) {
	type item struct {
		key string
		n   int
	}
	groups := groupPreservingOrder([]item{{"a", 1}, {"b", 1}, {"a", 2}, {"a", 3}, {"b", 2}}, func(i item) string { return i.key })
	if len(groups) != 2 {
		t.Fatalf("groups = %v", groups)
	}
	// Groups come back in order of first appearance.
	if fmt.Sprint(groups) != "[[{a 1} {a 2} {a 3}] [{b 1} {b 2}]]" {
		t.Fatalf("groups = %v", groups)
	}
}

func TestForEachBoundedRunsEveryIndexOnceWithinTheBound(t *testing.T) {
	var running, peak atomic.Int32
	counts := make([]atomic.Int32, 200)
	err := forEachBounded(context.Background(), "op", len(counts), func(_ context.Context, i int) error {
		cur := running.Add(1)
		for {
			p := peak.Load()
			if cur <= p || peak.CompareAndSwap(p, cur) {
				break
			}
		}
		counts[i].Add(1)
		running.Add(-1)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := range counts {
		if counts[i].Load() != 1 {
			t.Fatalf("index %d ran %d times", i, counts[i].Load())
		}
	}
	if peak.Load() > batchConcurrency {
		t.Fatalf("peak %d", peak.Load())
	}
}

func TestForEachBoundedReturnsTheFirstError(t *testing.T) {
	first := errors.New("first")
	var calls atomic.Int32
	err := forEachBounded(context.Background(), "op", 1000, func(ctx context.Context, i int) error {
		calls.Add(1)
		if i == 0 {
			return first
		}
		<-ctx.Done()
		return ctx.Err()
	})
	if !errors.Is(err, first) {
		t.Fatalf("err = %v", err)
	}
	if calls.Load() >= 1000 {
		t.Fatal("the loop was not abandoned")
	}
}

// A batch the caller's ctx stopped before every item started reports the
// cancellation the way every other call does: a KindStatus CANCELLED that
// also wraps context.Canceled.
func TestForEachBoundedWrapsTheCallersCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := forEachBounded(ctx, "failed to put node", 5, func(context.Context, int) error {
		t.Error("nothing may start once the caller's ctx has ended")
		return nil
	})
	var e *Error
	if !errors.As(err, &e) || e.Kind != KindStatus {
		t.Fatalf("err = %#v", err)
	}
	if code, _ := e.Code(); code != codes.Canceled {
		t.Fatalf("code = %v", code)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("errors.Is(err, context.Canceled) is false for %v", err)
	}
}

func TestForEachBoundedWithNothingToDo(t *testing.T) {
	if err := forEachBounded(context.Background(), "op", 0, nil); err != nil {
		t.Fatal(err)
	}
}

func TestNeighborNodeDecodeRejectsABadTarget(t *testing.T) {
	n := NeighborNode{EdgeID: "e", NodeID: "n", Value: []byte(`{"a":1}`)}
	var m map[string]int
	if err := n.Decode(&m); err != nil || m["a"] != 1 {
		t.Fatalf("%v %v", m, err)
	}
	wantKind(t, n.Decode(m), KindDecode)
	var s string
	wantKind(t, n.Decode(&s), KindDecode)
}
