package testharness

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"
)

const (
	// defaultServerPageSize is the page size the server applies when a
	// request leaves limit unset, as the real server does.
	defaultServerPageSize = 50

	// MaxUploadChunk is the largest chunk the Upload RPC accepts, exactly as
	// on the real server.
	MaxUploadChunk = 1 << 20

	// DownloadChunkSize is the chunk size Download slices a stored file into.
	// Deliberately neither 1 MiB nor a power of two: the server promises
	// nothing about download chunk size, and a client that assumed the upload
	// chunk size came back unchanged must fail here.
	DownloadChunkSize = 64<<10 + 7

	// checksumLen is the length the Upload RPC requires of a checksum — and,
	// like the real server, the only thing it checks about it.
	checksumLen = 32
)

// timestampBase is the instant this server's clock starts at:
// 2024-01-01T00:00:00Z.
var timestampBase = time.Date(2024, time.January, 1, 0, 0, 0, 0, time.UTC)

// scope names one collection, graph or bucket of one tenant.
type scope struct{ tenant, name string }

// marker is one applied write's idempotency key: the request id, the
// operation and the target.
type marker struct {
	requestID, operation string
	target               [3]string
}

// storedEdge is one stored edge.
type storedEdge struct {
	from, to, label string
	json            []byte
}

// StoredFile is one stored file, as the server holds it.
type StoredFile struct {
	// Bytes are the bytes Download serves.
	Bytes []byte
	// SizeBytes is the size Stat reports: normally len(Bytes), but
	// [Server.DropStoredByte] moves the two apart on purpose.
	SizeBytes uint64
	// ContentType is the content type the uploader declared.
	ContentType string
	// Checksum is the checksum Stat reports: whatever the uploader declared,
	// never verified against Bytes, exactly like the real server.
	Checksum []byte
	// CreatedAt is the creation timestamp Stat reports.
	CreatedAt string
	// UpdatedAt is the last-update timestamp Stat reports.
	UpdatedAt string
}

// clone is a deep copy of f.
func (f *StoredFile) clone() StoredFile {
	c := *f
	c.Bytes = bytes.Clone(f.Bytes)
	c.Checksum = bytes.Clone(f.Checksum)
	return c
}

// state is everything the server holds, behind one mutex.
type state struct {
	mu sync.Mutex

	documents map[scope]map[string][]byte
	nodes     map[scope]map[string][]byte
	edges     map[scope]map[string]*storedEdge
	files     map[scope]map[string]*StoredFile
	// tenants is registered by every write, like the real server's tenant
	// registry.
	tenants map[string]bool
	// applied holds the markers of writes that actually landed. A marker is
	// written after the store write, so a rejected call leaves none.
	applied map[marker]bool
	// writes is the clock: one second per stamped write after
	// timestampBase.
	writes int

	faults faults
	rec    recorder
}

func newState() *state {
	return &state{
		documents: map[scope]map[string][]byte{},
		nodes:     map[scope]map[string][]byte{},
		edges:     map[scope]map[string]*storedEdge{},
		files:     map[scope]map[string]*StoredFile{},
		tenants:   map[string]bool{},
		applied:   map[marker]bool{},
		faults: faults{
			failures: map[string][]failure{},
			delays:   map[string]time.Duration{},
			holds:    map[string]chan struct{}{},
		},
		rec: recorder{calls: map[string]int{}, inFlight: map[string]int{}, peak: map[string]int{}},
	}
}

// newMarker is the marker for one write, or nil when it carried no
// request id.
func newMarker(requestID, operation, a, b, c string) *marker {
	if requestID == "" {
		return nil
	}
	return &marker{requestID: requestID, operation: operation, target: [3]string{a, b, c}}
}

// absorbs reports whether m's write has already been applied. Called with
// the lock held.
func (st *state) absorbs(m *marker) bool { return m != nil && st.applied[*m] }

// markApplied records that m's write landed. Called with the lock held.
func (st *state) markApplied(m *marker) {
	if m != nil {
		st.applied[*m] = true
	}
}

// tick advances the clock and returns the new timestamp. Called with the
// lock held.
func (st *state) tick() string {
	st.writes++
	t := NthWriteTime(st.writes)
	if st.faults.nonRFC3339Time {
		return t.Format("2006-01-02 15:04:05")
	}
	return FormatTimestamp(t)
}

// NthWriteTime is the instant the server stamps its nth timestamped write
// with, counting from 1.
func NthWriteTime(n int) time.Time { return timestampBase.Add(time.Duration(n) * time.Second) }

// FormatTimestamp formats t the way the server stamps created_at and
// updated_at: RFC 3339 in UTC at second resolution.
func FormatTimestamp(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05Z") }

// Payload is a deterministic pseudo-random buffer of n bytes. Not all
// zeroes: a run of identical bytes would hide a chunking bug that reordered
// or duplicated whole chunks.
func Payload(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i % 251)
	}
	return b
}

// StoredFile returns a copy of one stored file, and whether it exists.
func (s *Server) StoredFile(tenant, bucket, fileID string) (StoredFile, bool) {
	s.st.mu.Lock()
	defer s.st.mu.Unlock()
	f, ok := s.st.files[scope{tenant, bucket}][fileID]
	if !ok {
		return StoredFile{}, false
	}
	return f.clone(), true
}

// CorruptStoredChecksum flips one bit of a stored file's checksum, leaving
// its bytes and size alone: the file then downloads whole and fails
// verification.
func (s *Server) CorruptStoredChecksum(tenant, bucket, fileID string) {
	s.mutateFile(tenant, bucket, fileID, func(f *StoredFile) { f.Checksum[0] ^= 0x80 })
}

// CorruptStoredBytes flips one bit of a stored file's bytes, leaving its
// recorded size and checksum alone: the file downloads at the right length
// and hashes to something else.
func (s *Server) CorruptStoredBytes(tenant, bucket, fileID string) {
	s.mutateFile(tenant, bucket, fileID, func(f *StoredFile) { f.Bytes[0] ^= 0x01 })
}

// DropStoredByte drops the last byte of a stored file while leaving the
// size Stat reports untouched: the download is one byte short of its
// metadata.
func (s *Server) DropStoredByte(tenant, bucket, fileID string) {
	s.mutateFile(tenant, bucket, fileID, func(f *StoredFile) { f.Bytes = f.Bytes[:len(f.Bytes)-1] })
}

// mutateFile applies mutate to a stored file, panicking when it is absent
// or the mutation is impossible — in a test, the right outcome.
func (s *Server) mutateFile(tenant, bucket, fileID string, mutate func(*StoredFile)) {
	s.st.mu.Lock()
	defer s.st.mu.Unlock()
	f, ok := s.st.files[scope{tenant, bucket}][fileID]
	if !ok {
		panic("testharness: no stored file " + tenant + "/" + bucket + "/" + fileID)
	}
	mutate(f)
}

// ---------------------------------------------------------------------------
// Pagination and queries
// ---------------------------------------------------------------------------

// entry is one listing item with the key it paginates by.
type entry[T any] struct {
	key string
	val T
}

// sortedEntries is m's entries in key order, mapped through f.
func sortedEntries[V, T any](m map[string]V, f func(string, V) T) []entry[T] {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([]entry[T], len(keys))
	for i, k := range keys {
		out[i] = entry[T]{k, f(k, m[k])}
	}
	return out
}

// paginate applies a page request to entries already in the server's sort
// order. The cursor is the key the previous page ended on, so the next page
// starts strictly after it; an unknown cursor and a zero limit are
// INVALID_ARGUMENT, as on the real server. The next cursor is empty on the
// last page.
func paginate[T any](entries []entry[T], page *pb.PageRequest) ([]T, *pb.PageResponse, error) {
	limit := uint32(defaultServerPageSize)
	if page != nil && page.Limit != nil {
		limit = *page.Limit
	}
	if limit == 0 {
		return nil, nil, serverError(codes.InvalidArgument, "page limit must be greater than zero")
	}
	start := 0
	if cursor := page.GetCursor(); cursor != "" {
		i := slices.IndexFunc(entries, func(e entry[T]) bool { return e.key == cursor })
		if i < 0 {
			return nil, nil, serverError(codes.InvalidArgument, "unknown page cursor %q", cursor)
		}
		start = i + 1
	}
	end := len(entries)
	if uint64(end-start) > uint64(limit) {
		end = start + int(limit)
	}
	next := ""
	if end < len(entries) {
		next = entries[end-1].key
	}
	out := make([]T, 0, end-start)
	for _, e := range entries[start:end] {
		out = append(out, e.val)
	}
	return out, &pb.PageResponse{NextCursor: next}, nil
}

// docEntry is one listed document.
type docEntry struct {
	id   string
	json []byte
}

// paginateDocs paginates a document listing and splits the page into ids
// and bodies, ids[i] naming json[i].
func paginateDocs(docs []entry[docEntry], page *pb.PageRequest) (ids []string, bodies [][]byte, resp *pb.PageResponse, err error) {
	items, resp, err := paginate(docs, page)
	if err != nil {
		return nil, nil, nil, err
	}
	ids, bodies = []string{}, [][]byte{}
	for _, d := range items {
		ids = append(ids, d.id)
		bodies = append(bodies, bytes.Clone(d.json))
	}
	return ids, bodies, resp, nil
}

// decode decodes JSON, or returns nil (JSON null) when it is not JSON.
func decode(b []byte) any {
	v, err := decodeJSON(b)
	if err != nil {
		return nil
	}
	return v
}

// decodeJSON decodes one JSON value, keeping each number's kind the way the
// server's JSON model does: a non-negative integer literal becomes a uint64,
// a negative one an int64, and anything else (a fraction, an exponent, an
// integer too large for 64 bits) a float64. Values of different kinds are
// never equal, so 1 and 1.0 differ while 1.0 and 1.00 do not, and two large
// integers stay distinct.
func decodeJSON(b []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("trailing data after the JSON value")
	}
	return normalizeNumbers(v)
}

// normalizeNumbers replaces every json.Number in v with its typed value.
func normalizeNumbers(v any) (any, error) {
	switch x := v.(type) {
	case json.Number:
		lit := x.String()
		if !strings.ContainsAny(lit, ".eE") {
			if u, err := strconv.ParseUint(lit, 10, 64); err == nil {
				return u, nil
			}
			if i, err := strconv.ParseInt(lit, 10, 64); err == nil {
				return i, nil
			}
		}
		return strconv.ParseFloat(lit, 64)
	case []any:
		for i := range x {
			n, err := normalizeNumbers(x[i])
			if err != nil {
				return nil, err
			}
			x[i] = n
		}
	case map[string]any:
		for k := range x {
			n, err := normalizeNumbers(x[k])
			if err != nil {
				return nil, err
			}
			x[k] = n
		}
	}
	return v, nil
}

// asFloat is a decoded number as a float64, and whether v is a number.
func asFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case uint64:
		return float64(x), true
	case int64:
		return float64(x), true
	case float64:
		return x, true
	}
	return 0, false
}

// field is the top-level field name of a decoded document, and whether it
// is present.
func field(doc any, name string) (any, bool) {
	m, ok := doc.(map[string]any)
	if !ok {
		return nil, false
	}
	v, ok := m[name]
	return v, ok
}

// compareJSON orders two decoded values for QueryDoc's sort list: numbers
// numerically, strings and booleans naturally, anything else by its encoded
// form.
func compareJSON(a, b any) int {
	if x, ok := asFloat(a); ok {
		if y, ok := asFloat(b); ok {
			return cmp.Compare(x, y)
		}
	}
	switch x := a.(type) {
	case string:
		if y, ok := b.(string); ok {
			return strings.Compare(x, y)
		}
	case bool:
		if y, ok := b.(bool); ok {
			switch {
			case x == y:
				return 0
			case !x:
				return -1
			default:
				return 1
			}
		}
	}
	ea, _ := json.Marshal(a)
	eb, _ := json.Marshal(b)
	return bytes.Compare(ea, eb)
}

// matchesFilter evaluates one QueryDoc filter against a decoded document.
func matchesFilter(doc any, f *pb.QueryFilter) (bool, error) {
	got, _ := field(doc, f.Field)
	values := make([]any, len(f.ValuesJson))
	for i, v := range f.ValuesJson {
		values[i] = decode(v)
	}
	equal := func(v any) bool { return jsonEqual(v, got) }
	switch f.Operator {
	case pb.QueryOperator_QUERY_OPERATOR_EQ:
		return len(values) > 0 && equal(values[0]), nil
	case pb.QueryOperator_QUERY_OPERATOR_IN:
		return slices.ContainsFunc(values, equal), nil
	case pb.QueryOperator_QUERY_OPERATOR_CONTAINS:
		if len(values) == 0 {
			return false, nil
		}
		switch hay := got.(type) {
		case string:
			needle, ok := values[0].(string)
			return ok && strings.Contains(strings.ToLower(hay), strings.ToLower(needle)), nil
		case []any:
			return slices.ContainsFunc(hay, func(v any) bool { return jsonEqual(v, values[0]) }), nil
		}
		return false, nil
	case pb.QueryOperator_QUERY_OPERATOR_UNSPECIFIED:
		return false, serverError(codes.InvalidArgument, "query operator must be specified")
	default:
		return false, serverError(codes.InvalidArgument, "unknown query operator %d", f.Operator)
	}
}

// jsonEqual reports whether two values from [decodeJSON] are equal:
// structurally, with numbers of different kinds never equal.
func jsonEqual(a, b any) bool { return reflect.DeepEqual(a, b) }

// ---------------------------------------------------------------------------
// DocumentService
// ---------------------------------------------------------------------------

type documentService struct {
	pb.UnimplementedDocumentServiceServer
	st *state
}

func (d documentService) PutDoc(_ context.Context, r *pb.PutDocRequest) (*emptypb.Empty, error) {
	m := newMarker(r.RequestId, "PutDoc", r.TenantId, r.Collection, r.Id)
	st := d.st
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.absorbs(m) {
		return &emptypb.Empty{}, nil
	}
	st.tenants[r.TenantId] = true
	k := scope{r.TenantId, r.Collection}
	if st.documents[k] == nil {
		st.documents[k] = map[string][]byte{}
	}
	st.documents[k][r.Id] = bytes.Clone(r.Json)
	st.markApplied(m)
	return &emptypb.Empty{}, nil
}

func (d documentService) GetDoc(_ context.Context, r *pb.GetDocRequest) (*pb.GetDocResponse, error) {
	d.st.mu.Lock()
	defer d.st.mu.Unlock()
	body, ok := d.st.documents[scope{r.TenantId, r.Collection}][r.Id]
	if !ok {
		return nil, serverError(codes.NotFound, "document %s not found", r.Id)
	}
	return &pb.GetDocResponse{Json: bytes.Clone(body)}, nil
}

func (d documentService) DeleteDoc(_ context.Context, r *pb.DeleteDocRequest) (*emptypb.Empty, error) {
	m := newMarker(r.RequestId, "DeleteDoc", r.TenantId, r.Collection, r.Id)
	st := d.st
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.absorbs(m) {
		return &emptypb.Empty{}, nil
	}
	st.tenants[r.TenantId] = true
	// Idempotent: deleting something absent is not an error.
	delete(st.documents[scope{r.TenantId, r.Collection}], r.Id)
	st.markApplied(m)
	return &emptypb.Empty{}, nil
}

// docsOf is one collection's documents in id order. Called with the lock
// held.
func (st *state) docsOf(tenant, collection string, keep func(any) bool) []entry[docEntry] {
	all := sortedEntries(st.documents[scope{tenant, collection}], func(id string, b []byte) docEntry { return docEntry{id, b} })
	if keep == nil {
		return all
	}
	out := all[:0]
	for _, e := range all {
		if keep(decode(e.val.json)) {
			out = append(out, e)
		}
	}
	return out
}

func (d documentService) FindByField(_ context.Context, r *pb.FindByFieldRequest) (*pb.FindByFieldResponse, error) {
	wanted, err := decodeJSON(r.ValueJson)
	if err != nil {
		return nil, serverError(codes.InvalidArgument, "value_json is not JSON: %v", err)
	}
	d.st.mu.Lock()
	defer d.st.mu.Unlock()
	docs := d.st.docsOf(r.TenantId, r.Collection, func(doc any) bool {
		v, ok := field(doc, r.Field)
		return ok && jsonEqual(v, wanted)
	})
	ids, bodies, page, err := paginateDocs(docs, r.Page)
	if err != nil {
		return nil, err
	}
	return &pb.FindByFieldResponse{Json: bodies, Page: page, TotalCount: uint64(len(docs)), Ids: ids}, nil
}

func (d documentService) ListDoc(_ context.Context, r *pb.ListDocRequest) (*pb.ListDocResponse, error) {
	d.st.mu.Lock()
	defer d.st.mu.Unlock()
	docs := d.st.docsOf(r.TenantId, r.Collection, nil)
	ids, bodies, page, err := paginateDocs(docs, r.Page)
	if err != nil {
		return nil, err
	}
	return &pb.ListDocResponse{Json: bodies, Page: page, TotalCount: uint64(len(docs)), Ids: ids}, nil
}

func (d documentService) QueryDoc(_ context.Context, r *pb.QueryDocRequest) (*pb.QueryDocResponse, error) {
	d.st.mu.Lock()
	defer d.st.mu.Unlock()
	var filterErr error
	docs := d.st.docsOf(r.TenantId, r.Collection, func(doc any) bool {
		for _, f := range r.Filters {
			ok, err := matchesFilter(doc, f)
			if err != nil {
				filterErr = err
			}
			if !ok {
				return false
			}
		}
		return true
	})
	if filterErr != nil {
		return nil, filterErr
	}
	// The sort list applies in order and is tie-broken by document id, which
	// docs is already in, so stable sorts from the last key to the first are
	// all it takes.
	for i := len(r.Sort) - 1; i >= 0; i-- {
		s := r.Sort[i]
		slices.SortStableFunc(docs, func(a, b entry[docEntry]) int {
			va, _ := field(decode(a.val.json), s.Field)
			vb, _ := field(decode(b.val.json), s.Field)
			c := compareJSON(va, vb)
			if s.Direction == pb.SortDirection_SORT_DIRECTION_DESC {
				return -c
			}
			return c
		})
	}
	ids, bodies, page, err := paginateDocs(docs, r.Page)
	if err != nil {
		return nil, err
	}
	return &pb.QueryDocResponse{Json: bodies, Page: page, TotalCount: uint64(len(docs)), Ids: ids}, nil
}

// namesOf lists, in name order, the non-empty scopes of one tenant in m.
func namesOf[V any](m map[scope]map[string]V, tenant string) []entry[string] {
	byName := map[string]string{}
	for k, items := range m {
		if k.tenant == tenant && len(items) > 0 {
			byName[k.name] = k.name
		}
	}
	return sortedEntries(byName, func(_, n string) string { return n })
}

func (d documentService) ListCollections(_ context.Context, r *pb.ListCollectionsRequest) (*pb.ListCollectionsResponse, error) {
	d.st.mu.Lock()
	defer d.st.mu.Unlock()
	names := namesOf(d.st.documents, r.TenantId)
	infos := make([]entry[*pb.CollectionInfo], len(names))
	for i, n := range names {
		infos[i] = entry[*pb.CollectionInfo]{n.key, &pb.CollectionInfo{
			Collection: n.key,
			Count:      uint64(len(d.st.documents[scope{r.TenantId, n.key}])),
		}}
	}
	cols, page, err := paginate(infos, r.Page)
	if err != nil {
		return nil, err
	}
	return &pb.ListCollectionsResponse{Collections: cols, Page: page}, nil
}

// ---------------------------------------------------------------------------
// GraphService
// ---------------------------------------------------------------------------

type graphService struct {
	pb.UnimplementedGraphServiceServer
	st *state
}

func (g graphService) PutNode(_ context.Context, r *pb.PutNodeRequest) (*emptypb.Empty, error) {
	m := newMarker(r.RequestId, "PutNode", r.TenantId, r.Graph, r.NodeId)
	st := g.st
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.absorbs(m) {
		return &emptypb.Empty{}, nil
	}
	st.tenants[r.TenantId] = true
	k := scope{r.TenantId, r.Graph}
	if st.nodes[k] == nil {
		st.nodes[k] = map[string][]byte{}
	}
	st.nodes[k][r.NodeId] = bytes.Clone(r.Json)
	st.markApplied(m)
	return &emptypb.Empty{}, nil
}

func (g graphService) GetNode(_ context.Context, r *pb.GetNodeRequest) (*pb.GetNodeResponse, error) {
	g.st.mu.Lock()
	defer g.st.mu.Unlock()
	body, ok := g.st.nodes[scope{r.TenantId, r.Graph}][r.NodeId]
	if !ok {
		return nil, serverError(codes.NotFound, "node %s not found", r.NodeId)
	}
	return &pb.GetNodeResponse{Json: bytes.Clone(body)}, nil
}

func (g graphService) AddEdge(_ context.Context, r *pb.AddEdgeRequest) (*emptypb.Empty, error) {
	m := newMarker(r.RequestId, "AddEdge", r.TenantId, r.Graph, r.EdgeId)
	st := g.st
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.absorbs(m) {
		return &emptypb.Empty{}, nil
	}
	k := scope{r.TenantId, r.Graph}
	// Both endpoints must already exist as nodes. A rejection leaves no
	// marker, so a retry that first creates the node is applied.
	for _, endpoint := range []string{r.From, r.To} {
		if _, ok := st.nodes[k][endpoint]; !ok {
			return nil, serverError(codes.NotFound, "node %s not found", endpoint)
		}
	}
	// A (from, label, to) triplet names at most one edge: a second edge over
	// a taken triplet is a conflict, while the edge holding it may be
	// rewritten.
	for id, e := range st.edges[k] {
		if id != r.EdgeId && e.from == r.From && e.to == r.To && e.label == r.Label {
			return nil, serverError(codes.AlreadyExists, "an edge already connects %s -%s-> %s", r.From, r.Label, r.To)
		}
	}
	st.tenants[r.TenantId] = true
	if st.edges[k] == nil {
		st.edges[k] = map[string]*storedEdge{}
	}
	st.edges[k][r.EdgeId] = &storedEdge{from: r.From, to: r.To, label: r.Label, json: bytes.Clone(r.Json)}
	st.markApplied(m)
	return &emptypb.Empty{}, nil
}

func (g graphService) GetEdge(_ context.Context, r *pb.GetEdgeRequest) (*pb.GetEdgeResponse, error) {
	g.st.mu.Lock()
	defer g.st.mu.Unlock()
	e, ok := g.st.edges[scope{r.TenantId, r.Graph}][r.EdgeId]
	if !ok {
		return nil, serverError(codes.NotFound, "edge %s not found", r.EdgeId)
	}
	return &pb.GetEdgeResponse{From: e.from, To: e.to, Label: e.label, Json: bytes.Clone(e.json)}, nil
}

func (g graphService) DeleteEdge(_ context.Context, r *pb.DeleteEdgeRequest) (*emptypb.Empty, error) {
	m := newMarker(r.RequestId, "DeleteEdge", r.TenantId, r.Graph, r.EdgeId)
	st := g.st
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.absorbs(m) {
		return &emptypb.Empty{}, nil
	}
	st.tenants[r.TenantId] = true
	// Idempotent, like every delete on this API.
	delete(st.edges[scope{r.TenantId, r.Graph}], r.EdgeId)
	st.markApplied(m)
	return &emptypb.Empty{}, nil
}

// neighbors lists the neighbours of node over label, keyed and ordered by
// edge id. Called with the lock held.
func (st *state) neighbors(tenant, graph, node, label string, outgoing bool) []entry[*pb.Neighbor] {
	all := sortedEntries(st.edges[scope{tenant, graph}], func(id string, e *storedEdge) *storedEdge { return e })
	var out []entry[*pb.Neighbor]
	for _, en := range all {
		e := en.val
		if e.label != label {
			continue
		}
		switch {
		case outgoing && e.from == node:
			out = append(out, entry[*pb.Neighbor]{en.key, &pb.Neighbor{NodeId: e.to, EdgeId: en.key}})
		case !outgoing && e.to == node:
			out = append(out, entry[*pb.Neighbor]{en.key, &pb.Neighbor{NodeId: e.from, EdgeId: en.key}})
		}
	}
	return out
}

func (g graphService) NeighborsOut(_ context.Context, r *pb.NeighborsOutRequest) (*pb.NeighborsOutResponse, error) {
	g.st.mu.Lock()
	defer g.st.mu.Unlock()
	n, page, err := paginate(g.st.neighbors(r.TenantId, r.Graph, r.From, r.Label, true), r.Page)
	if err != nil {
		return nil, err
	}
	return &pb.NeighborsOutResponse{Neighbors: n, Page: page}, nil
}

func (g graphService) NeighborsIn(_ context.Context, r *pb.NeighborsInRequest) (*pb.NeighborsInResponse, error) {
	g.st.mu.Lock()
	defer g.st.mu.Unlock()
	n, page, err := paginate(g.st.neighbors(r.TenantId, r.Graph, r.To, r.Label, false), r.Page)
	if err != nil {
		return nil, err
	}
	return &pb.NeighborsInResponse{Neighbors: n, Page: page}, nil
}

func (g graphService) ListGraphs(_ context.Context, r *pb.ListGraphsRequest) (*pb.ListGraphsResponse, error) {
	g.st.mu.Lock()
	defer g.st.mu.Unlock()
	graphs, page, err := paginate(namesOf(g.st.nodes, r.TenantId), r.Page)
	if err != nil {
		return nil, err
	}
	return &pb.ListGraphsResponse{Graphs: graphs, Page: page}, nil
}

func (g graphService) ListNodes(_ context.Context, r *pb.ListNodesRequest) (*pb.ListNodesResponse, error) {
	g.st.mu.Lock()
	defer g.st.mu.Unlock()
	// An unknown graph is an empty page, never NOT_FOUND: a graph has no
	// existence of its own on the real server either.
	ids := sortedEntries(g.st.nodes[scope{r.TenantId, r.Graph}], func(id string, _ []byte) string { return id })
	nodes, page, err := paginate(ids, r.Page)
	if err != nil {
		return nil, err
	}
	return &pb.ListNodesResponse{NodeIds: nodes, Page: page}, nil
}

// ---------------------------------------------------------------------------
// FileService
// ---------------------------------------------------------------------------

type fileService struct {
	pb.UnimplementedFileServiceServer
	st *state
}

func (f fileService) Upload(stream grpc.ClientStreamingServer[pb.UploadRequest, emptypb.Empty]) error {
	const method = pb.FileService_Upload_FullMethodName
	st := f.st
	ctx := stream.Context()

	// Before a single message is read: a real server may answer off the
	// first message rather than at the end.
	st.mu.Lock()
	reject := st.faults.uploadReject
	st.faults.uploadReject = nil
	st.mu.Unlock()
	if reject != nil {
		return status.Error(*reject, "upload rejected before reading the stream")
	}

	auth := authorization(ctx)
	var head *pb.UploadRequest
	var data []byte
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		st.record(method, auth, msg)
		if len(msg.Chunk) > MaxUploadChunk {
			return serverError(codes.InvalidArgument, "chunk of %d bytes exceeds the %d-byte limit", len(msg.Chunk), MaxUploadChunk)
		}
		data = append(data, msg.Chunk...)
		if head == nil {
			head = msg
		}
	}
	if head == nil {
		return serverError(codes.InvalidArgument, "upload stream carried no messages at all")
	}
	if err := st.gate(ctx, method, auth); err != nil {
		return err
	}

	m := newMarker(head.RequestId, "Upload", head.TenantId, head.Bucket, head.FileId)
	// The server checks the checksum's length and never the digest.
	if len(head.Checksum) != checksumLen {
		return serverError(codes.InvalidArgument, "checksum must be exactly %d bytes, got %d", checksumLen, len(head.Checksum))
	}
	// The two dates come together or not at all. Unlike the real server,
	// this fake does not parse them, so it cannot refuse one that is not
	// RFC 3339 or that puts created_at after updated_at.
	if (head.CreatedAt == "") != (head.UpdatedAt == "") {
		return serverError(codes.InvalidArgument, "created_at and updated_at are given together, or not at all")
	}
	if uint64(len(data)) != head.SizeBytes {
		return serverError(codes.InvalidArgument, "received %d bytes but size_bytes declared %d", len(data), head.SizeBytes)
	}

	// Absorbed after the checks, so a replay whose metadata disagrees with
	// its bytes is still rejected, and before tick, because an absorbed
	// replay performs no write and must not advance the clock.
	st.mu.Lock()
	if !st.absorbs(m) {
		now := st.tick()
		st.tenants[head.TenantId] = true
		k := scope{head.TenantId, head.Bucket}
		if st.files[k] == nil {
			st.files[k] = map[string]*StoredFile{}
		}
		// Caller-supplied dates are stored as written, on a replacement
		// too; otherwise the clock stamps the write and a replaced file
		// keeps its created_at.
		created, updated := head.CreatedAt, head.UpdatedAt
		if created == "" {
			created, updated = now, now
			if old, ok := st.files[k][head.FileId]; ok {
				created = old.CreatedAt
			}
		}
		st.files[k][head.FileId] = &StoredFile{
			Bytes:       data,
			SizeBytes:   uint64(len(data)),
			ContentType: head.ContentType,
			Checksum:    bytes.Clone(head.Checksum),
			CreatedAt:   created,
			UpdatedAt:   updated,
		}
		st.markApplied(m)
	}
	st.mu.Unlock()
	return stream.SendAndClose(&emptypb.Empty{})
}

func (f fileService) Download(r *pb.DownloadRequest, stream grpc.ServerStreamingServer[pb.DownloadResponse]) error {
	const method = pb.FileService_Download_FullMethodName
	st := f.st
	ctx := stream.Context()
	auth := authorization(ctx)
	st.record(method, auth, r)
	if err := st.gate(ctx, method, auth); err != nil {
		return err
	}

	st.mu.Lock()
	file, ok := st.files[scope{r.TenantId, r.Bucket}][r.FileId]
	if !ok {
		st.mu.Unlock()
		return serverError(codes.NotFound, "file %s not found", r.FileId)
	}
	data := bytes.Clone(file.Bytes)
	tear := st.faults.downloadFail
	st.faults.downloadFail = nil
	delay := st.faults.chunkDelay
	st.mu.Unlock()

	var chunks [][]byte
	for off := 0; off < len(data); off += DownloadChunkSize {
		chunks = append(chunks, data[off:min(off+DownloadChunkSize, len(data))])
	}
	if tear != nil && tear.chunks < len(chunks) {
		chunks = chunks[:tear.chunks]
	}
	for _, c := range chunks {
		if err := sleep(ctx, delay); err != nil {
			return err
		}
		if err := stream.Send(&pb.DownloadResponse{Chunk: c}); err != nil {
			return err
		}
	}
	if tear != nil {
		return status.Errorf(tear.code, "download failed after %d chunks", tear.chunks)
	}
	return nil
}

func (f fileService) Stat(_ context.Context, r *pb.StatRequest) (*pb.StatResponse, error) {
	f.st.mu.Lock()
	defer f.st.mu.Unlock()
	file, ok := f.st.files[scope{r.TenantId, r.Bucket}][r.FileId]
	if !ok {
		return nil, serverError(codes.NotFound, "file %s not found", r.FileId)
	}
	return &pb.StatResponse{
		SizeBytes:   file.SizeBytes,
		ContentType: file.ContentType,
		Checksum:    bytes.Clone(file.Checksum),
		CreatedAt:   file.CreatedAt,
		UpdatedAt:   file.UpdatedAt,
	}, nil
}

func (f fileService) Delete(_ context.Context, r *pb.DeleteRequest) (*emptypb.Empty, error) {
	m := newMarker(r.RequestId, "Delete", r.TenantId, r.Bucket, r.FileId)
	st := f.st
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.absorbs(m) {
		return &emptypb.Empty{}, nil
	}
	st.tenants[r.TenantId] = true
	// Idempotent.
	delete(st.files[scope{r.TenantId, r.Bucket}], r.FileId)
	st.markApplied(m)
	return &emptypb.Empty{}, nil
}

func (f fileService) ListBuckets(_ context.Context, r *pb.ListBucketsRequest) (*pb.ListBucketsResponse, error) {
	f.st.mu.Lock()
	defer f.st.mu.Unlock()
	buckets, page, err := paginate(namesOf(f.st.files, r.TenantId), r.Page)
	if err != nil {
		return nil, err
	}
	return &pb.ListBucketsResponse{Buckets: buckets, Page: page}, nil
}

func (f fileService) ListFiles(_ context.Context, r *pb.ListFilesRequest) (*pb.ListFilesResponse, error) {
	f.st.mu.Lock()
	defer f.st.mu.Unlock()
	ids := sortedEntries(f.st.files[scope{r.TenantId, r.Bucket}], func(id string, _ *StoredFile) string { return id })
	files, page, err := paginate(ids, r.Page)
	if err != nil {
		return nil, err
	}
	return &pb.ListFilesResponse{FileIds: files, Page: page}, nil
}

// ---------------------------------------------------------------------------
// TenantService
// ---------------------------------------------------------------------------

type tenantService struct {
	pb.UnimplementedTenantServiceServer
	st *state
}

func (t tenantService) ListTenants(_ context.Context, r *pb.ListTenantsRequest) (*pb.ListTenantsResponse, error) {
	t.st.mu.Lock()
	defer t.st.mu.Unlock()
	ids := sortedEntries(t.st.tenants, func(id string, _ bool) string { return id })
	tenants, page, err := paginate(ids, r.Page)
	if err != nil {
		return nil, err
	}
	return &pb.ListTenantsResponse{TenantIds: tenants, Page: page}, nil
}
