package rociadb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"
)

// DocumentPage is one page of document results, together with the total
// number of documents matching the request (before pagination).
//
// The cost of TotalCount is not the same across the three methods that
// produce it, because the server computes it differently for each:
//   - [Client.ListDocuments] (ListDoc): free. The server keeps a running
//     per-collection counter updated on every write, so reading it costs
//     nothing beyond the listing itself.
//   - [Client.SearchDocuments] (FindByField): a count over the matching
//     field-index entries.
//   - [Client.QueryDocuments] (QueryDoc): expensive. The server only knows
//     the total once it has filtered the complete candidate set for the
//     query, so the cost scales with the number of candidates on every
//     single call. Do not call it in a loop expecting a cheap number; fetch
//     it once and cache it if the same query is issued repeatedly.
//
// Documents are kept as raw JSON; decode one with [DocumentPage.Decode] or
// all of them with [DocumentPage.DecodeAll].
type DocumentPage struct {
	// Items holds the raw JSON of each document on this page, in the order
	// the server returned them.
	Items []json.RawMessage
	// IDs holds the id each document is stored under: IDs[i] names Items[i].
	//
	// The id lives in the document's key, not in its body, so this is the
	// only way to learn it for a document whose JSON does not repeat it, or
	// whose "id" field names something else: IDs always reports the key.
	//
	// It is empty when the server predates rocia-db 1.0.0, which does not
	// send them; from 1.0.0 on it always has the length of Items. Any other
	// length is refused with [KindDecode] rather than handed over as a list
	// that would pair documents with the wrong ids.
	IDs []string
	// NextCursor is the cursor to pass back to fetch the page after this
	// one. It is empty when this is the last page.
	NextCursor string
	// TotalCount is the total number of documents matching the request,
	// before pagination. It describes the same instant as Items, since both
	// are taken from a single state of the store, but nothing is promised
	// from one call to the next. See the type documentation for what it
	// costs.
	TotalCount uint64
}

// Decode unmarshals the document at index i of the page into v, which must
// be a non-nil pointer. A bad index, a non-pointer v or a document that does
// not fit v is a [KindDecode] error.
func (p *DocumentPage) Decode(i int, v any) error {
	if i < 0 || i >= len(p.Items) {
		return decodeError("document", fmt.Errorf("item %d is out of range for a page of %d", i, len(p.Items)))
	}
	if err := checkTarget(v); err != nil {
		return decodeError("document", err)
	}
	if err := json.Unmarshal(p.Items[i], v); err != nil {
		return decodeError("document", fmt.Errorf("item %d: %w", i, err))
	}
	return nil
}

// DecodeAll unmarshals every document of the page into v, which must be a
// non-nil pointer to a slice; the slice is replaced by one element per
// document, in page order. Decoding stops at the first document that does
// not fit, and the error names its zero-based position on the page; v is
// left untouched in that case.
func (p *DocumentPage) DecodeAll(v any) error {
	if err := checkTarget(v); err != nil {
		return decodeError("documents", err)
	}
	slice := reflect.ValueOf(v).Elem()
	if slice.Kind() != reflect.Slice {
		return decodeError("documents", errors.New("the target must be a pointer to a slice"))
	}
	out := reflect.MakeSlice(slice.Type(), 0, len(p.Items))
	for i, raw := range p.Items {
		elem := reflect.New(slice.Type().Elem())
		if err := json.Unmarshal(raw, elem.Interface()); err != nil {
			return decodeError("documents", fmt.Errorf("item %d: %w", i, err))
		}
		out = reflect.Append(out, elem.Elem())
	}
	slice.Set(out)
	return nil
}

// checkTarget reports an error unless v is a non-nil pointer, the only kind
// of target json.Unmarshal accepts.
func checkTarget(v any) error {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return errors.New("the target must be a non-nil pointer")
	}
	return nil
}

// NodeBinding is a document's graph node binding: the Label the node id is
// built from and the Graph it is written to.
//
// Set it on [DocumentWriteOptions.NodeBinding] to have [Client.PutDocument]
// also upsert the graph node "{Label}:{documentID}", carrying
// {"collection": .., "id": ..} as its properties, so the document can be
// reached by graph traversal.
type NodeBinding struct {
	// Label is prefixed to the document id to form the graph node id, as
	// "{Label}:{documentID}".
	Label string
	// Graph is the name of the graph the node is written to.
	Graph string
}

// DocumentWriteOptions are the per-call options of [Client.PutDocument]: an
// idempotency key, and optionally a graph node to bind the document to.
//
// The server deduplicates a write on (tenant, operation, target, request
// id); see [WriteOptions] for what the key does. When RequestID is empty the
// SDK generates "put_document:{collection}:<uuid>", and the node binding's
// own write deliberately reuses the same key: the server's deduplication
// scope includes the operation, so the PutDoc and PutNode markers cannot
// collide, and replaying the whole call stays idempotent.
type DocumentWriteOptions struct {
	// RequestID is the idempotency key for the document write. Empty lets
	// the SDK generate one.
	RequestID string
	// NodeBinding, when non-nil, upserts a graph node alongside the
	// document. Nil writes the document only.
	NodeBinding *NodeBinding
}

// QueryOperator is a comparison of a document field against filter values.
type QueryOperator int

const (
	// QueryEq matches when the field equals the single value given.
	QueryEq QueryOperator = iota + 1
	// QueryIn matches when the field equals any one of the values given.
	QueryIn
	// QueryContains matches when the field contains the single value given
	// as a case-insensitive substring. A term shorter than three characters
	// is not indexable, and the server refuses a query in which no filter
	// is indexable with INVALID_ARGUMENT rather than serving it from a full
	// scan; pair a short term with a [QueryEq] or [QueryIn] filter on
	// another field.
	QueryContains
)

// proto maps the operator onto its wire constant; an unknown value maps to
// the unspecified operator, which the server refuses.
func (o QueryOperator) proto() pb.QueryOperator {
	switch o {
	case QueryEq:
		return pb.QueryOperator_QUERY_OPERATOR_EQ
	case QueryIn:
		return pb.QueryOperator_QUERY_OPERATOR_IN
	case QueryContains:
		return pb.QueryOperator_QUERY_OPERATOR_CONTAINS
	}
	return pb.QueryOperator_QUERY_OPERATOR_UNSPECIFIED
}

// SortDirection is the direction a query sorts a field in.
type SortDirection int

const (
	// SortAsc sorts in ascending order.
	SortAsc SortDirection = iota + 1
	// SortDesc sorts in descending order.
	SortDesc
)

// proto maps the direction onto its wire constant; an unknown value maps to
// the unspecified direction, which the server refuses.
func (d SortDirection) proto() pb.SortDirection {
	switch d {
	case SortAsc:
		return pb.SortDirection_SORT_DIRECTION_ASC
	case SortDesc:
		return pb.SortDirection_SORT_DIRECTION_DESC
	}
	return pb.SortDirection_SORT_DIRECTION_UNSPECIFIED
}

// QueryFilter is one filter of [Client.QueryDocuments]. Every filter of a
// query is combined with logical AND.
type QueryFilter struct {
	// Field is the name of the document field to compare.
	Field string
	// Operator says how Field is compared against Values.
	Operator QueryOperator
	// Values are compared against, each encoded to JSON before being sent.
	// How many the server expects depends on Operator: [QueryEq] and
	// [QueryContains] take one, [QueryIn] takes the set to match. That count
	// is the server's contract, not the SDK's.
	Values []any
}

// QuerySort is one entry of the sort list of [Client.QueryDocuments]. The
// list is applied in the order given, and results are always tie-broken by
// document id, so the ordering is total and stable across pages.
type QuerySort struct {
	// Field is the name of the document field to sort on.
	Field string
	// Direction is the direction to sort Field in.
	Direction SortDirection
}

// PutDocument creates or replaces one document, and optionally binds a graph
// node to it.
//
// This is a complete replacement, not a partial merge: value, encoded with
// encoding/json, becomes the document's entire body. Writing an object that
// leaves out fields the current version has deletes them. The server has no
// merge or patch operation: to update part of a document, read it with
// [Client.GetDocument], change the decoded value, and write the complete
// result back here. A value that cannot be encoded is a [KindEncode] error,
// reported before anything is sent.
//
// With opts.NodeBinding, this also upserts the graph node
// "{Label}:{documentID}" in the binding's graph, carrying
// {"collection": .., "id": ..} as its properties. That second write is not
// atomic with the first: the document is written first and the node second,
// so if the node write fails the document is left in place without its
// binding. Callers that need both or neither must handle that themselves, by
// retrying (the two writes share one idempotency key, so a replay of the
// whole call is safe) or by treating a document without its expected node
// as needing repair.
//
// See [DocumentWriteOptions] for the idempotency key used when
// opts.RequestID is empty.
func (c *Client) PutDocument(ctx context.Context, tenantID, collection, documentID string, value any, opts DocumentWriteOptions) error {
	requestID := requestKey(opts.RequestID, "put_document:"+collection+":")
	// Both payloads are encoded before anything is sent, so an encoding
	// failure never leaves a half-done write behind.
	var node *pb.PutNodeRequest
	if opts.NodeBinding != nil {
		props, err := json.Marshal(map[string]string{"collection": collection, "id": documentID})
		if err != nil {
			return encodeError("node json", err)
		}
		node = &pb.PutNodeRequest{
			TenantId:  tenantID,
			Graph:     opts.NodeBinding.Graph,
			NodeId:    opts.NodeBinding.Label + ":" + documentID,
			Json:      props,
			RequestId: requestID,
		}
	}
	body, err := json.Marshal(value)
	if err != nil {
		return encodeError("document json", err)
	}
	c.logger.Debug("upserting document", "tenant_id", tenantID, "collection", collection,
		"document_id", documentID, "has_node_binding", node != nil)
	req := &pb.PutDocRequest{TenantId: tenantID, Collection: collection, Id: documentID, Json: body, RequestId: requestID}
	if _, err := unary(c, ctx, "failed to upsert document", req, c.docs.PutDoc); err != nil {
		return err
	}
	if node == nil {
		return nil
	}
	c.logger.Debug("upserting graph node binding for document", "tenant_id", tenantID, "collection", collection,
		"document_id", documentID, "graph", node.Graph, "node_id", node.NodeId)
	_, err = unary(c, ctx, "failed to upsert graph node binding", node, c.graph.PutNode)
	return err
}

// GetDocument fetches a single document by id and decodes its JSON into out,
// which must be a non-nil pointer; anything else is a [KindDecode] error,
// reported before anything is sent. A document that does not fit out is a
// [KindDecode] error too, and out may then be partly filled.
//
// Unlike the listings, it returns the value directly rather than a
// [DocumentPage]: there is nothing to paginate when fetching by id. An
// unknown documentID is NOT_FOUND (see [IsNotFound]).
func (c *Client) GetDocument(ctx context.Context, tenantID, collection, documentID string, out any) error {
	if err := checkTarget(out); err != nil {
		return decodeError("document", err)
	}
	c.logger.Debug("loading document", "tenant_id", tenantID, "collection", collection, "document_id", documentID)
	req := &pb.GetDocRequest{TenantId: tenantID, Collection: collection, Id: documentID}
	resp, err := unary(c, ctx, "failed to load document", req, c.docs.GetDoc)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(resp.Json, out); err != nil {
		return decodeError("document", err)
	}
	return nil
}

// DeleteDocument deletes one document.
//
// It is idempotent: deleting a documentID that does not exist succeeds
// rather than returning NOT_FOUND, and deleting the same document a second
// time succeeds too. The cost of that is real: a caller that got collection
// or documentID wrong is not told so. Read the document first, with
// [Client.GetDocument], when you need to know whether it was there.
//
// See [WriteOptions] for the idempotency key; when opts.RequestID is empty
// the SDK generates "delete_document:{collection}:<uuid>".
func (c *Client) DeleteDocument(ctx context.Context, tenantID, collection, documentID string, opts WriteOptions) error {
	c.logger.Debug("deleting document", "tenant_id", tenantID, "collection", collection, "document_id", documentID)
	req := &pb.DeleteDocRequest{
		TenantId:   tenantID,
		Collection: collection,
		Id:         documentID,
		RequestId:  requestKey(opts.RequestID, "delete_document:"+collection+":"),
	}
	_, err := unary(c, ctx, "failed to delete document", req, c.docs.DeleteDoc)
	return err
}

// ListDocuments returns one page of every document in collection. A nil
// limit selects the default page size of 20; an empty cursor asks for the
// first page.
//
// TotalCount on the result is free: the server keeps a running
// per-collection counter updated on every write. See [DocumentPage] for how
// this compares with [Client.SearchDocuments] and [Client.QueryDocuments].
func (c *Client) ListDocuments(ctx context.Context, tenantID, collection string, limit *uint32, cursor string) (*DocumentPage, error) {
	c.logger.Debug("listing documents", "tenant_id", tenantID, "collection", collection,
		"limit", effectiveLimit(limit), "cursor", cursor)
	page, err := pageRequest(limit, cursor)
	if err != nil {
		return nil, err
	}
	req := &pb.ListDocRequest{TenantId: tenantID, Collection: collection, Page: page}
	resp, err := unary(c, ctx, "failed to list documents", req, c.docs.ListDoc)
	if err != nil {
		return nil, err
	}
	return newDocumentPage("listed documents", resp.Json, resp.Ids, resp.Page, resp.TotalCount)
}

// SearchDocuments finds the documents whose field equals value. The value is
// encoded with encoding/json (an unencodable one is a [KindEncode] error) and
// compared against the field index.
//
// TotalCount on the result is a count over the matching field-index entries;
// see [DocumentPage] for how this compares with [Client.ListDocuments] and
// [Client.QueryDocuments]. A nil limit selects the default page size of 20.
func (c *Client) SearchDocuments(ctx context.Context, tenantID, collection, field string, value any, limit *uint32, cursor string) (*DocumentPage, error) {
	c.logger.Debug("searching documents by field", "tenant_id", tenantID, "collection", collection,
		"search_field", field, "limit", effectiveLimit(limit), "cursor", cursor)
	valueJSON, err := json.Marshal(value)
	if err != nil {
		return nil, encodeError("search value", err)
	}
	page, err := pageRequest(limit, cursor)
	if err != nil {
		return nil, err
	}
	req := &pb.FindByFieldRequest{TenantId: tenantID, Collection: collection, Field: field, ValueJson: valueJSON, Page: page}
	resp, err := unary(c, ctx, "failed to search documents", req, c.docs.FindByField)
	if err != nil {
		return nil, err
	}
	return newDocumentPage("search results", resp.Json, resp.Ids, resp.Page, resp.TotalCount)
}

// QueryDocuments executes a paginated multi-filter query. The server applies
// the filters with logical AND and the sort list in order. The returned
// NextCursor is an opaque server cursor that should be fed back unchanged. A
// filter value that cannot be encoded is a [KindEncode] error.
//
// TotalCount on the result is expensive: the server only knows it after
// filtering the complete candidate set for the query, so the cost scales with
// the number of candidates on every call. Never call this in a loop just to
// get a count; see [DocumentPage] for the full comparison with
// [Client.ListDocuments] and [Client.SearchDocuments].
func (c *Client) QueryDocuments(ctx context.Context, tenantID, collection string, filters []QueryFilter, sort []QuerySort, limit *uint32, cursor string) (*DocumentPage, error) {
	c.logger.Debug("querying documents", "tenant_id", tenantID, "collection", collection,
		"filter_count", len(filters), "sort_count", len(sort), "limit", effectiveLimit(limit), "cursor", cursor)
	wireFilters := make([]*pb.QueryFilter, 0, len(filters))
	for _, f := range filters {
		values := make([][]byte, 0, len(f.Values))
		for _, v := range f.Values {
			b, err := json.Marshal(v)
			if err != nil {
				return nil, encodeError("query filter value", err)
			}
			values = append(values, b)
		}
		wireFilters = append(wireFilters, &pb.QueryFilter{Field: f.Field, Operator: f.Operator.proto(), ValuesJson: values})
	}
	wireSort := make([]*pb.QuerySort, 0, len(sort))
	for _, s := range sort {
		wireSort = append(wireSort, &pb.QuerySort{Field: s.Field, Direction: s.Direction.proto()})
	}
	page, err := pageRequest(limit, cursor)
	if err != nil {
		return nil, err
	}
	req := &pb.QueryDocRequest{TenantId: tenantID, Collection: collection, Filters: wireFilters, Sort: wireSort, Page: page}
	resp, err := unary(c, ctx, "failed to query documents", req, c.docs.QueryDoc)
	if err != nil {
		return nil, err
	}
	return newDocumentPage("queried documents", resp.Json, resp.Ids, resp.Page, resp.TotalCount)
}

// ListCollections lists the document collections of a tenant that hold at
// least one document; each [CollectionInfo] carries its document count. A nil
// limit selects the default page size of 20.
func (c *Client) ListCollections(ctx context.Context, tenantID string, limit *uint32, cursor string) (*Page[*CollectionInfo], error) {
	c.logger.Debug("listing collections", "tenant_id", tenantID, "limit", effectiveLimit(limit), "cursor", cursor)
	page, err := pageRequest(limit, cursor)
	if err != nil {
		return nil, err
	}
	req := &pb.ListCollectionsRequest{TenantId: tenantID, Page: page}
	resp, err := unary(c, ctx, "failed to list collections", req, c.docs.ListCollections)
	if err != nil {
		return nil, err
	}
	return &Page[*CollectionInfo]{Items: resp.Collections, NextCursor: nextCursor(resp.Page)}, nil
}

// newDocumentPage assembles a DocumentPage from the three document RPCs'
// shared response shape, checking that ids pairs with the documents.
func newDocumentPage(what string, docs [][]byte, ids []string, page *pb.PageResponse, total uint64) (*DocumentPage, error) {
	if len(ids) != 0 && len(ids) != len(docs) {
		return nil, decodeError(what, fmt.Errorf("the server returned %d ids for %d documents", len(ids), len(docs)))
	}
	items := make([]json.RawMessage, len(docs))
	for i, d := range docs {
		items[i] = json.RawMessage(d)
	}
	return &DocumentPage{Items: items, IDs: ids, NextCursor: nextCursor(page), TotalCount: total}, nil
}
