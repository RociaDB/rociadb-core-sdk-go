package rociadb_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"

	rociadb "github.com/RociaDB/rociadb-core-sdk-go/v2"
	"github.com/RociaDB/rociadb-core-sdk-go/v2/auth"
)

// The examples below talk to a server, so they are compiled but not run:
// none has an Output comment. TestMarkdownExamples checks that every Go
// block of the README and the guides is the body of one of them.

func Example_quickStart() {
	ctx := context.Background()
	client, err := rociadb.New(ctx,
		rociadb.WithHost("http://127.0.0.1:50051"),
		rociadb.WithClientCredentials("https://example.com/token", "client-id", "client-secret"),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	// Write a document, and bind a graph node to it in the same call.
	err = client.PutDocument(ctx, "tenant-1", "products", "sku-123",
		map[string]any{"sku": "sku-123", "label": "Widget"},
		rociadb.DocumentWriteOptions{
			NodeBinding: &rociadb.NodeBinding{Label: "product", Graph: "catalog"},
		})
	if err != nil {
		log.Fatal(err)
	}

	// Read it back into any value encoding/json can decode into.
	var product map[string]any
	if err := client.GetDocument(ctx, "tenant-1", "products", "sku-123", &product); err != nil {
		log.Fatal(err)
	}
	fmt.Println("product =", product)

	// Write a second node and relate the two.
	err = client.PutNode(ctx, "tenant-1", "catalog", "group:grp-1",
		map[string]any{"name": "Widgets"}, rociadb.WriteOptions{})
	if err != nil {
		log.Fatal(err)
	}
	err = client.AddEdge(ctx, "tenant-1", "catalog", rociadb.EdgeInput{
		EdgeID: "edge-1",
		From:   "product:sku-123",
		To:     "group:grp-1",
		Label:  "belongs_to",
		Value:  map[string]any{"weight": 1},
	})
	if err != nil {
		log.Fatal(err)
	}

	// Upload a file: the SHA-256 digest and the 1 MiB chunking are handled here.
	err = client.UploadFile(ctx, "tenant-1", "assets", "manual.txt",
		[]byte("hello RociaDB"), rociadb.FileUploadOptions{ContentType: "text/plain"})
	if err != nil {
		log.Fatal(err)
	}
}

func Example_idempotencyKeys() {
	ctx := context.Background()
	client, err := rociadb.New(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	err = client.PutDocument(ctx, "tenant-1", "products", "sku-123",
		map[string]any{"sku": "sku-123"},
		rociadb.DocumentWriteOptions{RequestID: "reindex-job-42:sku-123"})
	if err != nil {
		log.Fatal(err)
	}

	err = client.DeleteDocument(ctx, "tenant-1", "products", "sku-124",
		rociadb.WriteOptions{RequestID: "cleanup-7:sku-124"})
	if err != nil {
		log.Fatal(err)
	}
}

func Example_pagination() {
	ctx := context.Background()
	client, err := rociadb.New(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	cursor := ""
	for {
		page, err := client.ListDocuments(ctx, "tenant-1", "products", rociadb.Limit(100), cursor)
		if err != nil {
			log.Fatal(err)
		}
		for i, document := range page.Items {
			// A server older than 1.0.0 sends no ids, so IDs may be empty.
			if len(page.IDs) == len(page.Items) {
				fmt.Printf("%s: ", page.IDs[i])
			}
			fmt.Printf("%s\n", document)
		}
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
	}
}

func ExampleIsNotFound() {
	ctx := context.Background()
	client, err := rociadb.New(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	var product map[string]any
	err = client.GetDocument(ctx, "tenant-1", "products", "sku-123", &product)
	switch {
	case err == nil:
		fmt.Println(product)
	case rociadb.IsNotFound(err):
		// "Absent" is usually a value in the caller's domain, not a failure.
		fmt.Println("no such product")
	case rociadb.IsPermissionDenied(err):
		// A valid token without the scope: refreshing it will not help.
		log.Fatal(err)
	default:
		log.Fatal(err)
	}
}

func ExampleRetry() {
	ctx := context.Background()
	client, err := rociadb.New(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	policy := rociadb.DefaultRetryPolicy()
	policy.MaxAttempts = 5
	policy.BaseDelay = 50 * time.Millisecond

	// The key is built once, outside the operation, so every attempt
	// carries the same one and the server can recognise a replay.
	opts := rociadb.WriteOptions{RequestID: "import-batch-7:node-1"}

	_, err = rociadb.Retry(ctx, policy, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, client.PutNode(ctx, "tenant-1", "catalog", "node-1",
			map[string]any{"ok": true}, opts)
	})
	if err != nil {
		log.Fatal(err)
	}
}

func ExampleWithRequestTimeout() {
	ctx := context.Background()
	client, err := rociadb.New(ctx,
		rociadb.WithHost("https://rociadb.internal:443"),
		rociadb.WithConnectTimeout(3*time.Second),
		rociadb.WithRequestTimeout(10*time.Second),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	// A file transfer is bounded by its context, never by the request timeout.
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	data, err := client.DownloadFile(ctx, "tenant-1", "reports", "large-report.csv")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(len(data), "bytes")
}

func ExampleWithClientCredentials() {
	ctx := context.Background()
	client, err := rociadb.New(ctx,
		rociadb.WithHost("https://rociadb.internal:443"),
		rociadb.WithClientCredentials("https://example.com/token", "client-id", "client-secret"),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()
}

func ExampleWithoutAuth() {
	ctx := context.Background()
	client, err := rociadb.New(ctx,
		rociadb.WithHost("http://127.0.0.1:50051"),
		rociadb.WithoutAuth(),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()
}

func ExampleClient_RefreshAuthToken() {
	ctx := context.Background()
	client, err := rociadb.New(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	var (
		sizeBytes uint64   // measured by a first pass over the file
		checksum  [32]byte // its SHA-256, from the same pass
	)
	// A chunked upload is not retried for you, since its source cannot be
	// re-read: refresh and re-issue it yourself, with a fresh reader and the
	// same request ID so the server recognises the replay.
	opts := rociadb.FileStreamUploadOptions{
		SizeBytes: sizeBytes,
		Checksum:  checksum,
		RequestID: "import-42:large-report.csv",
	}
	upload := func() error {
		f, err := os.Open("large-report.csv")
		if err != nil {
			return err
		}
		defer f.Close()
		return client.UploadFileChunked(ctx, "tenant-1", "reports", "large-report.csv", f, opts)
	}

	err = upload()
	if rociadb.IsUnauthenticated(err) {
		if err := client.RefreshAuthToken(ctx); err != nil {
			log.Fatal(err)
		}
		err = upload()
	}
	if err != nil {
		log.Fatal(err)
	}

	// Elsewhere (a health check, say) that noticed a stale token but is not
	// the caller who has to retry: mark it stale and move on, without
	// waiting for the identity provider.
	client.InvalidateAuthToken()
}

func Example_tokenManager() {
	ctx := context.Background()
	creds := auth.NewCredentials("https://example.com/token", "client-id", "client-secret")

	// A nil *http.Client means one with a 30-second timeout. Pass your own,
	// with its own timeout, to reuse a transport.
	manager, err := auth.NewTokenManager(ctx, nil, creds, nil)
	if err != nil {
		log.Fatal(err)
	}

	// Keep the token fresh in the background until stop is called.
	stop := manager.StartRefresh()
	defer stop()

	// Credentials that attach the cached token to every RPC of a
	// connection of your own.
	conn, err := grpc.NewClient("rociadb.internal:50051",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithPerRPCCredentials(manager.PerRPCCredentials()),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	// Mark the token stale without waiting; RefreshNow is the waiting form.
	manager.RequestRefresh()

	// Refresh only if less than five seconds of the token's lifetime is
	// left: the check the client runs before every streaming call.
	if err := manager.EnsureFresh(ctx, 5*time.Second); err != nil {
		log.Fatal(err)
	}
}

func ExampleClient_PutDocument() {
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
}

func ExampleClient_PutDocument_nodeBinding() {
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
}

func ExampleClient_QueryDocuments() {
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
}

func ExampleDocumentPage_DecodeAll() {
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
}

func ExampleClient_ListCollections() {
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
}

func ExampleClient_PutNode() {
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
}

func ExampleClient_GetEdge() {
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
}

func ExampleIsAlreadyExists() {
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
}

func ExampleClient_NeighborsOut() {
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
}

func ExampleClient_NeighborNodesOut() {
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
}

func ExampleClient_ListNodes() {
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
}

func ExampleClient_UploadFile() {
	ctx := context.Background()
	client, err := rociadb.New(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	err = client.UploadFile(ctx, "tenant-1", "assets", "manual.txt", []byte("hello RociaDB"),
		rociadb.FileUploadOptions{
			ContentType: "text/plain",
			RequestID:   "import-42:manual.txt",
		})
	if err != nil {
		log.Fatal(err)
	}

	metadata, err := client.StatFile(ctx, "tenant-1", "assets", "manual.txt")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(metadata.SizeBytes, "bytes,", metadata.ContentType)
}

func ExampleClient_UploadFileChunked() {
	ctx := context.Background()
	client, err := rociadb.New(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	// First pass: measure and hash, without buffering the file. Neither
	// value can be computed while sending, since both travel on the first
	// message.
	f, err := os.Open("large-report.csv")
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()
	hash := sha256.New()
	size, err := io.Copy(hash, f)
	if err != nil {
		log.Fatal(err)
	}
	var checksum [32]byte
	copy(checksum[:], hash.Sum(nil))

	// Second pass: stream it. The reader's own slicing does not matter; the
	// bytes are re-sliced into the server's 1 MiB messages.
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		log.Fatal(err)
	}
	err = client.UploadFileChunked(ctx, "tenant-1", "reports", "large-report.csv", f,
		rociadb.FileStreamUploadOptions{
			SizeBytes:   uint64(size),
			Checksum:    checksum,
			ContentType: "text/csv",
		})
	if err != nil {
		log.Fatal(err)
	}
}

func ExampleClient_UploadFileStream() {
	ctx := context.Background()
	client, err := rociadb.New(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	data := []byte("hello RociaDB")
	checksum := sha256.Sum256(data)

	// One metadata-first message carrying the whole (tiny) payload.
	requests := func(yield func(*rociadb.UploadRequest, error) bool) {
		yield(&rociadb.UploadRequest{
			TenantId:    "tenant-1",
			Bucket:      "assets",
			FileId:      "manual.txt",
			SizeBytes:   uint64(len(data)),
			ContentType: "text/plain",
			Checksum:    checksum[:],
			Chunk:       data,
			RequestId:   "import-42:manual.txt",
		}, nil)
	}
	if err := client.UploadFileStream(ctx, requests); err != nil {
		log.Fatal(err)
	}
}

func ExampleWithMaxFileBytes() {
	ctx := context.Background()
	// This deployment never stores anything over 256 MiB, so an oversized
	// upload should fail here rather than after minutes on the wire.
	client, err := rociadb.New(ctx, rociadb.WithMaxFileBytes(256<<20))
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()
}

func ExampleClient_DownloadFileVerified() {
	ctx := context.Background()
	client, err := rociadb.New(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	// Buffered, unverified.
	data, err := client.DownloadFile(ctx, "tenant-1", "assets", "manual.txt")
	if err != nil {
		log.Fatal(err)
	}

	// Buffered, and checked against what StatFile reports.
	verified, err := client.DownloadFileVerified(ctx, "tenant-1", "assets", "manual.txt")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(len(data), "/", len(verified), "bytes")
}

func ExampleClient_DownloadFileVerifiedTo() {
	ctx := context.Background()
	client, err := rociadb.New(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	// Download to a temporary name, and publish it only once it has verified.
	part, err := os.Create("report.csv.part")
	if err != nil {
		log.Fatal(err)
	}
	n, err := client.DownloadFileVerifiedTo(ctx, "tenant-1", "reports", "report.csv", part)
	if cerr := part.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		// Verification can only fail at the end, so the partial file exists
		// and is yours to remove.
		_ = os.Remove("report.csv.part")
		log.Fatal(err)
	}
	if err := os.Rename("report.csv.part", "report.csv"); err != nil {
		log.Fatal(err)
	}
	fmt.Println(n, "verified bytes")
}

func ExampleClient_DownloadFileStream() {
	ctx := context.Background()
	client, err := rociadb.New(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	metadata, err := client.StatFile(ctx, "tenant-1", "assets", "manual.txt")
	if err != nil {
		log.Fatal(err)
	}
	stream, err := client.DownloadFileStream(ctx, "tenant-1", "assets", "manual.txt")
	if err != nil {
		log.Fatal(err)
	}
	defer stream.Close()

	// The stream checks nothing; hash it by hand and compare at the end.
	hash := sha256.New()
	n, err := io.Copy(hash, stream)
	if err != nil {
		log.Fatal(err)
	}
	if uint64(n) != metadata.SizeBytes || !bytes.Equal(hash.Sum(nil), metadata.Checksum) {
		log.Fatal("the downloaded bytes do not match the recorded size and checksum")
	}
	fmt.Println(n, "bytes")
}

func ExampleClient_StatFile() {
	ctx := context.Background()
	client, err := rociadb.New(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	metadata, err := client.StatFile(ctx, "tenant-1", "assets", "manual.txt")
	if err != nil {
		log.Fatal(err)
	}
	// A timestamp prints as the server wrote it, with no parsing involved.
	fmt.Println(metadata.SizeBytes, "bytes of", metadata.ContentType, "last written", metadata.UpdatedAt)

	// Ask for an instant and you get a time.Time, and an error if the
	// server's format is not one this package reads.
	updated, err := metadata.UpdatedAt.Time()
	if err != nil {
		log.Fatal(err)
	}
	if time.Since(updated) > 24*time.Hour {
		fmt.Println("more than a day old")
	}

	// Compare timestamps as instants, never as strings: two spellings of
	// one instant are not the same text.
	created, err := metadata.CreatedAt.Time()
	if err != nil {
		log.Fatal(err)
	}
	if updated.After(created) {
		fmt.Println("this file has been replaced at least once")
	}
}

func ExampleFileTimestamp_Time() {
	ctx := context.Background()
	client, err := rociadb.New(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	metadata, err := client.StatFile(ctx, "tenant-1", "assets", "manual.txt")
	if err != nil {
		log.Fatal(err)
	}
	created, err := metadata.CreatedAt.Time()
	if err != nil {
		// Not RFC 3339: report the text the server did send, and carry on.
		fmt.Printf("created at %s (%v)\n", metadata.CreatedAt, err)
		return
	}
	fmt.Println("created at", created)
}

func ExampleClient_ListFiles() {
	ctx := context.Background()
	client, err := rociadb.New(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	buckets, err := client.ListBuckets(ctx, "tenant-1", nil, "")
	if err != nil {
		log.Fatal(err)
	}
	files, err := client.ListFiles(ctx, "tenant-1", "assets", rociadb.Limit(100), "")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(len(buckets.Items), "buckets,", len(files.Items), "files")

	err = client.DeleteFile(ctx, "tenant-1", "assets", "manual.txt", rociadb.WriteOptions{})
	if err != nil {
		log.Fatal(err)
	}
}

func ExamplePage() {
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
}

func ExampleError() {
	ctx := context.Background()
	client, err := rociadb.New(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	_, err = client.DownloadFileVerified(ctx, "tenant-1", "assets", "manual.txt")
	var rerr *rociadb.Error
	if errors.As(err, &rerr) {
		switch rerr.Kind {
		case rociadb.KindStatus:
			code, _ := rerr.Code()
			fmt.Println("the server said", code, rerr.Reason())
		case rociadb.KindSizeMismatch:
			fmt.Println("expected", rerr.ExpectedSize, "bytes, received", rerr.ActualSize)
		case rociadb.KindChecksumMismatch:
			fmt.Printf("expected %x, received %x\n", rerr.ExpectedChecksum, rerr.ActualChecksum)
		default:
			fmt.Println(rerr.Kind, "error:", rerr)
		}
	}
}

func ExampleError_Reason() {
	ctx := context.Background()
	client, err := rociadb.New(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	err = client.PutDocument(ctx, "tenant-1", "products", "sku-123",
		map[string]any{"sku": "sku-123"},
		rociadb.DocumentWriteOptions{RequestID: "reindex-job-42:sku-123"})
	var rerr *rociadb.Error
	if errors.As(err, &rerr) {
		code, _ := rerr.Code()
		switch {
		case code == codes.FailedPrecondition && rerr.Reason() == "tenant_purging":
			fmt.Println("the tenant is being erased: do not replay")
		case code == codes.ResourceExhausted && rerr.Reason() == "storage_quota_exceeded":
			fmt.Println("free space before writing again")
		case code == codes.Unavailable && rerr.Reason() == "write_timeout":
			fmt.Println("the write may have landed: replay later with the same request ID")
		}
	}
}

func ExampleRetryPolicy() {
	ctx := context.Background()
	client, err := rociadb.New(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	policy := rociadb.RetryPolicy{
		MaxAttempts: 5,
		BaseDelay:   50 * time.Millisecond,
		MaxDelay:    time.Second,
	}

	// The key is set once, outside the operation, so every attempt carries
	// the same one and the server can recognise a replay.
	edge := rociadb.EdgeInput{
		EdgeID:    "edge-1",
		From:      "product:sku-1",
		To:        "group:grp-1",
		Label:     "belongs_to",
		Value:     map[string]any{"weight": 1},
		RequestID: "import-batch-7:edge-1",
	}

	_, err = rociadb.Retry(ctx, policy, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, client.AddEdge(ctx, "tenant-1", "catalog", edge)
	})
	if err != nil {
		log.Fatal(err)
	}
}

func ExampleClient_ListTenants() {
	ctx := context.Background()
	client, err := rociadb.New(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	cursor := ""
	for {
		page, err := client.ListTenants(ctx, rociadb.Limit(100), cursor)
		if err != nil {
			log.Fatal(err)
		}
		for _, tenantID := range page.Items {
			fmt.Println("tenant =", tenantID)
		}
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
	}
}

func ExampleWithTLSConfig() {
	ctx := context.Background()
	pem, err := os.ReadFile("private-ca.pem")
	if err != nil {
		log.Fatal(err)
	}
	// Start from the system certificate store and add the private CA to it.
	roots, err := x509.SystemCertPool()
	if err != nil {
		log.Fatal(err)
	}
	if !roots.AppendCertsFromPEM(pem) {
		log.Fatal("no certificate in private-ca.pem")
	}
	client, err := rociadb.New(ctx,
		rociadb.WithHost("https://rociadb.internal:443"),
		rociadb.WithTLSConfig(&tls.Config{
			RootCAs:    roots,
			MinVersion: tls.VersionTLS12,
		}),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()
}

func ExampleWithKeepAlive() {
	ctx := context.Background()
	// Ping every 30 seconds through a NAT that drops flows idle for 60.
	client, err := rociadb.New(ctx,
		rociadb.WithHost("https://rociadb.internal:443"),
		rociadb.WithKeepAlive(30*time.Second, 5*time.Second),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()
}

func ExampleNewWithConn() {
	ctx := context.Background()
	conn, err := grpc.NewClient("unix:///run/rociadb/grpc.sock",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		log.Fatal(err)
	}
	// The connection stays the caller's: Close on the client leaves it open.
	defer conn.Close()

	client, err := rociadb.NewWithConn(ctx, conn, rociadb.WithoutAuth())
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()
}
