package rociadb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"
	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/testharness"
)

const (
	downloadMethod = pb.FileService_Download_FullMethodName
	downloadOp     = "failed to download file"
)

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// streamClient builds a client against s, authenticating against idp when
// it is not nil.
func streamClient(t *testing.T, s *testharness.Server, idp *testharness.IdP, opts ...Option) (*Client, *lockedBuffer) {
	t.Helper()
	logs := &lockedBuffer{}
	all := []Option{WithHost(s.Addr()), WithLogger(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))}
	if idp == nil {
		all = append(all, WithoutAuth())
	} else {
		all = append(all, WithClientCredentials(idp.URL(), "stream-client", "stream-secret"))
	}
	c, err := New(context.Background(), append(all, opts...)...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, logs
}

// storeFile uploads data as tenant/bucket/file through a raw connection.
func storeFile(t *testing.T, s *testharness.Server, data []byte) {
	t.Helper()
	cc, err := grpc.NewClient(strings.TrimPrefix(s.Addr(), "http://"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer cc.Close()
	stream, err := pb.NewFileServiceClient(cc).Upload(context.Background())
	if err != nil {
		t.Fatalf("Upload: %v", err)
	}
	sum := sha256.Sum256(data)
	head := &pb.UploadRequest{TenantId: "t", Bucket: "b", FileId: "f", SizeBytes: uint64(len(data)), Checksum: sum[:], Chunk: data}
	if err := stream.Send(head); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if _, err := stream.CloseAndRecv(); err != nil {
		t.Fatalf("CloseAndRecv: %v", err)
	}
	s.ClearRequests()
}

func download(c *Client, file string) (grpc.ServerStreamingClient[pb.DownloadResponse], error) {
	req := &pb.DownloadRequest{TenantId: "t", Bucket: "b", FileId: file}
	return serverStreaming(c, context.Background(), downloadOp, req, c.files.Download)
}

func drain(t *testing.T, stream grpc.ServerStreamingClient[pb.DownloadResponse]) []byte {
	t.Helper()
	var out []byte
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		out = append(out, msg.Chunk...)
	}
}

func TestServerStreamingOpensAStream(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	storeFile(t, s, []byte("payload"))
	c, _ := streamClient(t, s, idp)
	stream, err := download(c, "f")
	if err != nil {
		t.Fatalf("serverStreaming: %v", err)
	}
	if got := drain(t, stream); string(got) != "payload" {
		t.Fatalf("downloaded %q", got)
	}
	if recs := s.Requests(downloadMethod); len(recs) != 1 || recs[0].Authorization != "Bearer token-1" {
		t.Fatalf("the stream must carry the token: %+v", recs)
	}
}

func TestServerStreamingReplaysARejectedOpen(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	storeFile(t, s, []byte("payload"))
	c, _ := streamClient(t, s, idp)
	s.FailNext(downloadMethod, 1, codes.Unauthenticated, "rejected")

	stream, err := download(c, "f")
	if err != nil {
		t.Fatalf("the replayed open must succeed: %v", err)
	}
	if got := drain(t, stream); string(got) != "payload" {
		t.Fatalf("downloaded %q", got)
	}
	if idp.Requests() != 2 || s.CallCount(downloadMethod) != 2 {
		t.Fatalf("one refresh and one replay expected: idp %d, calls %d", idp.Requests(), s.CallCount(downloadMethod))
	}
	recs := s.Requests(downloadMethod)
	if recs[0].Authorization != "Bearer token-1" || recs[1].Authorization != "Bearer token-2" {
		t.Fatalf("the replay must carry the new token: %q, %q", recs[0].Authorization, recs[1].Authorization)
	}
}

func TestServerStreamingSurfacesASecondRejection(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	c, _ := streamClient(t, s, idp)
	s.FailNext(downloadMethod, 2, codes.Unauthenticated, "rejected")

	_, err := download(c, "f")
	e := wantKind(t, err, KindStatus)
	if !IsUnauthenticated(err) || e.Reason() != "unauthenticated" || e.Op != downloadOp {
		t.Fatalf("want the second UNAUTHENTICATED with its reason and op, got %v (reason %q)", err, e.Reason())
	}
	if idp.Requests() != 2 || s.CallCount(downloadMethod) != 2 {
		t.Fatalf("one refresh and one replay expected: idp %d, calls %d", idp.Requests(), s.CallCount(downloadMethod))
	}
}

func TestServerStreamingRejectionCarriesItsCode(t *testing.T) {
	s := testharness.NewServer(t)
	c, _ := streamClient(t, s, nil)
	_, err := download(c, "missing")
	if !IsNotFound(err) {
		t.Fatalf("a missing file must surface as NOT_FOUND from the open, got %v", err)
	}
	if e := wantKind(t, err, KindStatus); e.Reason() != "not_found" {
		t.Fatalf("Reason() = %q", e.Reason())
	}
}

func TestServerStreamingOfAnEmptyFile(t *testing.T) {
	s := testharness.NewServer(t)
	storeFile(t, s, nil)
	c, _ := streamClient(t, s, nil)
	stream, err := download(c, "f")
	if err != nil {
		t.Fatalf("an empty file must open: %v", err)
	}
	if got := drain(t, stream); len(got) != 0 {
		t.Fatalf("downloaded %q", got)
	}
}

func TestRequestTimeoutDoesNotApplyToAStream(t *testing.T) {
	s := testharness.NewServer(t)
	storeFile(t, s, []byte("payload"))
	c, _ := streamClient(t, s, nil, WithRequestTimeout(50*time.Millisecond))
	s.Delay(downloadMethod, 200*time.Millisecond)
	s.DelayDownloadChunks(100 * time.Millisecond)
	stream, err := download(c, "f")
	if err != nil {
		t.Fatalf("a stream must not inherit the unary deadline: %v", err)
	}
	if got := drain(t, stream); string(got) != "payload" {
		t.Fatalf("downloaded %q", got)
	}
}

func TestServerStreamingAfterClose(t *testing.T) {
	s := testharness.NewServer(t)
	c, _ := streamClient(t, s, nil)
	_ = c.Close()
	_, err := download(c, "f")
	wantKind(t, err, KindConnection)
	if s.CallCount(downloadMethod) != 0 {
		t.Fatal("a closed client must send nothing")
	}
}

func TestRefreshBeforeStreamIsANoOpWhileFresh(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	c, _ := streamClient(t, s, idp)
	c.refreshBeforeStream(context.Background(), downloadOp)
	if idp.Requests() != 1 {
		t.Fatalf("a fresh token must not be re-fetched, idp saw %d", idp.Requests())
	}

	plain, _ := streamClient(t, s, nil)
	plain.refreshBeforeStream(context.Background(), downloadOp) // no token manager: nothing to do
}

func TestRefreshBeforeStreamRefreshesANearlyExpiredToken(t *testing.T) {
	// Four seconds is inside the five-second margin from the first moment.
	idp := testharness.NewIdP(t, testharness.WithExpiresIn(4))
	s := testharness.NewServer(t)
	c, _ := streamClient(t, s, idp)
	c.refreshBeforeStream(context.Background(), downloadOp)
	if idp.Requests() < 2 {
		t.Fatalf("a token inside the margin must be refreshed, idp saw %d", idp.Requests())
	}
}

func TestRefreshBeforeStreamFailureOnlyWarns(t *testing.T) {
	idp := testharness.NewIdP(t, testharness.WithExpiresIn(4))
	s := testharness.NewServer(t)
	c, logs := streamClient(t, s, idp)
	idp.FailNext(1, 500)
	c.refreshBeforeStream(context.Background(), downloadOp)
	out := logs.String()
	if !strings.Contains(out, `level=WARN msg="refreshing the auth token before a streaming RPC failed`) {
		t.Fatalf("a failed pre-flight refresh must be a warning, got:\n%s", out)
	}
	if strings.Contains(out, idp.URL()) || strings.Contains(out, "stream-secret") || strings.Contains(out, "stream-client") {
		t.Fatalf("the warning must not carry a credential, got:\n%s", out)
	}
}

func TestRefreshBeforeStreamIsSilentOnAnEndedContext(t *testing.T) {
	idp := testharness.NewIdP(t, testharness.WithExpiresIn(4))
	s := testharness.NewServer(t)
	c, logs := streamClient(t, s, idp)
	before := idp.Requests()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c.refreshBeforeStream(ctx, downloadOp)
	if strings.Contains(logs.String(), "before a streaming RPC") {
		t.Fatalf("a cancelled caller must not produce a warning, got:\n%s", logs.String())
	}
	if idp.Requests() != before {
		t.Fatal("nothing may be fetched for a caller whose context already ended")
	}
}

func TestDownloadAfterCloseSkipsThePreflightRefresh(t *testing.T) {
	// Four seconds is inside the pre-flight margin, so an open client would
	// refresh before opening the stream.
	idp := testharness.NewIdP(t, testharness.WithExpiresIn(4))
	s := testharness.NewServer(t)
	c, _ := streamClient(t, s, idp)
	_ = c.Close()
	before := idp.Requests()
	_, err := c.DownloadFileStream(context.Background(), "t", "b", "f")
	wantKind(t, err, KindConnection)
	if _, err := c.DownloadFile(context.Background(), "t", "b", "f"); err == nil {
		t.Fatal("a closed client must refuse a download")
	}
	if idp.Requests() != before || s.CallCount(downloadMethod) != 0 {
		t.Fatalf("a closed client must reach neither the identity provider (%d -> %d) nor the server", before, idp.Requests())
	}
}

func TestRefreshForReplayDecision(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	c, _ := streamClient(t, s, idp)
	ctx := context.Background()

	unauth := &Error{Kind: KindStatus, Err: statusErr(codes.Unauthenticated)}
	if c.refreshForReplay(ctx, "op", &Error{Kind: KindStatus, Err: statusErr(codes.NotFound)}) {
		t.Fatal("only UNAUTHENTICATED is replayed")
	}
	if c.refreshForReplay(ctx, "op", validationError("v")) {
		t.Fatal("a non-status error is never replayed")
	}
	if idp.Requests() != 1 {
		t.Fatal("no refresh may happen for a code that is not replayed")
	}
	if !c.refreshForReplay(ctx, "op", unauth) || idp.Requests() != 2 {
		t.Fatalf("UNAUTHENTICATED must refresh once and replay, idp saw %d", idp.Requests())
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if c.refreshForReplay(cancelled, "op", unauth) {
		t.Fatal("a caller whose context has ended is not replayed")
	}

	plain, _ := streamClient(t, s, nil)
	if plain.refreshForReplay(ctx, "op", unauth) {
		t.Fatal("with auth disabled nothing is replayed")
	}
}

func TestCallOptions(t *testing.T) {
	s := testharness.NewServer(t)
	plain, _ := streamClient(t, s, nil)
	if n := len(plain.callOptions()); n != 0 {
		t.Fatalf("a plain client with no decode ceiling adds no call option, got %d", n)
	}
	idp := testharness.NewIdP(t)
	authed, _ := streamClient(t, s, idp, WithMaxDecodingMessageSize(1<<20), WithMaxFileBytes(42))
	if n := len(authed.callOptions()); n != 2 {
		t.Fatalf("credentials and the decode ceiling are two call options, got %d", n)
	}
	if authed.maxFileBytes != 42 {
		t.Fatalf("maxFileBytes = %d", authed.maxFileBytes)
	}
	a, b := authed.callOptions(), authed.callOptions()
	a[0] = nil
	if b[0] == nil {
		t.Fatal("callOptions must return a fresh slice")
	}
}

func statusErr(code codes.Code) error { return status.Error(code, "scripted") }
