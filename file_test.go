package rociadb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"
)

const mib = uploadChunkSize

// testHead is the first-message metadata the chunking tests do not vary.
func testHead(contentType, requestID string) uploadHead {
	return uploadHead{tenantID: "tenant", bucket: "bucket", fileID: "file", contentType: contentType, requestID: requestID}
}

func filled(n int, b byte) []byte { return bytes.Repeat([]byte{b}, n) }

func patterned(n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = byte(i % 251)
	}
	return out
}

func wantKindOf(t *testing.T, err error, kind Kind) *Error {
	t.Helper()
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("error %v (%T) is not an *Error", err, err)
	}
	if e.Kind != kind {
		t.Fatalf("kind = %v (%v), want %v", e.Kind, err, kind)
	}
	return e
}

func TestDefaultUploadKey(t *testing.T) {
	a, b := defaultUploadKey(), defaultUploadKey()
	re := regexp.MustCompile(`^upload_file:[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	if !re.MatchString(a) || a == b {
		t.Fatalf("keys %q, %q", a, b)
	}
}

func TestChunkUploadRequestsAtExactlyOneMebibyte(t *testing.T) {
	data := filled(mib+10, 7)
	reqs := chunkUploadRequests(testHead("text/plain", "stable-request"), data)
	if len(reqs) != 2 || len(reqs[0].Chunk) != mib || len(reqs[1].Chunk) != 10 {
		t.Fatalf("chunks %d", len(reqs))
	}
	if reqs[0].SizeBytes != uint64(len(data)) || reqs[1].SizeBytes != 0 {
		t.Fatal("size_bytes on the first message only")
	}
	if reqs[0].TenantId != "tenant" || reqs[1].TenantId != "" {
		t.Fatal("tenant on the first message only")
	}
	if len(reqs[0].Checksum) != 32 || len(reqs[1].Checksum) != 0 {
		t.Fatal("checksum on the first message only")
	}
	if reqs[0].RequestId != "stable-request" || reqs[1].RequestId != "" {
		t.Fatal("request id on the first message only")
	}
	if reqs[0].ContentType != "text/plain" || reqs[1].ContentType != "" {
		t.Fatal("content type on the first message only")
	}
}

func TestChunkingMatchesTheServerContract(t *testing.T) {
	for _, total := range []int{0, 1, mib, mib + 1, 2*mib + mib/2} {
		reqs := chunkUploadRequests(testHead(defaultContentType, "req"), filled(total, 9))
		if len(reqs) == 0 || reqs[0].SizeBytes != uint64(total) {
			t.Fatalf("%d: %d requests", total, len(reqs))
		}
		sum := 0
		for _, r := range reqs {
			sum += len(r.Chunk)
		}
		if sum != total {
			t.Fatalf("%d: sent %d", total, sum)
		}
		if total == 0 {
			if len(reqs) != 1 || len(reqs[0].Chunk) != 0 {
				t.Fatal("a zero-byte file is one empty message")
			}
			continue
		}
		for _, r := range reqs[:len(reqs)-1] {
			if len(r.Chunk) != mib {
				t.Fatalf("%d: a leading chunk of %d", total, len(r.Chunk))
			}
		}
		if last := len(reqs[len(reqs)-1].Chunk); last == 0 || last > mib {
			t.Fatalf("%d: last chunk %d", total, last)
		}
	}
}

func TestUploadDatesRideOnTheFirstMessageOnlyOnBothPaths(t *testing.T) {
	head := testHead("text/plain", "req")
	head.createdAt, head.updatedAt = "2024-01-01T00:00:00Z", "2024-02-01T00:00:00Z"
	buffered := chunkUploadRequests(head, filled(mib+1, 1))
	streamed, err := collectRechunked(head, mib+1, &itemReader{items: []item{{data: filled(mib+1, 1)}}})
	if err != nil {
		t.Fatal(err)
	}
	for _, reqs := range [][]*pb.UploadRequest{buffered, streamed} {
		if len(reqs) != 2 || reqs[0].CreatedAt != head.createdAt || reqs[0].UpdatedAt != head.updatedAt || reqs[1].CreatedAt != "" || reqs[1].UpdatedAt != "" {
			t.Fatalf("dates %v", reqs)
		}
	}
}

func TestFileTimestampsEncoding(t *testing.T) {
	var none *FileTimestamps
	if c, u := none.wire(); c != "" || u != "" {
		t.Fatalf("nil = %q, %q", c, u)
	}
	ts, _ := (FileTimestamp{raw: "2024-03-01T12:30:45.5+02:00"}).Time()
	created, _ := (FileTimestamp{raw: "2024-01-01T00:00:00Z"}).Time()
	if c, u := (&FileTimestamps{CreatedAt: created, UpdatedAt: ts}).wire(); c != "2024-01-01T00:00:00Z" || u != "2024-03-01T12:30:45.5+02:00" {
		t.Fatalf("encoded %q, %q", c, u)
	}
	if c, u := (&FileTimestamps{CreatedAt: created}).wire(); c != "2024-01-01T00:00:00Z" || u != "" {
		t.Fatalf("a zero time is sent empty: %q, %q", c, u)
	}
}

func TestResolveChecksum(t *testing.T) {
	got := resolveChecksum(nil, []byte("hello world"))
	if hex.EncodeToString(got[:]) != "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9" {
		t.Fatalf("sha256(hello world) = %x", got)
	}
	first, second := resolveChecksum(nil, []byte("payload-a")), resolveChecksum(nil, []byte("payload-a"))
	if first != second || first == resolveChecksum(nil, []byte("payload-b")) {
		t.Fatal("deterministic and content dependent")
	}
	supplied := [32]byte{42}
	if resolveChecksum(&supplied, []byte("irrelevant")) != supplied {
		t.Fatal("a supplied digest is sent as is")
	}
}

func TestPreallocationIsCapped(t *testing.T) {
	if maxPreallocatedDownloadBytes != 64<<20 || maxPreallocatedDownloadBytes >= defaultMaxFileBytes {
		t.Fatal("cap")
	}
	for _, reported := range []uint64{0, 1, 4096, maxPreallocatedDownloadBytes, ^uint64(0)} {
		if c := preallocatedDownloadCapacity(reported); uint64(c) > maxPreallocatedDownloadBytes {
			t.Fatalf("%d reserves %d", reported, c)
		}
	}
	if preallocatedDownloadCapacity(4096) != 4096 || preallocatedDownloadCapacity(^uint64(0)) != maxPreallocatedDownloadBytes {
		t.Fatal("exact below the cap, the cap above it")
	}
}

// failingWriter takes allowed bytes and then fails every further write.
type failingWriter struct{ written, allowed int }

var errDestinationGone = errors.New("the download destination went away")

func (w *failingWriter) Write(p []byte) (int, error) {
	room := w.allowed - w.written
	if room <= 0 {
		return 0, errDestinationGone
	}
	n := min(room, len(p))
	w.written += n
	if n < len(p) {
		return n, errDestinationGone
	}
	return n, nil
}

// verify drives a verifiedDownload over chunks into w as the client does.
func verify(expectedSize uint64, checksum []byte, chunks [][]byte, w io.Writer) (uint64, error) {
	v := newVerifiedDownload(expectedSize)
	for _, c := range chunks {
		if err := v.absorb(w, c); err != nil {
			return 0, err
		}
	}
	return v.finish(checksum)
}

func split(b []byte, n int) [][]byte {
	var out [][]byte
	for len(b) > n {
		out = append(out, b[:n])
		b = b[n:]
	}
	return append(out, b)
}

func TestVerifiedDownloadChecksAStreamWithNoWriter(t *testing.T) {
	payload := []byte("the quick brown fox")
	v := newVerifiedDownload(uint64(len(payload)))
	for _, c := range split(payload, 4) {
		if err := v.record(c); err != nil {
			t.Fatal(err)
		}
	}
	sum := sha256.Sum256(payload)
	if n, err := v.finish(sum[:]); err != nil || n != uint64(len(payload)) {
		t.Fatalf("finish = %d, %v", n, err)
	}
}

func TestVerifiedDownloadWritesEveryChunk(t *testing.T) {
	payload := patterned(5000)
	sum := sha256.Sum256(payload)
	var out bytes.Buffer
	n, err := verify(uint64(len(payload)), sum[:], split(payload, 997), &out)
	if err != nil || n != uint64(len(payload)) || !bytes.Equal(out.Bytes(), payload) {
		t.Fatalf("verify = %d, %v", n, err)
	}
}

func TestVerifiedDownloadKeepsThePreallocatedCapacity(t *testing.T) {
	payload := filled(4096, 1)
	sum := sha256.Sum256(payload)
	c := preallocatedDownloadCapacity(uint64(len(payload)))
	out := bytes.NewBuffer(make([]byte, 0, c))
	if _, err := verify(uint64(len(payload)), sum[:], split(payload, 101), out); err != nil {
		t.Fatal(err)
	}
	if out.Cap() != c {
		t.Fatalf("capacity %d, want %d", out.Cap(), c)
	}
}

func TestVerifiedDownloadRejectsADigestTheBytesDoNotSatisfy(t *testing.T) {
	payload := []byte("stored bytes")
	var out bytes.Buffer
	_, err := verify(uint64(len(payload)), filled(32, 9), [][]byte{payload}, &out)
	e := wantKindOf(t, err, KindChecksumMismatch)
	sum := sha256.Sum256(payload)
	if !bytes.Equal(e.ExpectedChecksum, filled(32, 9)) || !bytes.Equal(e.ActualChecksum, sum[:]) {
		t.Fatalf("checksums %x %x", e.ExpectedChecksum, e.ActualChecksum)
	}
	if !bytes.Equal(out.Bytes(), payload) {
		t.Fatal("the writer has already received the whole file")
	}
}

func TestVerifiedDownloadRejectsAShortStream(t *testing.T) {
	_, err := verify(64, filled(32, 0), [][]byte{[]byte("four")}, io.Discard)
	e := wantKindOf(t, err, KindSizeMismatch)
	if e.ExpectedSize != 64 || e.ActualSize != 4 {
		t.Fatalf("sizes %d %d", e.ExpectedSize, e.ActualSize)
	}
}

func TestVerifiedDownloadStopsAtTheOvershootingChunkWithoutWritingIt(t *testing.T) {
	var out bytes.Buffer
	_, err := verify(6, filled(32, 0), [][]byte{[]byte("abcd"), []byte("efgh"), []byte("ijkl")}, &out)
	e := wantKindOf(t, err, KindSizeMismatch)
	if e.ExpectedSize != 6 || e.ActualSize != 8 || out.String() != "abcd" {
		t.Fatalf("sizes %d %d, wrote %q", e.ExpectedSize, e.ActualSize, out.String())
	}
}

func TestVerifiedDownloadSurfacesAFailingWriter(t *testing.T) {
	payload := filled(300, 3)
	sum := sha256.Sum256(payload)
	w := &failingWriter{allowed: 150}
	_, err := verify(300, sum[:], split(payload, 100), w)
	e := wantKindOf(t, err, KindIO)
	if e.Message != "writing the downloaded file" || !errors.Is(err, errDestinationGone) || !strings.Contains(err.Error(), "the download destination went away") {
		t.Fatalf("error %v", err)
	}
	if _, ok := e.Code(); ok || w.written != 150 {
		t.Fatalf("code present or wrote %d", w.written)
	}
}

// shortWriter accepts one byte less than asked and reports no error, which
// io.Writer forbids; the download must not mistake it for success.
type shortWriter struct{}

func (shortWriter) Write(p []byte) (int, error) { return max(len(p)-1, 0), nil }

func TestVerifiedDownloadTreatsAShortWriteAsAFailure(t *testing.T) {
	_, err := verify(4, filled(32, 0), [][]byte{[]byte("abcd")}, shortWriter{})
	wantKindOf(t, err, KindIO)
	if !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("error %v", err)
	}
}

func TestValidateFileSize(t *testing.T) {
	if defaultMaxFileBytes != 5<<30 {
		t.Fatal("default ceiling")
	}
	if err := validateFileSize(defaultMaxFileBytes, defaultMaxFileBytes); err != nil {
		t.Fatalf("exactly the limit: %v", err)
	}
	err := validateFileSize(defaultMaxFileBytes+1, defaultMaxFileBytes)
	wantKindOf(t, err, KindValidation)
	for _, want := range []string{strconv.FormatUint(defaultMaxFileBytes+1, 10), strconv.FormatUint(defaultMaxFileBytes, 10), "WithMaxFileBytes"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("%q does not name %q", err, want)
		}
	}
	if err := validateFileSize(mib, defaultMaxFileBytes); err != nil {
		t.Fatal(err)
	}
	if err := validateFileSize(mib, 1024); err == nil || !strings.Contains(err.Error(), "1024") {
		t.Fatalf("a lowered limit: %v", err)
	}
	if err := validateFileSize(defaultMaxFileBytes*2, defaultMaxFileBytes*4); err != nil {
		t.Fatalf("a raised limit: %v", err)
	}
}

// unreachableClient is a client on a connection to a port nothing listens
// on: a call that gets as far as the network fails, one refused before it
// returns at once.
func unreachableClient(t *testing.T, opts ...Option) *Client {
	t.Helper()
	cc, err := grpc.NewClient("127.0.0.1:1", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	c, err := NewWithConn(context.Background(), cc, append([]Option{WithoutAuth()}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestUploadsRefuseAnOversizedFileBeforeTheNetwork(t *testing.T) {
	c := unreachableClient(t)
	err := c.UploadFileChunked(context.Background(), "tenant", "bucket", "file", strings.NewReader(""),
		FileStreamUploadOptions{SizeBytes: defaultMaxFileBytes + 1})
	wantKindOf(t, err, KindValidation)

	strict := unreachableClient(t, WithMaxFileBytes(1024))
	err = strict.UploadFile(context.Background(), "tenant", "bucket", "buffered.bin", filled(1025, 7), FileUploadOptions{})
	if e := wantKindOf(t, err, KindValidation); !strings.Contains(e.Error(), "1024") {
		t.Fatal(e)
	}
	err = strict.UploadFileChunked(context.Background(), "tenant", "bucket", "streamed.bin", strings.NewReader(""), FileStreamUploadOptions{SizeBytes: 1025})
	wantKindOf(t, err, KindValidation)
	// Exactly the limit passes the gate and fails at the network instead.
	err = strict.UploadFile(context.Background(), "tenant", "bucket", "exactly.bin", filled(1024, 7), FileUploadOptions{})
	if e := wantKindOf(t, err, KindStatus); e == nil {
		t.Fatal("unreachable")
	}
}

// item is one step of an itemReader: data, then err.
type item struct {
	data []byte
	err  error
}

// itemReader returns its items one Read at a time, each as large as the
// caller's buffer allows, like a source that produces pieces of its own
// size. It counts the items it started on and the largest buffer it was
// given.
type itemReader struct {
	items   []item
	pos     int
	off     int
	pulled  int
	maxRead int
}

func (r *itemReader) Read(p []byte) (int, error) {
	r.maxRead = max(r.maxRead, len(p))
	if r.pos >= len(r.items) {
		return 0, io.EOF
	}
	it := r.items[r.pos]
	if r.off == 0 {
		r.pulled++
	}
	n := copy(p, it.data[r.off:])
	r.off += n
	if r.off < len(it.data) {
		return n, nil
	}
	r.pos++
	r.off = 0
	return n, it.err
}

var errSourceStopped = errors.New("the source stopped reading")

func collectRechunked(head uploadHead, size uint64, src io.Reader) ([]*pb.UploadRequest, error) {
	return collectRechunkedWith(head, size, sha256Of(src), src, slog.New(slog.DiscardHandler))
}

// sha256Of returns the digest of the bytes an itemReader will produce, so
// the tests that are not about the checksum declare the right one.
func sha256Of(src io.Reader) [32]byte {
	r, ok := src.(*itemReader)
	if !ok {
		return [32]byte{}
	}
	h := sha256.New()
	for _, it := range r.items {
		h.Write(it.data)
	}
	var out [32]byte
	h.Sum(out[:0])
	return out
}

func collectRechunkedWith(head uploadHead, size uint64, sum [32]byte, src io.Reader, logger *slog.Logger) ([]*pb.UploadRequest, error) {
	head.checksum = sum
	rc := newRechunker(head, size, src, logger)
	var out []*pb.UploadRequest
	for {
		req, err := rc.next()
		if err != nil {
			return out, err
		}
		if req == nil {
			return out, nil
		}
		out = append(out, req)
	}
}

func chunks(data ...[]byte) *itemReader {
	r := &itemReader{}
	for _, d := range data {
		r.items = append(r.items, item{data: d})
	}
	return r
}

func sentBytes(reqs []*pb.UploadRequest) int {
	n := 0
	for _, r := range reqs {
		n += len(r.Chunk)
	}
	return n
}

func TestRechunkExactMultipleHasNoTrailingEmptyChunk(t *testing.T) {
	reqs, err := collectRechunked(testHead(defaultContentType, "req"), 2*mib, chunks(filled(2*mib, 5)))
	if err != nil || len(reqs) != 2 || len(reqs[0].Chunk) != mib || len(reqs[1].Chunk) != mib {
		t.Fatalf("%d requests, %v", len(reqs), err)
	}
	if reqs[0].TenantId != "tenant" || reqs[1].TenantId != "" || reqs[0].SizeBytes != 2*mib || reqs[1].SizeBytes != 0 || len(reqs[0].Checksum) != 32 || len(reqs[1].Checksum) != 0 {
		t.Fatal("metadata on the first message only")
	}
}

func TestRechunkNonMultipleEndsWithAShortChunk(t *testing.T) {
	reqs, err := collectRechunked(testHead(defaultContentType, "req"), mib+100, chunks(filled(mib+100, 9)))
	if err != nil || len(reqs) != 2 || len(reqs[0].Chunk) != mib || len(reqs[1].Chunk) != 100 {
		t.Fatalf("%d requests, %v", len(reqs), err)
	}
}

func reassemble(reqs []*pb.UploadRequest) []byte {
	var out []byte
	for _, r := range reqs {
		out = append(out, r.Chunk...)
	}
	return out
}

func wantWireShape(t *testing.T, reqs []*pb.UploadRequest) {
	t.Helper()
	for _, r := range reqs[:len(reqs)-1] {
		if len(r.Chunk) != mib {
			t.Fatalf("a leading chunk of %d", len(r.Chunk))
		}
	}
	if last := len(reqs[len(reqs)-1].Chunk); last == 0 || last > mib {
		t.Fatalf("last chunk %d", last)
	}
}

func TestRechunkReassemblesManySmallPieces(t *testing.T) {
	var expected []byte
	src := &itemReader{}
	for i := range 40 {
		piece := make([]byte, 64<<10)
		for b := range piece {
			piece[b] = byte((i*7 + b) % 256)
		}
		expected = append(expected, piece...)
		src.items = append(src.items, item{data: piece})
	}
	reqs, err := collectRechunked(testHead(defaultContentType, "req"), uint64(len(expected)), src)
	if err != nil || !bytes.Equal(reassemble(reqs), expected) {
		t.Fatalf("reassembly failed: %v", err)
	}
	wantWireShape(t, reqs)
}

func TestRechunkZeroByteFileStillEmitsOneRequest(t *testing.T) {
	reqs, err := collectRechunked(testHead(defaultContentType, "req"), 0, chunks())
	if err != nil || len(reqs) != 1 || len(reqs[0].Chunk) != 0 || reqs[0].SizeBytes != 0 || reqs[0].TenantId != "tenant" {
		t.Fatalf("%v, %v", reqs, err)
	}
}

func TestRechunkRejectsMoreDataBeforeSendingTheOffendingChunk(t *testing.T) {
	reqs, err := collectRechunked(testHead(defaultContentType, "req"), mib, chunks(filled(2*mib, 1)))
	e := wantKindOf(t, err, KindValidation)
	if !strings.Contains(e.Error(), "more data than SizeBytes") {
		t.Fatal(e)
	}
	if len(reqs) != 0 {
		t.Fatalf("sent %d bytes", sentBytes(reqs))
	}
}

func TestRechunkReportsAShortfallOnceTheSourceIsExhausted(t *testing.T) {
	reqs, err := collectRechunked(testHead(defaultContentType, "req"), 2*mib, chunks(filled(mib, 3)))
	e := wantKindOf(t, err, KindValidation)
	if !strings.Contains(e.Error(), "but SizeBytes declared") {
		t.Fatal(e)
	}
	if sentBytes(reqs) != mib {
		t.Fatalf("sent %d", sentBytes(reqs))
	}
}

func TestRechunkShortSubChunkSourceSendsNothing(t *testing.T) {
	reqs, err := collectRechunked(testHead(defaultContentType, "req"), 10, chunks(filled(9, 3)))
	wantKindOf(t, err, KindValidation)
	if len(reqs) != 0 {
		t.Fatalf("sent %d requests", len(reqs))
	}
}

func TestRechunkHonoursRequestIDAndContentTypeOnTheFirstRequest(t *testing.T) {
	reqs, err := collectRechunked(testHead("text/csv", "caller-request-id"), 10, chunks(filled(10, 1)))
	if err != nil || len(reqs) != 1 || reqs[0].ContentType != "text/csv" || reqs[0].RequestId != "caller-request-id" {
		t.Fatalf("%v, %v", reqs, err)
	}
}

func wantSourceFailure(t *testing.T, err error) {
	t.Helper()
	e := wantKindOf(t, err, KindIO)
	if e.Message != "reading the upload source" || !errors.Is(err, errSourceStopped) {
		t.Fatalf("error %v", err)
	}
	if strings.Contains(err.Error(), "SizeBytes") {
		t.Fatalf("a read failure is not a size mismatch: %v", err)
	}
}

func TestRechunkSurfacesASourceFailureOnTheFirstItem(t *testing.T) {
	src := &itemReader{items: []item{{err: errSourceStopped}, {data: filled(4096, 1)}}}
	reqs, err := collectRechunkedWith(testHead(defaultContentType, "req"), 4096, [32]byte{}, src, slog.New(slog.DiscardHandler))
	wantSourceFailure(t, err)
	if len(reqs) != 0 || src.pulled != 1 {
		t.Fatalf("sent %d, pulled %d", len(reqs), src.pulled)
	}
}

func TestRechunkSurfacesASourceFailureAfterOneItem(t *testing.T) {
	src := &itemReader{items: []item{{data: filled(1024, 7)}, {err: errSourceStopped}, {data: filled(16, 9)}}}
	reqs, err := collectRechunkedWith(testHead(defaultContentType, "req"), 2*mib, [32]byte{}, src, slog.New(slog.DiscardHandler))
	wantSourceFailure(t, err)
	if len(reqs) != 0 || src.pulled != 2 {
		t.Fatalf("sent %d, pulled %d", len(reqs), src.pulled)
	}
}

func TestRechunkSurfacesASourceFailureAfterEmittedChunks(t *testing.T) {
	src := &itemReader{items: []item{
		{data: filled(mib, 1)}, {data: filled(mib, 2)}, {data: filled(512, 3)}, {err: errSourceStopped},
		{data: filled(mib, 4)}, {data: filled(mib, 5)},
	}}
	reqs, err := collectRechunkedWith(testHead(defaultContentType, "req"), 4*mib, [32]byte{}, src, slog.New(slog.DiscardHandler))
	wantSourceFailure(t, err)
	if len(reqs) != 2 || len(reqs[0].Chunk) != mib || len(reqs[1].Chunk) != mib || src.pulled != 4 {
		t.Fatalf("sent %d, pulled %d", len(reqs), src.pulled)
	}
}

func warnLogger() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})), &buf
}

func TestRechunkForgivesAFailureAfterTheDeclaredTotal(t *testing.T) {
	data := patterned(2 * mib)
	src := &itemReader{items: []item{{data: data[:mib]}, {data: data[mib:]}, {err: errSourceStopped}}}
	logger, logs := warnLogger()
	reqs, err := collectRechunkedWith(testHead(defaultContentType, "req"), 2*mib, sha256.Sum256(data), src, logger)
	if err != nil || len(reqs) != 2 || sentBytes(reqs) != 2*mib || src.pulled != 3 {
		t.Fatalf("sent %d in %d, pulled %d, %v", sentBytes(reqs), len(reqs), src.pulled, err)
	}
	if !strings.Contains(logs.String(), "level=WARN") || !strings.Contains(logs.String(), "after every declared byte had been read") {
		t.Fatalf("logs %q", logs.String())
	}
}

func TestRechunkForgivesAFailureAfterTheLastByteAtANonMultipleSize(t *testing.T) {
	data := filled(1500, 7)
	src := &itemReader{items: []item{{data: data}, {err: errSourceStopped}}}
	reqs, err := collectRechunkedWith(testHead(defaultContentType, "req"), 1500, sha256.Sum256(data), src, slog.New(slog.DiscardHandler))
	if err != nil || sentBytes(reqs) != 1500 || src.pulled != 2 {
		t.Fatalf("sent %d, pulled %d, %v", sentBytes(reqs), src.pulled, err)
	}
}

func TestRechunkForgivesDataDeliveredTogetherWithTheFailure(t *testing.T) {
	// A Go reader may return its last bytes and an error in one call: the
	// bytes count, and the failure lands after the declared total.
	data := filled(1500, 7)
	src := &itemReader{items: []item{{data: data, err: errSourceStopped}}}
	logger, logs := warnLogger()
	reqs, err := collectRechunkedWith(testHead(defaultContentType, "req"), 1500, sha256.Sum256(data), src, logger)
	if err != nil || sentBytes(reqs) != 1500 || !strings.Contains(logs.String(), "level=WARN") {
		t.Fatalf("sent %d, %v, logs %q", sentBytes(reqs), err, logs.String())
	}
}

func TestRechunkSendsNothingWhenTheOvershootIsAWholeExtraChunk(t *testing.T) {
	reqs, err := collectRechunked(testHead(defaultContentType, "req"), mib, chunks(filled(2*mib, 1)))
	if len(reqs) != 0 || err == nil || !strings.Contains(err.Error(), "more data than SizeBytes") {
		t.Fatalf("%d requests, %v", len(reqs), err)
	}
}

func TestRechunkSendsNothingCompletingWhenTheOvershootArrivesLater(t *testing.T) {
	reqs, err := collectRechunked(testHead(defaultContentType, "req"), 2*mib, chunks(filled(mib, 1), filled(mib, 2), filled(mib, 3)))
	if sentBytes(reqs) >= 2*mib || err == nil || !strings.Contains(err.Error(), "more data than SizeBytes") {
		t.Fatalf("sent %d, %v", sentBytes(reqs), err)
	}
}

func TestRechunkReportsAFailureOnAZeroByteFile(t *testing.T) {
	src := &itemReader{items: []item{{err: errSourceStopped}}}
	logger, logs := warnLogger()
	reqs, err := collectRechunkedWith(testHead(defaultContentType, "req"), 0, sha256.Sum256(nil), src, logger)
	wantSourceFailure(t, err)
	if len(reqs) != 0 || src.pulled != 1 || logs.Len() != 0 {
		t.Fatalf("sent %d, pulled %d, logs %q", len(reqs), src.pulled, logs.String())
	}
}

func TestRechunkCompletesAZeroByteFileWhoseSourceEndsCleanly(t *testing.T) {
	reqs, err := collectRechunked(testHead(defaultContentType, "req"), 0, chunks())
	if err != nil || len(reqs) != 1 || len(reqs[0].Chunk) != 0 {
		t.Fatalf("%v, %v", reqs, err)
	}
}

func TestRechunkNeverAsksTheSourceForMoreThanOneChunk(t *testing.T) {
	// A source holding the whole file as one piece is still read a bounded
	// slice at a time: the buffer never grows past one outgoing chunk.
	total := 3*mib + 12345
	data := patterned(total)
	src := chunks(data)
	reqs, err := collectRechunked(testHead(defaultContentType, "req"), uint64(total), src)
	if err != nil || !bytes.Equal(reassemble(reqs), data) {
		t.Fatalf("reassembly failed: %v", err)
	}
	if src.maxRead > mib {
		t.Fatalf("asked the source for %d bytes at once", src.maxRead)
	}
	wantWireShape(t, reqs)
}

func TestRechunkWithholdsTheCompletingChunkOnAChecksumMismatch(t *testing.T) {
	for _, size := range []int{10, mib, 2*mib + 7} {
		data := patterned(size)
		wrong := sha256.Sum256(append([]byte{1}, data...))
		reqs, err := collectRechunkedWith(testHead(defaultContentType, "req"), uint64(size), wrong, chunks(data), slog.New(slog.DiscardHandler))
		e := wantKindOf(t, err, KindValidation)
		if !strings.Contains(e.Error(), "Checksum") {
			t.Fatal(e)
		}
		if sentBytes(reqs) >= size {
			t.Fatalf("%d: the completing chunk went out (%d bytes)", size, sentBytes(reqs))
		}
	}
}

// eofWithData returns all its bytes together with io.EOF.
type eofWithData struct{ data []byte }

func (r *eofWithData) Read(p []byte) (int, error) {
	n := copy(p, r.data)
	r.data = r.data[n:]
	if len(r.data) == 0 {
		return n, io.EOF
	}
	return n, nil
}

// stutterReader returns (0, nil) zeros times before each piece of data.
type stutterReader struct {
	zeros, left int
	data        []byte
}

func (r *stutterReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	if r.left > 0 {
		r.left--
		return 0, nil
	}
	r.left = r.zeros
	n := copy(p, r.data[:min(len(r.data), 700)])
	r.data = r.data[n:]
	return n, nil
}

func TestRechunkReaderEdgeCases(t *testing.T) {
	data := patterned(mib + 3000)
	for name, src := range map[string]io.Reader{
		"data with EOF":    &eofWithData{data: data},
		"zero reads first": &stutterReader{zeros: 5, left: 5, data: data},
	} {
		reqs, err := collectRechunkedWith(testHead(defaultContentType, "req"), uint64(len(data)), sha256.Sum256(data), src, slog.New(slog.DiscardHandler))
		if err != nil || !bytes.Equal(reassemble(reqs), data) {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

// silentReader returns (0, nil) forever.
type silentReader struct{}

func (silentReader) Read([]byte) (int, error) { return 0, nil }

func TestRechunkGivesUpOnASourceThatNeverProgresses(t *testing.T) {
	_, err := collectRechunkedWith(testHead(defaultContentType, "req"), 10, [32]byte{}, silentReader{}, slog.New(slog.DiscardHandler))
	wantKindOf(t, err, KindIO)
	if !errors.Is(err, io.ErrNoProgress) {
		t.Fatal(err)
	}
}

func TestFileMetadataCarriesTheWireMessage(t *testing.T) {
	md := fileMetadataFrom(&pb.StatResponse{SizeBytes: 4096, ContentType: "text/csv", Checksum: filled(32, 7),
		CreatedAt: "2024-01-01T00:00:00Z", UpdatedAt: "2024-03-01T12:30:45.5+02:00"})
	if md.SizeBytes != 4096 || md.ContentType != "text/csv" || !bytes.Equal(md.Checksum, filled(32, 7)) ||
		md.CreatedAt.String() != "2024-01-01T00:00:00Z" || md.UpdatedAt.String() != "2024-03-01T12:30:45.5+02:00" {
		t.Fatalf("metadata %+v", md)
	}
}
