package rociadb_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"
	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/testharness"

	rociadb "github.com/RociaDB/rociadb-core-sdk-go/v2"
)

const (
	uploadM    = pb.FileService_Upload_FullMethodName
	downloadM  = pb.FileService_Download_FullMethodName
	statM      = pb.FileService_Stat_FullMethodName
	fileTenant = "tenant-1"
	bucket     = "assets"
	oneMiB     = 1 << 20
)

var payload = testharness.Payload

func digest(b []byte) [32]byte { return sha256.Sum256(b) }

// uploads returns the recorded Upload calls, one slice of messages per call:
// a call starts at every message that names a tenant.
func uploads(s *testharness.Server) [][]*pb.UploadRequest {
	var calls [][]*pb.UploadRequest
	for _, r := range s.Requests(uploadM) {
		m := r.Message.(*pb.UploadRequest)
		if m.TenantId != "" || len(calls) == 0 {
			calls = append(calls, nil)
		}
		calls[len(calls)-1] = append(calls[len(calls)-1], m)
	}
	return calls
}

func chunkSizes(call []*pb.UploadRequest) []int {
	var out []int
	for _, m := range call {
		out = append(out, len(m.Chunk))
	}
	return out
}

func onlyUpload(t *testing.T, s *testharness.Server) []*pb.UploadRequest {
	t.Helper()
	calls := uploads(s)
	if len(calls) != 1 {
		t.Fatalf("%d uploads recorded, want 1", len(calls))
	}
	return calls[0]
}

func upload(t *testing.T, c *rociadb.Client, file string, data []byte, opts rociadb.FileUploadOptions) {
	t.Helper()
	if err := c.UploadFile(context.Background(), fileTenant, bucket, file, data, opts); err != nil {
		t.Fatalf("UploadFile(%s): %v", file, err)
	}
}

func stored(t *testing.T, s *testharness.Server, file string) testharness.StoredFile {
	t.Helper()
	f, ok := s.StoredFile(fileTenant, bucket, file)
	if !ok {
		t.Fatalf("%s is not stored", file)
	}
	return f
}

func wantNotStored(t *testing.T, s *testharness.Server, file string) {
	t.Helper()
	if _, ok := s.StoredFile(fileTenant, bucket, file); ok {
		t.Fatalf("%s must not be stored", file)
	}
}

// waitGoroutines waits for the goroutine count to fall back to at most
// limit, failing after two seconds.
func waitGoroutines(t *testing.T, limit int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > limit {
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<16)
			n := runtime.Stack(buf, true)
			t.Fatalf("%d goroutines, want at most %d:\n%s", runtime.NumGoroutine(), limit, buf[:n])
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestUploadFileChunksAt1MiB(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	data := payload(2*oneMiB + oneMiB/2)
	upload(t, c, "manual.bin", data, rociadb.FileUploadOptions{ContentType: "application/pdf"})
	call := onlyUpload(t, s)
	if got := chunkSizes(call); !equalInts(got, []int{1048576, 1048576, 524288}) {
		t.Fatalf("chunks %v", got)
	}
	if call[0].ContentType != "application/pdf" || call[1].ContentType != "" || call[0].SizeBytes != uint64(len(data)) {
		t.Fatalf("metadata %v", call[0])
	}
	md, err := c.StatFile(context.Background(), fileTenant, bucket, "manual.bin")
	if err != nil || md.SizeBytes != uint64(len(data)) || md.ContentType != "application/pdf" {
		t.Fatalf("stat %+v, %v", md, err)
	}
	got, err := c.DownloadFile(context.Background(), fileTenant, bucket, "manual.bin")
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("download: %v", err)
	}
}

func equalInts(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestUploadFileComputesSHA256(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	data := payload(2*oneMiB + 4321)
	upload(t, c, "hashed.bin", data, rociadb.FileUploadOptions{})
	md, err := c.StatFile(context.Background(), fileTenant, bucket, "hashed.bin")
	sum := digest(data)
	if err != nil || !bytes.Equal(md.Checksum, sum[:]) {
		t.Fatalf("checksum %x, %v", md.Checksum, err)
	}
	if md.ContentType != "application/octet-stream" {
		t.Fatalf("content type %q", md.ContentType)
	}
}

func TestUploadFileEmpty(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	upload(t, c, "empty.bin", nil, rociadb.FileUploadOptions{})
	md, err := c.StatFile(context.Background(), fileTenant, bucket, "empty.bin")
	sum := digest(nil)
	if err != nil || md.SizeBytes != 0 || !bytes.Equal(md.Checksum, sum[:]) {
		t.Fatalf("stat %+v, %v", md, err)
	}
	if got, err := c.DownloadFile(context.Background(), fileTenant, bucket, "empty.bin"); err != nil || len(got) != 0 {
		t.Fatalf("download %d, %v", len(got), err)
	}
}

func TestUploadFileExplicitChecksumIsSentVerbatim(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	declared := [32]byte{7, 7, 7}
	upload(t, c, "declared.bin", []byte("some bytes"), rociadb.FileUploadOptions{Checksum: &declared})
	md, err := c.StatFile(context.Background(), fileTenant, bucket, "declared.bin")
	if err != nil || !bytes.Equal(md.Checksum, declared[:]) || md.ContentType != "application/octet-stream" {
		t.Fatalf("stat %+v, %v", md, err)
	}
}

func TestUploadFileKeyFormat(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	upload(t, c, "a.bin", payload(10), rociadb.FileUploadOptions{})
	upload(t, c, "b.bin", payload(10), rociadb.FileUploadOptions{RequestID: "mine"})
	if err := c.UploadFileChunked(context.Background(), fileTenant, bucket, "c.bin", bytes.NewReader(payload(10)),
		rociadb.FileStreamUploadOptions{SizeBytes: 10, Checksum: digest(payload(10))}); err != nil {
		t.Fatal(err)
	}
	calls := uploads(s)
	re := regexp.MustCompile(`^upload_file:` + uuidSuffix)
	if !re.MatchString(calls[0][0].RequestId) || calls[1][0].RequestId != "mine" || !re.MatchString(calls[2][0].RequestId) || calls[0][0].RequestId == calls[2][0].RequestId {
		t.Fatalf("keys %q %q %q", calls[0][0].RequestId, calls[1][0].RequestId, calls[2][0].RequestId)
	}
}

func TestUploadFileChunkedRechunksOddPieces(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	sizes := []int{300*1024 + 1, 7, 900 * 1024, 123_456}
	total := 0
	for _, n := range sizes {
		total += n
	}
	data := payload(total)
	var readers []io.Reader
	off := 0
	for _, n := range sizes {
		readers = append(readers, bytes.NewReader(data[off:off+n]))
		off += n
	}
	if err := c.UploadFileChunked(context.Background(), fileTenant, bucket, "streamed.bin", io.MultiReader(readers...),
		rociadb.FileStreamUploadOptions{SizeBytes: uint64(total), Checksum: digest(data), ContentType: "text/csv", RequestID: "upload-key-1"}); err != nil {
		t.Fatal(err)
	}
	call := onlyUpload(t, s)
	sz := chunkSizes(call)
	for _, n := range sz[:len(sz)-1] {
		if n != oneMiB {
			t.Fatalf("chunks %v", sz)
		}
	}
	if call[0].RequestId != "upload-key-1" || call[0].ContentType != "text/csv" {
		t.Fatalf("metadata %v", call[0])
	}
	if got, err := c.DownloadFile(context.Background(), fileTenant, bucket, "streamed.bin"); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("download: %v", err)
	}
}

func TestUploadFileChunkedTakesAFile(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	data := payload(oneMiB + 7919)
	path := filepath.Join(t.TempDir(), "source.bin")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := c.UploadFileChunked(context.Background(), fileTenant, bucket, "from-a-file.bin", f,
		rociadb.FileStreamUploadOptions{SizeBytes: uint64(len(data)), Checksum: digest(data)}); err != nil {
		t.Fatal(err)
	}
	if got := chunkSizes(onlyUpload(t, s)); !equalInts(got, []int{oneMiB, 7919}) {
		t.Fatalf("chunks %v", got)
	}
	if !bytes.Equal(stored(t, s, "from-a-file.bin").Bytes, data) {
		t.Fatal("stored bytes differ")
	}
}

func uploadStream(reqs ...*rociadb.UploadRequest) iter.Seq2[*rociadb.UploadRequest, error] {
	return func(yield func(*rociadb.UploadRequest, error) bool) {
		for _, r := range reqs {
			if !yield(r, nil) {
				return
			}
		}
	}
}

func TestUploadFileStreamPassesTheStreamThrough(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	data := payload(3000)
	sum := digest(data)
	err := c.UploadFileStream(context.Background(), uploadStream(
		&rociadb.UploadRequest{TenantId: fileTenant, Bucket: bucket, FileId: "hand-built.bin", SizeBytes: 3000,
			ContentType: "application/x-custom", Checksum: sum[:], Chunk: data[:1000], RequestId: "hand-built-key"},
		&rociadb.UploadRequest{Chunk: data[1000:]},
	))
	if err != nil {
		t.Fatal(err)
	}
	call := onlyUpload(t, s)
	if !equalInts(chunkSizes(call), []int{1000, 2000}) || call[0].RequestId != "hand-built-key" {
		t.Fatalf("call %v", chunkSizes(call))
	}
	if got, _ := c.DownloadFile(context.Background(), fileTenant, bucket, "hand-built.bin"); !bytes.Equal(got, data) {
		t.Fatal("download differs")
	}
}

func TestUploadFileStreamServerRules(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	over := payload(oneMiB + 1)
	sum := digest(over)
	err := c.UploadFileStream(context.Background(), uploadStream(&rociadb.UploadRequest{
		TenantId: fileTenant, Bucket: bucket, FileId: "oversized.bin", SizeBytes: uint64(len(over)), Checksum: sum[:], Chunk: over}))
	if e := wantCode(t, err, codes.InvalidArgument); e.Reason() != "invalid_argument" {
		t.Fatalf("reason %q", e.Reason())
	}
	err = c.UploadFileStream(context.Background(), uploadStream(&rociadb.UploadRequest{
		TenantId: fileTenant, Bucket: bucket, FileId: "short-checksum.bin", SizeBytes: 3, Checksum: []byte{1, 2, 3}, Chunk: []byte("abc")}))
	wantCode(t, err, codes.InvalidArgument)
}

func TestUploadFileStreamSourceErrorIsAnIOErrorAndAborts(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	data := payload(10)
	sum := digest(data)
	boom := errors.New("the request source failed")
	seq := func(yield func(*rociadb.UploadRequest, error) bool) {
		if !yield(&rociadb.UploadRequest{TenantId: fileTenant, Bucket: bucket, FileId: "raw.bin", SizeBytes: 10, Checksum: sum[:], Chunk: data}, nil) {
			return
		}
		yield(nil, boom)
	}
	err := c.UploadFileStream(context.Background(), seq)
	wantKind(t, err, rociadb.KindIO)
	if !errors.Is(err, boom) {
		t.Fatal(err)
	}
	// Every declared byte had gone out, but the stream was aborted rather
	// than closed, so the server never saw a complete upload.
	wantNotStored(t, s, "raw.bin")
}

func TestRawStreamNoKeyNoReplay(t *testing.T) {
	s := testharness.NewServer(t)
	idp := testharness.NewIdP(t)
	c := authedClient(t, s, idp)
	data := payload(512)
	sum := digest(data)
	s.FailNext(uploadM, 1, codes.Unauthenticated, "rejected")
	err := c.UploadFileStream(context.Background(), uploadStream(&rociadb.UploadRequest{
		TenantId: fileTenant, Bucket: bucket, FileId: "raw.bin", SizeBytes: 512, Checksum: sum[:], Chunk: data}))
	wantCode(t, err, codes.Unauthenticated)
	calls := uploads(s)
	if len(calls) != 1 || calls[0][0].RequestId != "" {
		t.Fatalf("%d calls, key %q", len(calls), calls[0][0].RequestId)
	}
	if idp.Requests() != 1 {
		t.Fatalf("idp requests %d: a raw upload never refreshes for a replay", idp.Requests())
	}
	wantNotStored(t, s, "raw.bin")
}

func TestMaxFileBytesRefused(t *testing.T) {
	s := testharness.NewServer(t)
	strict := plainClient(t, s, rociadb.WithMaxFileBytes(1024))
	data := payload(4096)
	err := strict.UploadFile(context.Background(), fileTenant, bucket, "gated.bin", data, rociadb.FileUploadOptions{})
	if e := wantKind(t, err, rociadb.KindValidation); !strings.Contains(e.Error(), "1024") {
		t.Fatal(e)
	}
	err = strict.UploadFileChunked(context.Background(), fileTenant, bucket, "gated-stream.bin", bytes.NewReader(data),
		rociadb.FileStreamUploadOptions{SizeBytes: 4096, Checksum: digest(data)})
	wantKind(t, err, rociadb.KindValidation)
	if n := s.CallCount(uploadM); n != 0 {
		t.Fatalf("%d uploads reached the server", n)
	}
	generous := plainClient(t, s, rociadb.WithMaxFileBytes(4096))
	upload(t, generous, "gated.bin", data, rociadb.FileUploadOptions{})
	if got, _ := generous.DownloadFile(context.Background(), fileTenant, bucket, "gated.bin"); !bytes.Equal(got, data) {
		t.Fatal("download differs")
	}
}

func TestChunkedShortSourceNotCommitted(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	data := payload(9)
	err := c.UploadFileChunked(context.Background(), fileTenant, bucket, "short.bin", bytes.NewReader(data),
		rociadb.FileStreamUploadOptions{SizeBytes: 10, Checksum: digest(payload(10))})
	// The client's own error wins over the status of the aborted stream.
	e := wantKind(t, err, rociadb.KindValidation)
	if _, ok := e.Code(); ok || !strings.Contains(e.Error(), "read 9 bytes but SizeBytes declared 10") {
		t.Fatal(e)
	}
	wantNotStored(t, s, "short.bin")

	// The same once full chunks are already on the wire.
	err = c.UploadFileChunked(context.Background(), fileTenant, bucket, "short-big.bin", bytes.NewReader(payload(2*oneMiB+5)),
		rociadb.FileStreamUploadOptions{SizeBytes: 3 * oneMiB, Checksum: digest(payload(3 * oneMiB))})
	e = wantKind(t, err, rociadb.KindValidation)
	if _, ok := e.Code(); ok || !strings.Contains(e.Error(), "read 2097157 bytes but SizeBytes declared 3145728") {
		t.Fatal(e)
	}
	wantNotStored(t, s, "short-big.bin")

	// And longer than declared, at a size that is not a chunk multiple.
	err = c.UploadFileChunked(context.Background(), fileTenant, bucket, "long.bin", bytes.NewReader(payload(2048)),
		rociadb.FileStreamUploadOptions{SizeBytes: 16, Checksum: digest(payload(16))})
	e = wantKind(t, err, rociadb.KindValidation)
	if _, ok := e.Code(); ok || !strings.Contains(e.Error(), "received more data than SizeBytes (16 bytes) declared") {
		t.Fatal(e)
	}
	wantNotStored(t, s, "long.bin")
}

func TestChunkedOverDeclaredAtAChunkMultipleStoresNothing(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	data := payload(2 * oneMiB)
	err := c.UploadFileChunked(context.Background(), fileTenant, bucket, "over-declared.bin", bytes.NewReader(data),
		rociadb.FileStreamUploadOptions{SizeBytes: oneMiB, Checksum: digest(data[:oneMiB])})
	if e := wantKind(t, err, rociadb.KindValidation); !strings.Contains(e.Error(), "more data than SizeBytes") {
		t.Fatal(e)
	}
	wantNotStored(t, s, "over-declared.bin")
}

// failingReader returns data, then err.
type failingReader struct {
	data []byte
	err  error
}

func (r *failingReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, r.err
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

var errDiskGaveUp = errors.New("the source disk gave up")

func TestChunkedReaderErrorNotCommitted(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	src := io.MultiReader(bytes.NewReader(payload(64)), &failingReader{err: errDiskGaveUp})
	err := c.UploadFileChunked(context.Background(), fileTenant, bucket, "unreadable.bin", src,
		rociadb.FileStreamUploadOptions{SizeBytes: 4096, Checksum: digest(payload(4096))})
	e := wantKind(t, err, rociadb.KindIO)
	if !errors.Is(err, errDiskGaveUp) || !strings.Contains(err.Error(), "the source disk gave up") {
		t.Fatal(err)
	}
	if _, ok := e.Code(); ok {
		t.Fatal("the server's status must not be what surfaces")
	}
	wantNotStored(t, s, "unreadable.bin")

	// The same with full chunks already on the wire.
	data := payload(3 * oneMiB)
	src = &failingReader{data: data[:2*oneMiB+512], err: errDiskGaveUp}
	err = c.UploadFileChunked(context.Background(), fileTenant, bucket, "torn.bin", src,
		rociadb.FileStreamUploadOptions{SizeBytes: uint64(len(data)), Checksum: digest(data)})
	wantKind(t, err, rociadb.KindIO)
	wantNotStored(t, s, "torn.bin")
}

func TestChunkedSourceFailingAfterItsLastByteSucceeds(t *testing.T) {
	for _, size := range []int{1500, 2 * oneMiB} {
		s := testharness.NewServer(t)
		logger, logs := captureLogs()
		c := plainClient(t, s, rociadb.WithLogger(logger))
		data := payload(size)
		err := c.UploadFileChunked(context.Background(), fileTenant, bucket, "reset.bin",
			&failingReader{data: data, err: errors.New("the socket reset after its last data frame")},
			rociadb.FileStreamUploadOptions{SizeBytes: uint64(size), Checksum: digest(data)})
		if err != nil {
			t.Fatalf("%d: %v", size, err)
		}
		if !bytes.Equal(stored(t, s, "reset.bin").Bytes, data) {
			t.Fatalf("%d: stored bytes differ", size)
		}
		// The client without auth always warns once when it is built, so the
		// assertion names the policy's own message.
		if !strings.Contains(logs.String(), `level=WARN msg="the upload source failed after every declared byte had been read`) {
			t.Fatalf("%d: the forgiven failure must be a warning: %q", size, logs.String())
		}
	}
}

func TestChunkedZeroByteSourceFailureIsReported(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	upload(t, c, "precious.bin", payload(100), rociadb.FileUploadOptions{})
	err := c.UploadFileChunked(context.Background(), fileTenant, bucket, "precious.bin", &failingReader{err: errDiskGaveUp},
		rociadb.FileStreamUploadOptions{SizeBytes: 0, Checksum: digest(nil)})
	wantKind(t, err, rociadb.KindIO)
	if !bytes.Equal(stored(t, s, "precious.bin").Bytes, payload(100)) {
		t.Fatal("the stored file must survive")
	}
}

// eofWithData returns all its bytes together with io.EOF on its last read.
type eofWithData struct{ data []byte }

func (r *eofWithData) Read(p []byte) (int, error) {
	n := copy(p, r.data)
	r.data = r.data[n:]
	if len(r.data) == 0 {
		return n, io.EOF
	}
	return n, nil
}

// stutterReader returns (0, nil) five times before each piece of data.
type stutterReader struct {
	left int
	data []byte
}

func (r *stutterReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	if r.left > 0 {
		r.left--
		return 0, nil
	}
	r.left = 5
	n := copy(p, r.data[:min(len(r.data), 4096)])
	r.data = r.data[n:]
	return n, nil
}

func TestChunkedDataWithEOF(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	data := payload(oneMiB + 77)
	for name, src := range map[string]io.Reader{
		"n>0 with io.EOF":   &eofWithData{data: data},
		"0, nil five times": &stutterReader{left: 5, data: data},
	} {
		file := strings.ReplaceAll(name, " ", "_")
		if err := c.UploadFileChunked(context.Background(), fileTenant, bucket, file, src,
			rociadb.FileStreamUploadOptions{SizeBytes: uint64(len(data)), Checksum: digest(data)}); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if !bytes.Equal(stored(t, s, file).Bytes, data) {
			t.Fatalf("%s: stored bytes differ", name)
		}
	}
}

func TestChunkedDeclaredChecksumIsStoredAsDeclared(t *testing.T) {
	// The server records the declared digest without hashing the bytes, and
	// so does the client: a verified download is how a caller checks it.
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	data := payload(2 * oneMiB)
	declared := digest(payload(10))
	if err := c.UploadFileChunked(context.Background(), fileTenant, bucket, "mislabelled.bin", bytes.NewReader(data),
		rociadb.FileStreamUploadOptions{SizeBytes: uint64(len(data)), Checksum: declared}); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stored(t, s, "mislabelled.bin").Checksum, declared[:]) {
		t.Fatal("the declared checksum must be stored as declared")
	}
	_, err := c.DownloadFileVerified(context.Background(), fileTenant, bucket, "mislabelled.bin")
	wantKind(t, err, rociadb.KindChecksumMismatch)
}

func TestChunkedServerRefusingBeforeReadingSurfaces(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	data := payload(2 * oneMiB)
	s.FailUploadBeforeReading(codes.ResourceExhausted)
	err := c.UploadFileChunked(context.Background(), fileTenant, bucket, "refused.bin", bytes.NewReader(data),
		rociadb.FileStreamUploadOptions{SizeBytes: uint64(len(data)), Checksum: digest(data)})
	wantCode(t, err, codes.ResourceExhausted)
	wantNotStored(t, s, "refused.bin")
}

func TestReplayedUploadRequestIDIsAbsorbed(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	upload(t, c, "written-once.bin", payload(2048), rociadb.FileUploadOptions{RequestID: "upload-once"})
	upload(t, c, "written-once.bin", payload(4096), rociadb.FileUploadOptions{RequestID: "upload-once"})
	if !bytes.Equal(stored(t, s, "written-once.bin").Bytes, payload(2048)) {
		t.Fatal("the absorbed replay replaced the file")
	}
	if len(uploads(s)) != 2 {
		t.Fatal("both uploads reach the server")
	}
}

func TestUploadFileReplaysOnceWithTheSameKey(t *testing.T) {
	s := testharness.NewServer(t)
	idp := testharness.NewIdP(t)
	c := authedClient(t, s, idp)
	data := payload(3000)
	s.FailNext(uploadM, 1, codes.Unauthenticated, "rejected")
	upload(t, c, "replayed.bin", data, rociadb.FileUploadOptions{RequestID: "upload-key-replay"})
	if idp.Requests() != 2 {
		t.Fatalf("idp requests %d", idp.Requests())
	}
	calls := uploads(s)
	if len(calls) != 2 || calls[0][0].RequestId != "upload-key-replay" || calls[1][0].RequestId != "upload-key-replay" {
		t.Fatalf("%d calls", len(calls))
	}
	if got := authorizations(s, uploadM); got[0] != "Bearer token-1" || got[len(got)-1] != "Bearer token-2" {
		t.Fatalf("authorizations %v", got)
	}
	if !bytes.Equal(stored(t, s, "replayed.bin").Bytes, data) {
		t.Fatal("stored bytes differ")
	}
}

func TestUploadFileSecondUnauthenticatedFails(t *testing.T) {
	s := testharness.NewServer(t)
	idp := testharness.NewIdP(t)
	c := authedClient(t, s, idp)
	s.FailNext(uploadM, 2, codes.Unauthenticated, "rejected")
	err := c.UploadFile(context.Background(), fileTenant, bucket, "rejected.bin", payload(16), rociadb.FileUploadOptions{})
	if e := wantCode(t, err, codes.Unauthenticated); e.Reason() != "unauthenticated" {
		t.Fatalf("reason %q", e.Reason())
	}
	if idp.Requests() != 2 || len(uploads(s)) != 2 {
		t.Fatalf("idp %d, uploads %d", idp.Requests(), len(uploads(s)))
	}
	wantNotStored(t, s, "rejected.bin")
}

func TestUploadPreflightRefresh(t *testing.T) {
	data := payload(2048)
	sum := digest(data)
	for name, run := range map[string]func(*rociadb.Client) error{
		"chunked": func(c *rociadb.Client) error {
			return c.UploadFileChunked(context.Background(), fileTenant, bucket, "preflight.bin", bytes.NewReader(data),
				rociadb.FileStreamUploadOptions{SizeBytes: uint64(len(data)), Checksum: sum})
		},
		"raw": func(c *rociadb.Client) error {
			return c.UploadFileStream(context.Background(), uploadStream(&rociadb.UploadRequest{
				TenantId: fileTenant, Bucket: bucket, FileId: "preflight.bin", SizeBytes: uint64(len(data)), Checksum: sum[:], Chunk: data}))
		},
	} {
		s := testharness.NewServer(t)
		idp := testharness.NewIdP(t, testharness.WithExpiresIn(4))
		c := authedClient(t, s, idp)
		s.RequireToken("token-2")
		if err := run(c); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := authorizations(s, uploadM); got[0] != "Bearer token-2" {
			t.Fatalf("%s: authorizations %v", name, got)
		}
		if !bytes.Equal(stored(t, s, "preflight.bin").Bytes, data) {
			t.Fatalf("%s: stored bytes differ", name)
		}
	}
}

func TestDownloadOpeningReplaysOnce(t *testing.T) {
	s := testharness.NewServer(t)
	idp := testharness.NewIdP(t)
	c := authedClient(t, s, idp)
	data := payload(70_000)
	upload(t, c, "downloaded.bin", data, rociadb.FileUploadOptions{})
	s.ClearRequests()
	s.FailNext(downloadM, 1, codes.Unauthenticated, "rejected")
	if got, err := c.DownloadFile(context.Background(), fileTenant, bucket, "downloaded.bin"); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("download: %v", err)
	}
	s.FailNext(downloadM, 1, codes.Unauthenticated, "rejected")
	if got, err := c.DownloadFileVerified(context.Background(), fileTenant, bucket, "downloaded.bin"); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("verified download: %v", err)
	}
	want := []string{"Bearer token-1", "Bearer token-2", "Bearer token-2", "Bearer token-3"}
	if got := authorizations(s, downloadM); !equal(got, want) || idp.Requests() != 3 {
		t.Fatalf("authorizations %v, idp %d", got, idp.Requests())
	}
}

func TestDownloadSecondUnauthenticatedFails(t *testing.T) {
	s := testharness.NewServer(t)
	idp := testharness.NewIdP(t)
	c := authedClient(t, s, idp)
	upload(t, c, "unreachable.bin", payload(32), rociadb.FileUploadOptions{})
	s.FailNext(downloadM, 2, codes.Unauthenticated, "rejected")
	_, err := c.DownloadFile(context.Background(), fileTenant, bucket, "unreachable.bin")
	if e := wantCode(t, err, codes.Unauthenticated); e.Reason() != "unauthenticated" {
		t.Fatalf("reason %q", e.Reason())
	}
	if idp.Requests() != 2 || s.CallCount(downloadM) != 2 {
		t.Fatalf("idp %d, downloads %d", idp.Requests(), s.CallCount(downloadM))
	}
}

func TestDownloadPreflightRefresh(t *testing.T) {
	s := testharness.NewServer(t)
	idp := testharness.NewIdP(t, testharness.WithExpiresIn(4))
	c := authedClient(t, s, idp)
	data := payload(1024)
	upload(t, c, "preflight-download.bin", data, rociadb.FileUploadOptions{})
	before := idp.Requests()
	s.ClearRequests()
	s.RequireToken(fmt.Sprintf("token-%d", before+1))
	if got, err := c.DownloadFile(context.Background(), fileTenant, bucket, "preflight-download.bin"); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("download: %v", err)
	}
	if idp.Requests() <= before || s.CallCount(downloadM) != 1 {
		t.Fatalf("idp %d (before %d), downloads %d", idp.Requests(), before, s.CallCount(downloadM))
	}
}

func TestDownloadFileStreamReadsTheFile(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	data := payload(3*testharness.DownloadChunkSize + 11)
	upload(t, c, "streamed.bin", data, rociadb.FileUploadOptions{})
	r, err := c.DownloadFileStream(context.Background(), fileTenant, bucket, "streamed.bin")
	if err != nil {
		t.Fatal(err)
	}
	// Small reads span chunk boundaries; a zero-length read neither blocks
	// nor consumes anything.
	if n, err := r.Read(nil); n != 0 || err != nil {
		t.Fatalf("empty read = %d, %v", n, err)
	}
	var got []byte
	buf := make([]byte, 1000)
	for {
		n, err := r.Read(buf)
		got = append(got, buf[:n]...)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(got, data) {
		t.Fatal("bytes differ")
	}
	if n, err := r.Read(buf); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("read after EOF = %d, %v", n, err)
	}
	if err := r.Close(); err != nil || r.Close() != nil {
		t.Fatal("Close is idempotent")
	}
}

func TestDownloadMissingFileIsNotFound(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	_, err := c.DownloadFileStream(context.Background(), fileTenant, bucket, "absent.bin")
	wantCode(t, err, codes.NotFound)
	_, err = c.DownloadFile(context.Background(), fileTenant, bucket, "absent.bin")
	wantCode(t, err, codes.NotFound)
}

func TestDownloadStreamNoDeadline(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s, rociadb.WithRequestTimeout(50*time.Millisecond))
	data := payload(8 * testharness.DownloadChunkSize)
	upload(t, c, "slow.bin", data, rociadb.FileUploadOptions{})
	s.DelayDownloadChunks(25 * time.Millisecond)
	start := time.Now()
	got, err := c.DownloadFile(context.Background(), fileTenant, bucket, "slow.bin")
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("download: %v", err)
	}
	if d := time.Since(start); d < 200*time.Millisecond {
		t.Fatalf("the transfer took %v: the delays did not apply", d)
	}
	r, err := c.DownloadFileStream(context.Background(), fileTenant, bucket, "slow.bin")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if got, err := io.ReadAll(r); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("stream: %v", err)
	}
}

func TestDownloadCancelMidStream(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	data := payload(40 * testharness.DownloadChunkSize)
	upload(t, c, "big.bin", data, rociadb.FileUploadOptions{})
	s.DelayDownloadChunks(50 * time.Millisecond)
	baseline := runtime.NumGoroutine()

	// Cancelling the caller's context ends a Read in progress.
	ctx, cancel := context.WithCancel(context.Background())
	r, err := c.DownloadFileStream(ctx, fileTenant, bucket, "big.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Read(make([]byte, 10)); err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(20*time.Millisecond, cancel)
	start := time.Now()
	_, err = io.ReadAll(r)
	if !errors.Is(err, context.Canceled) || time.Since(start) > time.Second {
		t.Fatalf("after %v: %v", time.Since(start), err)
	}
	wantCode(t, err, codes.Canceled)
	_ = r.Close()

	// Close from another goroutine ends a Read in progress too.
	r, err = c.DownloadFileStream(context.Background(), fileTenant, bucket, "big.bin")
	if err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(20*time.Millisecond, func() { _ = r.Close() })
	start = time.Now()
	_, err = io.ReadAll(r)
	if err == nil || !errors.Is(err, os.ErrClosed) || time.Since(start) > time.Second {
		t.Fatalf("after %v: %v", time.Since(start), err)
	}
	if _, err := r.Read(make([]byte, 1)); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("read after Close = %v", err)
	}

	// The buffered and verified downloads honour cancellation the same way.
	ctx, cancel = context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)
	start = time.Now()
	if _, err := c.DownloadFile(ctx, fileTenant, bucket, "big.bin"); !errors.Is(err, context.Canceled) || time.Since(start) > time.Second {
		t.Fatalf("DownloadFile after %v: %v", time.Since(start), err)
	}
	ctx, cancel = context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)
	if _, err := c.DownloadFileVerifiedTo(ctx, fileTenant, bucket, "big.bin", io.Discard); !errors.Is(err, context.Canceled) {
		t.Fatalf("DownloadFileVerifiedTo: %v", err)
	}
	waitGoroutines(t, baseline+2)
}

// slowReader produces size bytes in 64 KiB pieces, one every 10 ms.
type slowReader struct{ left int }

func (r *slowReader) Read(p []byte) (int, error) {
	if r.left == 0 {
		return 0, io.EOF
	}
	time.Sleep(10 * time.Millisecond)
	n := min(len(p), r.left, 64<<10)
	clear(p[:n])
	r.left -= n
	return n, nil
}

func TestUploadCancelMidStream(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	baseline := runtime.NumGoroutine()
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(150*time.Millisecond, cancel)
	start := time.Now()
	err := c.UploadFileChunked(ctx, fileTenant, bucket, "cancelled.bin", &slowReader{left: 64 * oneMiB},
		rociadb.FileStreamUploadOptions{SizeBytes: 64 * oneMiB})
	if !errors.Is(err, context.Canceled) || time.Since(start) > time.Second {
		t.Fatalf("after %v: %v", time.Since(start), err)
	}
	wantCode(t, err, codes.Canceled)
	wantNotStored(t, s, "cancelled.bin")
	waitGoroutines(t, baseline+2)
}

func TestDownloadVerifiedToSurfacesAMidStreamFailure(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	data := payload(4 * oneMiB)
	upload(t, c, "torn.bin", data, rociadb.FileUploadOptions{})
	s.FailDownloadAfterChunks(3, codes.Unavailable)
	var sink bytes.Buffer
	_, err := c.DownloadFileVerifiedTo(context.Background(), fileTenant, bucket, "torn.bin", &sink)
	wantCode(t, err, codes.Unavailable)
	if sink.Len() == 0 || sink.Len() >= len(data) || !bytes.Equal(sink.Bytes(), data[:sink.Len()]) {
		t.Fatalf("wrote %d of %d", sink.Len(), len(data))
	}
}

func TestDownloadVerifiedReturnsTheBytes(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	data := payload(oneMiB + 17)
	upload(t, c, "verified.bin", data, rociadb.FileUploadOptions{})
	got, err := c.DownloadFileVerified(context.Background(), fileTenant, bucket, "verified.bin")
	if err != nil || !bytes.Equal(got, data) || s.CallCount(statM) != 1 || s.CallCount(downloadM) != 1 {
		t.Fatalf("verified: %v (stat %d, download %d)", err, s.CallCount(statM), s.CallCount(downloadM))
	}
}

func TestDownloadVerifiedChecksumMismatch(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	data := payload(4096)
	sum := digest(data)
	upload(t, c, "tampered.bin", data, rociadb.FileUploadOptions{})
	s.CorruptStoredBytes(fileTenant, bucket, "tampered.bin")
	_, err := c.DownloadFileVerified(context.Background(), fileTenant, bucket, "tampered.bin")
	e := wantKind(t, err, rociadb.KindChecksumMismatch)
	if !bytes.Equal(e.ExpectedChecksum, sum[:]) || len(e.ActualChecksum) != 32 || bytes.Equal(e.ActualChecksum, sum[:]) {
		t.Fatalf("checksums %x %x", e.ExpectedChecksum, e.ActualChecksum)
	}
	if got, err := c.DownloadFile(context.Background(), fileTenant, bucket, "tampered.bin"); err != nil || bytes.Equal(got, data) {
		t.Fatal("the unverified download returns the corrupted bytes")
	}

	var w bytes.Buffer
	_, err = c.DownloadFileVerifiedTo(context.Background(), fileTenant, bucket, "tampered.bin", &w)
	wantKind(t, err, rociadb.KindChecksumMismatch)
	if w.Len() != len(data) {
		t.Fatalf("the writer received %d bytes", w.Len())
	}

	// A stored checksum that never matched: the message names the digest
	// actually computed.
	upload(t, c, "mislabelled.bin", payload(1024), rociadb.FileUploadOptions{})
	s.CorruptStoredChecksum(fileTenant, bucket, "mislabelled.bin")
	_, err = c.DownloadFileVerified(context.Background(), fileTenant, bucket, "mislabelled.bin")
	wantKind(t, err, rociadb.KindChecksumMismatch)
	actual := digest(payload(1024))
	if !strings.Contains(err.Error(), hex.EncodeToString(actual[:])) {
		t.Fatal(err)
	}
}

func TestDownloadVerifiedSizeMismatch(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	data := payload(4096)
	upload(t, c, "truncated.bin", data, rociadb.FileUploadOptions{})
	s.DropStoredByte(fileTenant, bucket, "truncated.bin")
	_, err := c.DownloadFileVerified(context.Background(), fileTenant, bucket, "truncated.bin")
	if e := wantKind(t, err, rociadb.KindSizeMismatch); e.ExpectedSize != 4096 || e.ActualSize != 4095 {
		t.Fatalf("sizes %d %d", e.ExpectedSize, e.ActualSize)
	}
	var w bytes.Buffer
	_, err = c.DownloadFileVerifiedTo(context.Background(), fileTenant, bucket, "truncated.bin", &w)
	if e := wantKind(t, err, rociadb.KindSizeMismatch); e.ActualSize != 4095 || w.Len() != 4095 {
		t.Fatalf("sizes %d, wrote %d", e.ActualSize, w.Len())
	}
}

func TestDownloadVerifiedMissingFile(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	_, err := c.DownloadFileVerified(context.Background(), fileTenant, bucket, "absent.bin")
	wantCode(t, err, codes.NotFound)
	var w bytes.Buffer
	_, err = c.DownloadFileVerifiedTo(context.Background(), fileTenant, bucket, "absent.bin", &w)
	wantCode(t, err, codes.NotFound)
	if s.CallCount(statM) != 2 || s.CallCount(downloadM) != 0 || w.Len() != 0 {
		t.Fatalf("stat %d, download %d, wrote %d", s.CallCount(statM), s.CallCount(downloadM), w.Len())
	}
}

func TestDownloadVerifiedToStreamsIntoAWriter(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	data := payload(oneMiB + 12_345)
	upload(t, c, "streamed-out.bin", data, rociadb.FileUploadOptions{})
	var w bytes.Buffer
	n, err := c.DownloadFileVerifiedTo(context.Background(), fileTenant, bucket, "streamed-out.bin", &w)
	if err != nil || n != uint64(len(data)) || !bytes.Equal(w.Bytes(), data) {
		t.Fatalf("verified to: %d, %v", n, err)
	}

	path := filepath.Join(t.TempDir(), "on-disk.bin")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	n, err = c.DownloadFileVerifiedTo(context.Background(), fileTenant, bucket, "streamed-out.bin", f)
	_ = f.Close()
	if err != nil || n != uint64(len(data)) {
		t.Fatalf("to a file: %d, %v", n, err)
	}
	if got, _ := os.ReadFile(path); !bytes.Equal(got, data) {
		t.Fatal("the file on disk differs")
	}
}

// refusingWriter accepts allowed bytes and then fails.
type refusingWriter struct{ written, allowed int }

var errGone = errors.New("the download destination went away")

func (w *refusingWriter) Write(p []byte) (int, error) {
	n := min(len(p), w.allowed-w.written)
	w.written += n
	if n < len(p) {
		return n, errGone
	}
	return n, nil
}

func TestDownloadVerifiedToSurfacesAFailingWriter(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	upload(t, c, "unwritable.bin", payload(512*1024), rociadb.FileUploadOptions{})
	w := &refusingWriter{allowed: 70_000}
	_, err := c.DownloadFileVerifiedTo(context.Background(), fileTenant, bucket, "unwritable.bin", w)
	e := wantKind(t, err, rociadb.KindIO)
	if e.Message != "writing the downloaded file" || !errors.Is(err, errGone) || w.written != 70_000 {
		t.Fatalf("%v, wrote %d", err, w.written)
	}
}

func TestStatFileTimestamps(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	upload(t, c, "stamped.bin", []byte("bytes"), rociadb.FileUploadOptions{})
	md, err := c.StatFile(context.Background(), fileTenant, bucket, "stamped.bin")
	if err != nil {
		t.Fatal(err)
	}
	f := stored(t, s, "stamped.bin")
	if md.CreatedAt.String() != f.CreatedAt || md.UpdatedAt.String() != f.UpdatedAt || md.CreatedAt != md.UpdatedAt {
		t.Fatalf("timestamps %v %v", md.CreatedAt, md.UpdatedAt)
	}
	created, err := md.CreatedAt.Time()
	if err != nil || !created.Equal(testharness.NthWriteTime(1)) {
		t.Fatalf("created %v, %v", created, err)
	}
	if n, err := md.CreatedAt.UnixNanos(); err != nil || n != created.UnixNano() {
		t.Fatalf("nanos %d, %v", n, err)
	}
}

func TestReplacementMovesUpdatedAt(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	upload(t, c, "replaced.bin", payload(128), rociadb.FileUploadOptions{})
	first, _ := c.StatFile(context.Background(), fileTenant, bucket, "replaced.bin")
	upload(t, c, "replaced.bin", payload(256), rociadb.FileUploadOptions{})
	second, err := c.StatFile(context.Background(), fileTenant, bucket, "replaced.bin")
	if err != nil || second.CreatedAt != first.CreatedAt || second.UpdatedAt == first.UpdatedAt || second.SizeBytes != 256 {
		t.Fatalf("second %+v, %v", second, err)
	}
	created, _ := second.CreatedAt.Time()
	updated, _ := second.UpdatedAt.Time()
	if updated.Sub(created) < time.Second {
		t.Fatalf("updated %v, created %v", updated, created)
	}
}

func TestNonRFC3339TimestampReachesTheCallerRaw(t *testing.T) {
	s := testharness.NewServer(t)
	s.EmitNonRFC3339Timestamps()
	c := plainClient(t, s)
	upload(t, c, "other-format.bin", []byte("bytes"), rociadb.FileUploadOptions{})
	md, err := c.StatFile(context.Background(), fileTenant, bucket, "other-format.bin")
	if err != nil {
		t.Fatal(err)
	}
	f := stored(t, s, "other-format.bin")
	if md.CreatedAt.String() != f.CreatedAt || !strings.Contains(f.CreatedAt, " ") {
		t.Fatalf("raw %q vs %q", md.CreatedAt, f.CreatedAt)
	}
	_, err = md.CreatedAt.Time()
	if e := wantKind(t, err, rociadb.KindDecode); e.Message != "file timestamp" || !strings.Contains(err.Error(), f.CreatedAt) || !strings.Contains(err.Error(), "offset") {
		t.Fatal(err)
	}
	if _, err := md.UpdatedAt.UnixNanos(); err == nil {
		t.Fatal("both accessors run the same parser")
	}
	sum := digest([]byte("bytes"))
	if md.SizeBytes != 5 || md.ContentType != "application/octet-stream" || !bytes.Equal(md.Checksum, sum[:]) {
		t.Fatalf("metadata %+v", md)
	}
}

func TestDeleteFileIsIdempotent(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	upload(t, c, "doomed.bin", []byte("bytes"), rociadb.FileUploadOptions{})
	for range 3 {
		if err := c.DeleteFile(context.Background(), fileTenant, bucket, "doomed.bin", rociadb.WriteOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.DeleteFile(context.Background(), fileTenant, bucket, "never.bin", rociadb.WriteOptions{RequestID: "del-key"}); err != nil {
		t.Fatal(err)
	}
	_, err := c.StatFile(context.Background(), fileTenant, bucket, "doomed.bin")
	wantCode(t, err, codes.NotFound)
	reqs := s.Requests(pb.FileService_Delete_FullMethodName)
	if !regexp.MustCompile(`^delete_file:`+uuidSuffix).MatchString(reqs[0].Message.(*pb.DeleteRequest).RequestId) ||
		reqs[3].Message.(*pb.DeleteRequest).RequestId != "del-key" {
		t.Fatal("delete keys")
	}
}

func TestListBucketsAndFiles(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	for _, f := range [][2]string{{bucket, "a.bin"}, {bucket, "b.bin"}, {bucket, "c.bin"}, {"archive", "old.bin"}} {
		if err := c.UploadFile(context.Background(), fileTenant, f[0], f[1], []byte("x"), rociadb.FileUploadOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	buckets, err := c.ListBuckets(context.Background(), fileTenant, nil, "")
	if err != nil || !equal(buckets.Items, []string{"archive", "assets"}) || buckets.NextCursor != "" {
		t.Fatalf("buckets %+v, %v", buckets, err)
	}
	first, err := c.ListFiles(context.Background(), fileTenant, bucket, rociadb.Limit(2), "")
	if err != nil || !equal(first.Items, []string{"a.bin", "b.bin"}) || first.NextCursor == "" {
		t.Fatalf("first %+v, %v", first, err)
	}
	second, err := c.ListFiles(context.Background(), fileTenant, bucket, rociadb.Limit(2), first.NextCursor)
	if err != nil || !equal(second.Items, []string{"c.bin"}) || second.NextCursor != "" {
		t.Fatalf("second %+v, %v", second, err)
	}
	unknown, err := c.ListFiles(context.Background(), fileTenant, "no-such-bucket", nil, "")
	if err != nil || len(unknown.Items) != 0 {
		t.Fatalf("unknown %+v, %v", unknown, err)
	}
	if _, err := c.ListFiles(context.Background(), fileTenant, bucket, rociadb.Limit(0), ""); err == nil {
		t.Fatal("a zero limit is refused")
	}
	if got := s.Requests(pb.FileService_ListBuckets_FullMethodName)[0].Message.(*pb.ListBucketsRequest).Page.GetLimit(); got != 20 {
		t.Fatalf("default limit %d", got)
	}
}

func TestUploadTimestampsReachTheWireAndComeBack(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	upload(t, c, "restored.bin", payload(64), rociadb.FileUploadOptions{})
	created := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	updated := time.Date(2024, 3, 1, 12, 30, 45, 500_000_000, time.FixedZone("", 2*3600))
	upload(t, c, "restored.bin", payload(2*oneMiB+1), rociadb.FileUploadOptions{
		Timestamps: &rociadb.FileTimestamps{CreatedAt: created, UpdatedAt: updated}})
	calls := uploads(s)
	dated, undated := calls[len(calls)-1], calls[0]
	if dated[0].CreatedAt != "2024-01-01T00:00:00Z" || dated[0].UpdatedAt != "2024-03-01T12:30:45.5+02:00" || dated[1].CreatedAt != "" {
		t.Fatalf("wire %q %q", dated[0].CreatedAt, dated[0].UpdatedAt)
	}
	if undated[0].CreatedAt != "" || undated[0].UpdatedAt != "" {
		t.Fatal("an undated upload leaves both empty")
	}
	md, err := c.StatFile(context.Background(), fileTenant, bucket, "restored.bin")
	if err != nil || md.CreatedAt.String() != "2024-01-01T00:00:00Z" || md.UpdatedAt.String() != "2024-03-01T12:30:45.5+02:00" {
		t.Fatalf("stat %+v, %v", md, err)
	}

	// Copy the file with its dates, through the chunked upload.
	data, err := c.DownloadFile(context.Background(), fileTenant, bucket, "restored.bin")
	if err != nil {
		t.Fatal(err)
	}
	ca, _ := md.CreatedAt.Time()
	ua, _ := md.UpdatedAt.Time()
	if err := c.UploadFileChunked(context.Background(), fileTenant, bucket, "copy.bin", bytes.NewReader(data),
		rociadb.FileStreamUploadOptions{SizeBytes: uint64(len(data)), Checksum: digest(data), Timestamps: &rociadb.FileTimestamps{CreatedAt: ca, UpdatedAt: ua}}); err != nil {
		t.Fatal(err)
	}
	cp, err := c.StatFile(context.Background(), fileTenant, bucket, "copy.bin")
	if err != nil || cp.CreatedAt != md.CreatedAt || cp.UpdatedAt != md.UpdatedAt {
		t.Fatalf("copy %+v, %v", cp, err)
	}
}

func TestUploadWithOneDateIsRefusedByTheServer(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	err := c.UploadFile(context.Background(), fileTenant, bucket, "half-dated.bin", payload(16), rociadb.FileUploadOptions{
		Timestamps: &rociadb.FileTimestamps{CreatedAt: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)}})
	wantCode(t, err, codes.InvalidArgument)
	_, err = c.StatFile(context.Background(), fileTenant, bucket, "half-dated.bin")
	wantCode(t, err, codes.NotFound)
}

func TestFileCallsAfterCloseFail(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	_ = c.Close()
	ctx := context.Background()
	checks := []error{
		c.UploadFile(ctx, fileTenant, bucket, "f", nil, rociadb.FileUploadOptions{}),
		c.UploadFileChunked(ctx, fileTenant, bucket, "f", bytes.NewReader(nil), rociadb.FileStreamUploadOptions{}),
		c.UploadFileStream(ctx, uploadStream()),
		c.DeleteFile(ctx, fileTenant, bucket, "f", rociadb.WriteOptions{}),
	}
	_, err := c.DownloadFileStream(ctx, fileTenant, bucket, "f")
	checks = append(checks, err)
	_, err = c.StatFile(ctx, fileTenant, bucket, "f")
	checks = append(checks, err)
	for _, err := range checks {
		wantKind(t, err, rociadb.KindConnection)
	}
	if s.CallCount(uploadM) != 0 || s.CallCount(downloadM) != 0 {
		t.Fatal("nothing may be sent after Close")
	}
}

func TestFileDebugLinesCarryNoPayload(t *testing.T) {
	s := testharness.NewServer(t)
	logger, logs := captureLogs()
	c := plainClient(t, s, rociadb.WithLogger(logger))
	secret := []byte("payload-that-must-never-be-logged")
	upload(t, c, "logged.bin", secret, rociadb.FileUploadOptions{})
	if _, err := c.DownloadFile(context.Background(), fileTenant, bucket, "logged.bin"); err != nil {
		t.Fatal(err)
	}
	out := logs.String()
	if strings.Contains(out, string(secret)) || !strings.Contains(out, "uploading file") || !strings.Contains(out, "file_id=logged.bin") {
		t.Fatalf("logs %q", out)
	}
	// Past the one warning a client without auth logs when it is built.
	calls := out[strings.Index(out, "uploading file"):]
	if strings.Contains(calls, "level=WARN") || strings.Contains(calls, "level=INFO") || strings.Contains(calls, "level=ERROR") {
		t.Fatalf("routine calls log at debug only: %q", out)
	}
}
