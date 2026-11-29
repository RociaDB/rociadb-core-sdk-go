package rociadb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"iter"
	"log/slog"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"
)

const (
	// uploadChunkSize is the size of every upload message the SDK emits,
	// except the last one: the largest chunk the server accepts, and so the
	// fewest messages for a given file. Not configurable.
	uploadChunkSize = 1 << 20

	// defaultContentType is the MIME type recorded for a file whose uploader
	// named none.
	defaultContentType = "application/octet-stream"

	// maxPreallocatedDownloadBytes caps the buffer [Client.DownloadFileVerified]
	// reserves from the size the server reported. That size is the server's
	// word, not a measurement, so reserving it blindly would let a buggy
	// server make the client allocate gigabytes before a byte has arrived. A
	// larger file simply grows the buffer as it streams.
	maxPreallocatedDownloadBytes = 64 << 20

	// uploadOperation tags every error the three upload paths produce, and
	// labels the pre-flight refresh and the replay. One constant because all
	// three go through [Client.uploadRaw].
	uploadOperation = "failed to upload file"

	// downloadOperation tags a failure to open a download stream.
	downloadOperation = "failed to start file download"

	// downloadStreamOperation tags a failure during a download stream that
	// had already been accepted: a different event from failing to open it.
	downloadStreamOperation = "file download stream failed"

	// downloadWriteContext is the Message of the [KindIO] error a verified
	// download reports when the caller's writer refuses bytes.
	downloadWriteContext = "writing the downloaded file"

	// uploadSourceContext is the Message of the [KindIO] error
	// [Client.UploadFileChunked] reports when the caller's reader fails.
	uploadSourceContext = "reading the upload source"

	// maxEmptyReads is how many consecutive (0, nil) reads the chunked upload
	// tolerates before giving up on its source with [io.ErrNoProgress].
	maxEmptyReads = 100
)

// FileMetadata is what the server records for one stored file, as
// [Client.StatFile] returns it.
//
// It describes the published version of the file: an upload still in flight
// is invisible here, exactly as it is to [Client.ListFiles] and the
// downloads.
type FileMetadata struct {
	// SizeBytes is the total size of the stored file in bytes. The server
	// rejects an upload whose chunks do not add up to the size declared on
	// its first message, so this describes bytes it actually received; it
	// is still not a measurement of what is stored now, which is why the
	// verified downloads check against it rather than assume.
	SizeBytes uint64
	// ContentType is the MIME type recorded at upload time, exactly as the
	// uploader declared it; the server does not inspect the bytes. The two
	// helper uploads always declare one ("application/octet-stream" when the
	// caller named none), so an empty value means the file was written by
	// [Client.UploadFileStream] or by another client.
	ContentType string
	// Checksum is the SHA-256 digest recorded at upload time, as raw bytes.
	//
	// It is never verified by the server: the server checks that the
	// uploader sent 32 bytes and stores them, and never hashes what it
	// received. So this is what was claimed for the file, not a fact about
	// its contents, which is the reason [Client.DownloadFileVerified] exists
	// and the limit of what it can prove. Its length is the server's to
	// report; a value that is not 32 bytes simply cannot match.
	Checksum []byte
	// CreatedAt is when this file id was first uploaded, as the server
	// formatted it, or the date its uploader supplied instead (see
	// [FileTimestamps]). A replacement leaves it alone.
	CreatedAt FileTimestamp
	// UpdatedAt is when this file id was most recently uploaded, as the
	// server formatted it, or the date its uploader supplied instead. Equal
	// to CreatedAt until the file is replaced, for a file whose dates the
	// server stamped.
	UpdatedAt FileTimestamp
}

// fileMetadataFrom converts the wire response, parsing nothing.
func fileMetadataFrom(r *pb.StatResponse) *FileMetadata {
	return &FileMetadata{
		SizeBytes:   r.SizeBytes,
		ContentType: r.ContentType,
		Checksum:    r.Checksum,
		CreatedAt:   FileTimestamp{raw: r.CreatedAt},
		UpdatedAt:   FileTimestamp{raw: r.UpdatedAt},
	}
}

// FileTimestamps are dates to record for an uploaded file instead of the
// time of the upload.
//
// Leave them unset for a new file: the server then stamps the commit time,
// which is what [FileMetadata] should say about a file written now. Set them
// only to give a file back an age it had elsewhere, a restore or a copy from
// another installation, typically from the [FileMetadata] that
// [Client.StatFile] reported there (see [FileTimestamp.Time]).
//
// Each is sent in RFC 3339 with nanosecond precision and its own offset
// ([time.RFC3339Nano]); a zero time is sent empty. The server stores both
// strings as written and hands them back from Stat unchanged, a replacement
// included. It refuses the upload with INVALID_ARGUMENT, before any chunk is
// written, when only one of the two is given or CreatedAt is later than
// UpdatedAt. A server older than rocia-db 1.0.0 ignores both and dates the
// file from the upload.
type FileTimestamps struct {
	// CreatedAt is the date the file was first written.
	CreatedAt time.Time
	// UpdatedAt is the date the file was last written.
	UpdatedAt time.Time
}

// wire returns the two dates as the upload's first message carries them:
// empty strings when ts is nil, and for a zero time.
func (ts *FileTimestamps) wire() (createdAt, updatedAt string) {
	if ts == nil {
		return "", ""
	}
	return formatWireTime(ts.CreatedAt), formatWireTime(ts.UpdatedAt)
}

func formatWireTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.Format(time.RFC3339Nano)
}

// FileUploadOptions are the options of [Client.UploadFile]. The zero value
// is ready to use: "application/octet-stream", a checksum computed from the
// bytes, a generated idempotency key, and server-stamped dates.
type FileUploadOptions struct {
	// ContentType is the MIME type recorded for the file. Empty means
	// "application/octet-stream". The server records it as given and never
	// inspects the bytes.
	ContentType string
	// RequestID is the idempotency key. Empty generates one
	// ("upload_file:<uuid>"). Supply it, and reuse it on a retry, so an
	// upload replayed after a timeout is absorbed rather than performed
	// twice.
	RequestID string
	// Checksum is the SHA-256 digest of the bytes. nil computes it from the
	// buffer, which is almost always what you want. The server checks its
	// length and nothing else, so a digest that does not match the bytes
	// produces an upload that looks successful while recording a checksum
	// the stored file does not satisfy.
	Checksum *[32]byte
	// Timestamps, when not nil, are the dates to record instead of the time
	// of the upload; see [FileTimestamps].
	Timestamps *FileTimestamps
}

// FileStreamUploadOptions are the options of [Client.UploadFileChunked].
//
// SizeBytes and Checksum are required: the file's metadata travels on the
// first message, before a byte has been read from the source, so neither
// can be derived on the fly. Hash the source ahead of time (a first pass
// over the file, for example).
type FileStreamUploadOptions struct {
	// SizeBytes is the exact number of bytes the source will produce.
	SizeBytes uint64
	// Checksum is the SHA-256 digest of the complete file.
	Checksum [32]byte
	// ContentType is the MIME type recorded for the file. Empty means
	// "application/octet-stream".
	ContentType string
	// RequestID is the idempotency key. Empty generates one
	// ("upload_file:<uuid>"). Supply it, and reuse it on a retry, so an
	// upload replayed after a timeout is absorbed rather than performed
	// twice.
	RequestID string
	// Timestamps, when not nil, are the dates to record instead of the time
	// of the upload; see [FileTimestamps].
	Timestamps *FileTimestamps
}

// uploadHead is the file metadata only the first message of an upload
// carries; every later message leaves these fields empty, since the server
// reads them off the first message only.
type uploadHead struct {
	tenantID, bucket, fileID string
	contentType              string
	checksum                 [32]byte
	requestID                string
	createdAt, updatedAt     string
}

func newUploadHead(tenantID, bucket, fileID, contentType string, checksum [32]byte, requestID string, ts *FileTimestamps) uploadHead {
	if contentType == "" {
		contentType = defaultContentType
	}
	created, updated := ts.wire()
	return uploadHead{
		tenantID: tenantID, bucket: bucket, fileID: fileID, contentType: contentType,
		checksum: checksum, requestID: requestKey(requestID, "upload_file:"),
		createdAt: created, updatedAt: updated,
	}
}

// first is the first message of the upload: every metadata field, the
// declared total and the first chunk (empty for a zero-byte file).
func (h uploadHead) first(size uint64, chunk []byte) *pb.UploadRequest {
	return &pb.UploadRequest{
		TenantId: h.tenantID, Bucket: h.bucket, FileId: h.fileID,
		SizeBytes: size, ContentType: h.contentType, Checksum: h.checksum[:],
		Chunk: chunk, RequestId: h.requestID, CreatedAt: h.createdAt, UpdatedAt: h.updatedAt,
	}
}

// defaultUploadKey is the idempotency key an upload gets when the caller
// supplies none.
func defaultUploadKey() string { return requestKey("", "upload_file:") }

// resolveChecksum is the caller's digest when given, else the SHA-256 of
// data.
func resolveChecksum(given *[32]byte, data []byte) [32]byte {
	if given != nil {
		return *given
	}
	return sha256.Sum256(data)
}

// validateFileSize refuses a file larger than the client's ceiling before
// anything is sent.
func validateFileSize(size, maxFileBytes uint64) error {
	if size > maxFileBytes {
		return validationError(fmt.Sprintf("file is %d bytes, which exceeds the client's %d-byte limit (see WithMaxFileBytes)", size, maxFileBytes))
	}
	return nil
}

// chunkUploadRequests slices data into the messages of one upload attempt:
// 1 MiB chunks, the last one possibly shorter, metadata on the first only.
// A zero-byte file is one empty message, since the server learns the file's
// metadata only from a message. The chunks share data's memory.
func chunkUploadRequests(head uploadHead, data []byte) []*pb.UploadRequest {
	size := uint64(len(data))
	reqs := []*pb.UploadRequest{head.first(size, data[:min(len(data), uploadChunkSize)])}
	for off := uploadChunkSize; off < len(data); off += uploadChunkSize {
		reqs = append(reqs, &pb.UploadRequest{Chunk: data[off:min(off+uploadChunkSize, len(data))]})
	}
	return reqs
}

// UploadFile uploads data as one file, split into 1 MiB messages (the
// largest the server accepts; not configurable).
//
// When opts.Checksum is nil the SHA-256 digest of data is computed and sent.
// A file larger than the client's ceiling ([WithMaxFileBytes], 5 GiB by
// default) is refused with a [KindValidation] error before anything is
// sent. data is not copied: do not modify it until UploadFile returns.
//
// This is the one upload that gets the full treatment a unary call gets:
// the token is refreshed before the call when little of its lifetime is
// left, and an UNAUTHENTICATED answer triggers one refresh and one re-send,
// never more. It can, because it owns its bytes and rebuilds the stream, and
// because the re-send carries the same request id, so a replay that lands
// on an upload the server had already committed is absorbed rather than
// written twice. The request timeout ([WithRequestTimeout]) does not apply
// to any upload: bound it with ctx.
func (c *Client) UploadFile(ctx context.Context, tenantID, bucket, fileName string, data []byte, opts FileUploadOptions) error {
	size := uint64(len(data))
	if err := validateFileSize(size, c.maxFileBytes); err != nil {
		return err
	}
	c.logger.Debug("uploading file", "tenant_id", tenantID, "bucket", bucket, "file_id", fileName, "size_bytes", size)
	head := newUploadHead(tenantID, bucket, fileName, opts.ContentType, resolveChecksum(opts.Checksum, data), opts.RequestID, opts.Timestamps)
	_, err := withReplay(c, ctx, uploadOperation, func() (struct{}, error) {
		// A fresh message list per attempt, carrying the same request id:
		// that is what makes the replay safe.
		reqs := chunkUploadRequests(head, data)
		return struct{}{}, c.uploadRaw(ctx, func(send func(*pb.UploadRequest) error) error {
			for _, r := range reqs {
				if err := send(r); err != nil {
					return err
				}
			}
			return nil
		})
	})
	return err
}

// UploadFileChunked uploads a file read from src without buffering it: the
// bytes are re-sliced into 1 MiB messages (the last one possibly shorter),
// however src happens to deliver them, and never more than one message's
// worth is held at a time.
//
// opts.SizeBytes must be the exact number of bytes src will produce, and
// opts.Checksum their SHA-256 digest. Both travel on the first message,
// which is why they are declared rather than computed, but both are checked
// here as the bytes go by, and the message that would complete the upload
// is held back until they have been: it goes out only once src has reported
// the end of its data (io.EOF), the count is exact and the digest matches.
// When anything disagrees, the stream is aborted rather than closed, so the
// server never sees a complete upload and stores nothing:
//
//   - src produces more bytes than declared: a [KindValidation] error, as
//     soon as the excess is read; the offending bytes are never sent.
//   - src ends short: a [KindValidation] error naming both counts.
//   - the bytes hash to something other than opts.Checksum: a
//     [KindValidation] error naming both digests.
//   - src fails partway through: a [KindIO] error wrapping its error.
//
// These client-side errors take precedence over whatever status the server
// returns for a stream that then ended early, because they say what
// actually went wrong.
//
// "Partway through" is exact. src is read once past the declared total,
// since that is how an over-long source is caught, so a source that fails
// right after its last byte is ordinary: once every declared byte has been
// read, a failure of src no longer fails the upload. The upload completes,
// UploadFileChunked returns the server's verdict, and the failure is logged as a
// warning. The exception is a SizeBytes of zero: a failing source is then
// always reported, because publishing replaces whatever is stored under the
// file id, and forgiving it would let a size computed as zero by mistake
// destroy a stored file and report success. A reader that returns bytes
// together with an error has those bytes counted first; one that keeps
// returning (0, nil) is given up on with [io.ErrNoProgress] after 100
// consecutive reads.
//
// A declared size over the client's ceiling ([WithMaxFileBytes]) is refused
// before the call opens. With auth enabled the token is refreshed before the
// call opens if little of its lifetime is left, and that is all: an
// UNAUTHENTICATED answer is returned rather than retried, because src cannot
// be re-read. Recover with [Client.RefreshAuthToken] and a fresh source,
// reusing opts.RequestID so the server recognises the replay. ctx bounds the
// whole transfer; no request timeout applies. src itself is not interrupted
// by ctx: a Read that blocks forever blocks the upload.
func (c *Client) UploadFileChunked(ctx context.Context, tenantID, bucket, fileName string, src io.Reader, opts FileStreamUploadOptions) error {
	if err := validateFileSize(opts.SizeBytes, c.maxFileBytes); err != nil {
		return err
	}
	c.logger.Debug("uploading file from a chunk stream", "tenant_id", tenantID, "bucket", bucket, "file_id", fileName, "size_bytes", opts.SizeBytes)
	head := newUploadHead(tenantID, bucket, fileName, opts.ContentType, opts.Checksum, opts.RequestID, opts.Timestamps)
	rc := newRechunker(head, opts.SizeBytes, src, c.logger)
	return c.uploadRaw(ctx, func(send func(*pb.UploadRequest) error) error {
		for {
			req, err := rc.next()
			if err != nil || req == nil {
				return err
			}
			if err := send(req); err != nil {
				return err
			}
		}
	})
}

// UploadFileStream uploads a caller-built sequence of [UploadRequest]
// messages as they are, the escape hatch for a stream the other two uploads
// cannot express. Nothing is re-chunked, hashed, checked or generated; the
// caller owns the server's wire contract:
//
//   - the first message carries the tenant id, bucket, file id, size_bytes
//     (the exact total) and checksum (the SHA-256 of the whole file, 32 raw
//     bytes);
//   - no message's chunk exceeds 1 MiB (1,048,576 bytes); below that the
//     server accepts any slicing;
//   - content_type and checksum on later messages are ignored;
//   - request_id, if any, is read from the first message; none is generated
//     here, unlike every other write;
//   - created_at and updated_at stay empty unless the upload restores a
//     file's dates, and then come together (see [FileTimestamps]).
//
// A chunk over 1 MiB, a checksum of the wrong length or a mismatched
// size_bytes fail the upload with INVALID_ARGUMENT. The server never checks
// that checksum matches the bytes, so a wrong one still produces an upload
// that looks successful.
//
// An error yielded by requests aborts the stream (the server stores
// nothing) and is returned as a [KindIO] error wrapping it. A server that
// ends the call early stops the iteration. With auth enabled the token is
// refreshed before the call opens if little of its lifetime is left, and an
// UNAUTHENTICATED answer is returned, never replayed: the sequence is the
// caller's. Recover with [Client.RefreshAuthToken] and re-issue with the
// same request_id. ctx bounds the whole transfer; no request timeout
// applies.
func (c *Client) UploadFileStream(ctx context.Context, requests iter.Seq2[*UploadRequest, error]) error {
	c.logger.Debug("uploading a caller-built file stream")
	return c.uploadRaw(ctx, func(send func(*pb.UploadRequest) error) error {
		for req, err := range requests {
			if err != nil {
				return ioError("the upload request stream", err)
			}
			if err := send(req); err != nil {
				return err
			}
		}
		return nil
	})
}

// errStreamEnded is what uploadRaw's send function returns once the stream
// can take no more messages; uploadRaw itself knows why.
var errStreamEnded = errors.New("the upload stream has ended")

// uploadRaw issues one Upload RPC: the one place the generated client's
// Upload is called, and so the one place that runs the pre-flight token
// refresh every upload gets. produce sends the messages through send and
// returns nil once the last has gone out, or the first error send returned,
// or a client-side error of its own.
//
// A client-side error aborts the stream by cancelling it, so the server
// sees a reset rather than the end of the request stream and commits
// nothing, and is returned as is. Otherwise the request stream is closed
// and the server's answer returned, as a [KindStatus] error on failure. No
// request timeout applies and nothing is replayed here: [Client.UploadFile]
// replays by calling this again.
func (c *Client) uploadRaw(ctx context.Context, produce func(send func(*pb.UploadRequest) error) error) error {
	if err := c.checkOpen(); err != nil {
		return err
	}
	c.refreshBeforeStream(ctx, uploadOperation)
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := c.files.Upload(sctx, c.callOptions()...)
	if err != nil {
		return streamStatusError(ctx, uploadOperation, err, nil)
	}
	var sendErr error
	perr := produce(func(r *pb.UploadRequest) error {
		if err := stream.Send(r); err != nil {
			sendErr = err
			return errStreamEnded
		}
		return nil
	})
	switch {
	case sendErr != nil && !errors.Is(sendErr, io.EOF):
		return streamStatusError(ctx, uploadOperation, sendErr, nil)
	case sendErr == nil && perr != nil:
		cancel()
		return perr
	}
	// Either every message went out, or the server ended the call early
	// (Send reports io.EOF) and its status is what CloseAndRecv returns.
	if _, err := stream.CloseAndRecv(); err != nil {
		return streamStatusError(ctx, uploadOperation, err, stream.Trailer())
	}
	return nil
}

// rechunker turns an io.Reader into the messages of one chunked upload,
// checking the byte count and the digest as it goes. next returns the next
// message, nil once the upload is complete, or the client-side error that
// must abort it.
//
// It reads straight into the outgoing chunk, never asking src for more than
// the room left in it, so it holds at most one chunk however src slices its
// data. A full chunk goes out at once unless it is the one that completes
// the declared total: that one, like a shorter last chunk, waits until src
// has reported the end of its data and the digest has been checked, since
// sending it is what hands the server a stream it considers whole.
type rechunker struct {
	head      uploadHead
	size      uint64
	src       io.Reader
	logger    *slog.Logger
	buf       []byte
	sent      uint64
	wroteAny  bool
	exhausted bool
	hasher    hash.Hash
	probe     [512]byte
	empty     int
}

func newRechunker(head uploadHead, size uint64, src io.Reader, logger *slog.Logger) *rechunker {
	return &rechunker{head: head, size: size, src: src, logger: logger, buf: make([]byte, 0, uploadChunkSize), hasher: sha256.New()}
}

// held is the number of declared bytes read so far, sent or buffered.
func (r *rechunker) held() uint64 { return r.sent + uint64(len(r.buf)) }

func (r *rechunker) next() (*pb.UploadRequest, error) {
	for {
		if r.held() > r.size {
			return nil, validationError(fmt.Sprintf("UploadFileChunked received more data than SizeBytes (%d bytes) declared", r.size))
		}
		completes := r.held() == r.size
		if len(r.buf) == uploadChunkSize && (!completes || r.exhausted) {
			return r.emit()
		}
		if !r.exhausted {
			if err := r.read(); err != nil {
				return nil, err
			}
			continue
		}
		if r.held() != r.size {
			return nil, validationError(fmt.Sprintf("UploadFileChunked read %d bytes but SizeBytes declared %d", r.held(), r.size))
		}
		if len(r.buf) > 0 || !r.wroteAny {
			return r.emit()
		}
		return nil, nil
	}
}

// emit turns the buffer into the next message, checking the digest first
// when it is the message that completes the upload.
func (r *rechunker) emit() (*pb.UploadRequest, error) {
	if r.held() == r.size {
		var sum [32]byte
		r.hasher.Sum(sum[:0])
		if sum != r.head.checksum {
			return nil, validationError(fmt.Sprintf("UploadFileChunked read bytes whose SHA-256 is %x, but Checksum declared %x", sum, r.head.checksum))
		}
	}
	chunk := r.buf
	r.buf = nil
	if r.sent+uint64(len(chunk)) < r.size {
		// Not the last message: the next one needs a whole chunk of room. A
		// fresh buffer, because a sent message must not be modified.
		r.buf = make([]byte, 0, uploadChunkSize)
	}
	var req *pb.UploadRequest
	if !r.wroteAny {
		req = r.head.first(r.size, chunk)
	} else {
		req = &pb.UploadRequest{Chunk: chunk}
	}
	r.sent += uint64(len(chunk))
	r.wroteAny = true
	return req, nil
}

// read reads once from src: into the buffer while it has room, or into a
// small probe once it holds the completing chunk, where any byte at all is
// an overshoot. It returns the error that must abort the upload, if any.
func (r *rechunker) read() error {
	var n int
	var err error
	if len(r.buf) < uploadChunkSize {
		n, err = r.src.Read(r.buf[len(r.buf):uploadChunkSize])
		r.hasher.Write(r.buf[len(r.buf) : len(r.buf)+n])
		r.buf = r.buf[:len(r.buf)+n]
	} else {
		n, err = r.src.Read(r.probe[:])
		if n > 0 {
			return validationError(fmt.Sprintf("UploadFileChunked received more data than SizeBytes (%d bytes) declared", r.size))
		}
	}
	if n > 0 {
		r.empty = 0
	}
	if r.held() > r.size {
		// The overshoot wins over whatever error came with it.
		return nil
	}
	switch {
	case err == nil:
		if n == 0 {
			r.empty++
			if r.empty >= maxEmptyReads {
				return ioError(uploadSourceContext, io.ErrNoProgress)
			}
		}
		return nil
	case errors.Is(err, io.EOF):
		r.exhausted = true
		return nil
	case r.size > 0 && r.held() == r.size:
		// Every declared byte is in hand: the source failed after the last
		// byte this upload needed, so finish it and let the server judge.
		r.logger.Warn("the upload source failed after every declared byte had been read; completing the upload and reporting the server's verdict instead",
			"error", err.Error(), "size_bytes", r.size)
		r.exhausted = true
		return nil
	default:
		return ioError(uploadSourceContext, err)
	}
}

// DownloadFileStream opens a download and returns its bytes as an
// [io.ReadCloser], without buffering the file.
//
// It performs no integrity check: nothing on this path computes or checks a
// checksum, and the server sends none with a download. The transport catches
// corruption or truncation in transit, which says nothing about whether the
// stored bytes still match what was uploaded. [Client.DownloadFileVerified]
// and [Client.DownloadFileVerifiedTo] close that gap; to verify this stream
// by hand, hash what it yields and compare against [Client.StatFile]'s
// Checksum at the end.
//
// The call that opens the stream is covered like a unary call: the token is
// refreshed first if little of its lifetime is left, and an UNAUTHENTICATED
// rejection triggers one refresh and one re-issue, which is safe because a
// server that rejects the call does so before any byte exists. Nothing
// covers the stream once open: the server checked the token when it
// accepted the call, so a long transfer is not cut by the token expiring,
// but a status that ends the stream later is returned from Read, unretried,
// as a [KindStatus] error.
//
// No request timeout applies: how long a transfer takes is a property of
// the file's size and the link. ctx bounds the whole transfer; when it ends,
// Read returns a [KindStatus] error that also wraps ctx's error (so
// errors.Is(err, context.Canceled) holds). Close cancels the stream and
// always returns nil; a Read blocked in another goroutine then returns, and
// every later Read returns an error wrapping [fs.ErrClosed]. Read is not
// safe for concurrent use; Close may be called at any time. Close the
// reader when done with it, even after io.EOF.
func (c *Client) DownloadFileStream(ctx context.Context, tenantID, bucket, fileName string) (io.ReadCloser, error) {
	stream, cancel, err := c.openDownload(ctx, tenantID, bucket, fileName)
	if err != nil {
		return nil, err
	}
	return &downloadReader{ctx: ctx, stream: stream, cancel: cancel}, nil
}

// openDownload opens the Download stream on a context of its own, which the
// returned cancel ends; on failure it has already been cancelled.
func (c *Client) openDownload(ctx context.Context, tenantID, bucket, fileName string) (grpc.ServerStreamingClient[pb.DownloadResponse], context.CancelFunc, error) {
	c.logger.Debug("downloading file", "tenant_id", tenantID, "bucket", bucket, "file_id", fileName)
	c.refreshBeforeStream(ctx, downloadOperation)
	sctx, cancel := context.WithCancel(ctx)
	req := &pb.DownloadRequest{TenantId: tenantID, Bucket: bucket, FileId: fileName}
	stream, err := serverStreaming(c, sctx, downloadOperation, req, c.files.Download)
	if err != nil {
		cancel()
		return nil, nil, withContextCause(ctx, err)
	}
	return stream, cancel, nil
}

// downloadReader is the io.ReadCloser [Client.DownloadFileStream] returns.
type downloadReader struct {
	ctx     context.Context
	stream  grpc.ServerStreamingClient[pb.DownloadResponse]
	cancel  context.CancelFunc
	pending []byte
	err     error // sticky: io.EOF or the error that ended the stream
	closed  atomic.Bool
}

var errReadAfterClose = fmt.Errorf("read from a closed download stream: %w", fs.ErrClosed)

// Read implements io.Reader.
func (r *downloadReader) Read(p []byte) (int, error) {
	if r.closed.Load() {
		return 0, errReadAfterClose
	}
	if len(p) == 0 {
		return 0, nil
	}
	for len(r.pending) == 0 {
		if r.err != nil {
			return 0, r.err
		}
		msg, err := r.stream.Recv()
		if err != nil {
			switch {
			case errors.Is(err, io.EOF):
				r.err = io.EOF
			case r.closed.Load():
				r.err = errReadAfterClose
			default:
				r.err = streamStatusError(r.ctx, downloadStreamOperation, err, r.stream.Trailer())
			}
			r.cancel()
			continue
		}
		r.pending = msg.Chunk
	}
	n := copy(p, r.pending)
	r.pending = r.pending[n:]
	return n, nil
}

// Close cancels the stream. It is idempotent and always returns nil.
func (r *downloadReader) Close() error {
	r.closed.Store(true)
	r.cancel()
	return nil
}

// receive reads stream to its end, handing each chunk to absorb.
func receive(ctx context.Context, stream grpc.ServerStreamingClient[pb.DownloadResponse], absorb func([]byte) error) error {
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return streamStatusError(ctx, downloadStreamOperation, err, stream.Trailer())
		}
		if err := absorb(msg.Chunk); err != nil {
			return err
		}
	}
}

// DownloadFile downloads a complete file into memory.
//
// No checksum is computed or checked: a file corrupted or truncated in
// storage is returned with its bad bytes and no error. Use
// [Client.DownloadFileVerified] when the bytes must be checked against the
// metadata the server recorded, or [Client.DownloadFileVerifiedTo] when
// they also must not be buffered.
//
// Nothing bounds what this allocates: the buffer grows for as long as the
// server keeps sending, no size is asked for first, and [WithMaxFileBytes]
// gates uploads only. On a file whose size you do not control, prefer one of
// the three bounded alternatives: [Client.DownloadFileVerified] (stops as
// soon as the bytes exceed the reported size), [Client.DownloadFileVerifiedTo]
// (one chunk at a time) or [Client.DownloadFileStream].
//
// The opening call is refreshed and replayed as for
// [Client.DownloadFileStream]; no request timeout applies.
func (c *Client) DownloadFile(ctx context.Context, tenantID, bucket, fileName string) ([]byte, error) {
	stream, cancel, err := c.openDownload(ctx, tenantID, bucket, fileName)
	if err != nil {
		return nil, err
	}
	defer cancel()
	var out []byte
	if err := receive(ctx, stream, func(b []byte) error { out = append(out, b...); return nil }); err != nil {
		return nil, err
	}
	if out == nil {
		out = []byte{}
	}
	return out, nil
}

// DownloadFileVerified downloads a complete file into memory and checks it
// against the metadata the server recorded for it.
//
// It calls [Client.StatFile] first, streams the download while hashing every
// chunk with SHA-256, and returns the bytes only after checking the byte
// count against [FileMetadata.SizeBytes] and then the digest against
// [FileMetadata.Checksum]. A file whose stored bytes were corrupted or
// truncated fails here instead of being returned as if nothing were wrong.
//
// # What this proves, and what it does not
//
// The server never verified the uploader's checksum: it checks that the
// value is 32 bytes long and stores it, and never hashes the bytes it
// received. So a match proves the bytes received are the bytes the uploader
// declared. It catches storage corruption, a truncated transfer and a
// partially overwritten file; it does not catch an uploader that sent a
// checksum which never matched its own payload. End-to-end integrity against
// a source you do not control needs a digest carried out of band.
//
// Nothing is checked atomically with the download either: the Stat and the
// download are two calls, so a file replaced between them reads as a
// mismatch rather than as the new version. Replacement is atomic on the
// server, so a mismatch is the worst case, never a mixed file.
//
// # Errors
//
// [KindSizeMismatch] when the byte count disagrees (checked first, and as
// soon as the stream overshoots, so a server sending more than it declared
// is cut off rather than buffered), then [KindChecksumMismatch] when the
// digest disagrees, including when the stored checksum is not a 32-byte
// digest at all. Otherwise whatever [Client.StatFile] and
// [Client.DownloadFileStream] return: NOT_FOUND for an unknown file, and so
// on.
//
// The buffer is pre-allocated from the reported size, capped at 64 MiB, so a
// server reporting an absurd size cannot make the client reserve gigabytes
// up front. [Client.DownloadFileVerifiedTo] removes the buffer altogether.
// The request timeout covers the Stat call but not the download stream.
func (c *Client) DownloadFileVerified(ctx context.Context, tenantID, bucket, fileName string) ([]byte, error) {
	md, err := c.StatFile(ctx, tenantID, bucket, fileName)
	if err != nil {
		return nil, err
	}
	c.logger.Debug("downloading file with verification", "tenant_id", tenantID, "bucket", bucket, "file_id", fileName, "size_bytes", md.SizeBytes)
	buf := bytes.NewBuffer(make([]byte, 0, preallocatedDownloadCapacity(md.SizeBytes)))
	if _, err := c.downloadVerifiedInto(ctx, tenantID, bucket, fileName, md, buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// DownloadFileVerifiedTo downloads a file straight into w, checking it
// against the metadata the server recorded for it, without buffering it,
// and returns the number of bytes written (on success, necessarily
// [FileMetadata.SizeBytes]).
//
// The checks are those of [Client.DownloadFileVerified]: the same Stat first,
// the same SHA-256 fed chunk by chunk, the size and then the digest. Each
// chunk is hashed and written as it arrives, so a 5 GiB file costs one chunk
// of memory.
//
// # A failed verification has already written bytes
//
// Verification can only fail at the end, because a file's digest is not
// known until its last byte has arrived. So when this returns
// [KindSizeMismatch] or [KindChecksumMismatch], w has already received most
// or all of the file, and discarding it is the caller's job. Write to a
// temporary file and rename it once this returns nil; writing to the final
// path directly lets a failure overwrite good data with bad.
//
// # What this proves, and what it does not
//
// Exactly what [Client.DownloadFileVerified] proves: a match shows the bytes
// received are the bytes the uploader declared, since the server never
// checked the declared checksum. It catches storage corruption, a truncated
// transfer and a partially overwritten file, not an uploader whose digest
// never matched its payload, and a file replaced between the Stat and the
// download reads as a mismatch.
//
// # Errors
//
// A [KindIO] error with Message "writing the downloaded file", wrapping w's
// error, when w refuses a chunk (a short write without an error counts as
// [io.ErrShortWrite]); nothing further is read. Then [KindSizeMismatch] and
// [KindChecksumMismatch] as for [Client.DownloadFileVerified]: the size
// first, including as soon as the stream overshoots it (that chunk is not
// written). Otherwise whatever [Client.StatFile] and
// [Client.DownloadFileStream] return.
//
// The opening call is refreshed and replayed as for every download. The
// request timeout covers the Stat call but not the download; bound the
// transfer with ctx.
func (c *Client) DownloadFileVerifiedTo(ctx context.Context, tenantID, bucket, fileName string, w io.Writer) (uint64, error) {
	md, err := c.StatFile(ctx, tenantID, bucket, fileName)
	if err != nil {
		return 0, err
	}
	c.logger.Debug("downloading file with verification into a caller-supplied writer", "tenant_id", tenantID, "bucket", bucket, "file_id", fileName, "size_bytes", md.SizeBytes)
	return c.downloadVerifiedInto(ctx, tenantID, bucket, fileName, md, w)
}

// downloadVerifiedInto streams one download into w, verifying it against md,
// which is never re-read: verifying against metadata the download did not
// start from would be wrong.
func (c *Client) downloadVerifiedInto(ctx context.Context, tenantID, bucket, fileName string, md *FileMetadata, w io.Writer) (uint64, error) {
	v := newVerifiedDownload(md.SizeBytes)
	stream, cancel, err := c.openDownload(ctx, tenantID, bucket, fileName)
	if err != nil {
		return 0, err
	}
	defer cancel()
	if err := receive(ctx, stream, func(b []byte) error { return v.absorb(w, b) }); err != nil {
		return 0, err
	}
	return v.finish(md.Checksum)
}

// preallocatedDownloadCapacity is the buffer a verified download reserves
// for a file reported as size bytes: that size, capped.
func preallocatedDownloadCapacity(size uint64) int {
	return int(min(size, maxPreallocatedDownloadBytes))
}

// verifiedDownload is the running state of a verified download, and every
// rule the two verified downloads apply: hash every chunk, stop on an
// overshoot, check the size before the digest.
type verifiedDownload struct {
	expected uint64
	hasher   hash.Hash
	written  uint64
}

func newVerifiedDownload(expected uint64) *verifiedDownload {
	return &verifiedDownload{expected: expected, hasher: sha256.New()}
}

// record hashes and counts chunk, failing the moment the total overshoots
// the expected size, so a server that sends more than it promised is not
// drained only to be rejected afterwards. The count includes the chunk that
// overshot.
func (v *verifiedDownload) record(chunk []byte) error {
	v.hasher.Write(chunk)
	v.written += uint64(len(chunk))
	if v.written > v.expected {
		return sizeMismatch(v.expected, v.written)
	}
	return nil
}

// absorb records chunk, then writes it to w: in that order, so a chunk that
// overshoots is never written.
func (v *verifiedDownload) absorb(w io.Writer, chunk []byte) error {
	if err := v.record(chunk); err != nil {
		return err
	}
	n, err := w.Write(chunk)
	if err == nil && n < len(chunk) {
		err = io.ErrShortWrite
	}
	if err != nil {
		return ioError(downloadWriteContext, err)
	}
	return nil
}

// finish checks the finished download and reports how many bytes it
// carried: the size first, since a truncated stream fails both checks and
// the count is the more actionable report, then the digest as raw bytes.
func (v *verifiedDownload) finish(expectedChecksum []byte) (uint64, error) {
	if v.written != v.expected {
		return 0, sizeMismatch(v.expected, v.written)
	}
	sum := v.hasher.Sum(nil)
	if !bytes.Equal(sum, expectedChecksum) {
		return 0, checksumMismatch(bytes.Clone(expectedChecksum), sum)
	}
	return v.written, nil
}

// StatFile returns the metadata of one stored file: its size, its recorded
// MIME type and checksum, and when it was first and last written.
//
// It reads the published version, so an upload still in flight is
// NOT_FOUND here until its stream has been received and validated in full.
// It is also the way to find out whether a file exists at all, since
// [Client.DeleteFile] is idempotent and cannot tell you. Nothing in the
// response is validated: a timestamp fails only when asked to parse (see
// [FileTimestamp]), and the checksum is compared only by the verified
// downloads.
func (c *Client) StatFile(ctx context.Context, tenantID, bucket, fileName string) (*FileMetadata, error) {
	c.logger.Debug("reading file metadata", "tenant_id", tenantID, "bucket", bucket, "file_id", fileName)
	resp, err := unary(c, ctx, "failed to stat file", &pb.StatRequest{TenantId: tenantID, Bucket: bucket, FileId: fileName}, c.files.Stat)
	if err != nil {
		return nil, err
	}
	return fileMetadataFrom(resp), nil
}

// ListBuckets returns one page of the names of the tenant's buckets that
// hold at least one file. A nil limit selects the default page size of 20;
// an empty cursor asks for the first page. No total is returned: the server
// keeps no bucket counter, so a caller that wants one pages to the end.
func (c *Client) ListBuckets(ctx context.Context, tenantID string, limit *uint32, cursor string) (*Page[string], error) {
	c.logger.Debug("listing buckets", "tenant_id", tenantID, "limit", effectiveLimit(limit), "cursor", cursor)
	page, err := pageRequest(limit, cursor)
	if err != nil {
		return nil, err
	}
	resp, err := unary(c, ctx, "failed to list buckets", &pb.ListBucketsRequest{TenantId: tenantID, Page: page}, c.files.ListBuckets)
	if err != nil {
		return nil, err
	}
	return &Page[string]{Items: resp.Buckets, NextCursor: nextCursor(resp.Page)}, nil
}

// ListFiles returns one page of the file ids published in one bucket. A nil
// limit selects the default page size of 20; an empty cursor asks for the
// first page. An unknown bucket is an empty page, and an upload still in
// flight is not listed. No total is returned.
func (c *Client) ListFiles(ctx context.Context, tenantID, bucket string, limit *uint32, cursor string) (*Page[string], error) {
	c.logger.Debug("listing files", "tenant_id", tenantID, "bucket", bucket, "limit", effectiveLimit(limit), "cursor", cursor)
	page, err := pageRequest(limit, cursor)
	if err != nil {
		return nil, err
	}
	resp, err := unary(c, ctx, "failed to list files", &pb.ListFilesRequest{TenantId: tenantID, Bucket: bucket, Page: page}, c.files.ListFiles)
	if err != nil {
		return nil, err
	}
	return &Page[string]{Items: resp.FileIds, NextCursor: nextCursor(resp.Page)}, nil
}

// DeleteFile deletes one stored file.
//
// It is idempotent: deleting a file that does not exist succeeds and
// touches nothing; call [Client.StatFile] first to know whether it was
// there. Only the published version is removed; an upload in flight is
// never erased. When opts.RequestID is empty the key "delete_file:<uuid>"
// is generated.
func (c *Client) DeleteFile(ctx context.Context, tenantID, bucket, fileName string, opts WriteOptions) error {
	c.logger.Debug("deleting file", "tenant_id", tenantID, "bucket", bucket, "file_id", fileName)
	req := &pb.DeleteRequest{TenantId: tenantID, Bucket: bucket, FileId: fileName, RequestId: requestKey(opts.RequestID, "delete_file:")}
	_, err := unary(c, ctx, "failed to delete file", req, c.files.Delete)
	return err
}

// streamStatusError is [statusError] for a streaming call, which also wraps
// ctx's error when ctx has ended and the status is the CANCELLED or
// DEADLINE_EXCEEDED that ending produced, so errors.Is(err,
// context.Canceled) holds for a transfer the caller cancelled.
func streamStatusError(ctx context.Context, op string, err error, trailer metadata.MD) error {
	return withContextCause(ctx, statusError(op, err, trailer))
}

// withContextCause adds ctx's error to a [KindStatus] error as described on
// [streamStatusError]; any other error is returned unchanged.
func withContextCause(ctx context.Context, err error) error {
	cause := context.Cause(ctx)
	var e *Error
	if cause == nil || !errors.As(err, &e) || e.Kind != KindStatus || errors.Is(e.Err, cause) {
		return err
	}
	if code, _ := e.Code(); code != codes.Canceled && code != codes.DeadlineExceeded {
		return err
	}
	e.Err = &contextStatus{status: e.Err, cause: cause}
	return err
}

// contextStatus is a gRPC status error that also wraps the context error
// that caused it.
type contextStatus struct {
	status error
	cause  error
}

func (s *contextStatus) Error() string              { return s.status.Error() }
func (s *contextStatus) GRPCStatus() *status.Status { return status.Convert(s.status) }
func (s *contextStatus) Unwrap() []error            { return []error{s.status, s.cause} }
