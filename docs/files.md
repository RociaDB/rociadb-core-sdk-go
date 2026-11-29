# Files

Files live under a `(tenantID, bucket)` pair and are addressed by a file id.
Uploads and downloads are the only streaming RPCs in the API; everything else
about files — `StatFile`, `ListBuckets`, `ListFiles`, `DeleteFile` — is an
ordinary unary call.

## The upload wire contract

Worth understanding even if you never call `UploadFileStream`, because it is
what the other two uploads implement for you.

- **Chunk size is the client's choice, capped at 1 MiB.** The server stores
  each chunk at its position in the stream and, on download, reads chunks back
  until it has `size_bytes` in total, assuming no particular chunk size. A
  message whose chunk is larger than 1 MiB (1,048,576 bytes) is rejected with
  `INVALID_ARGUMENT`; anything at or under the cap is fine.
- **The client always sends 1 MiB chunks** (the last one possibly shorter),
  because 1 MiB is the largest allowed and therefore the fewest messages. That
  is why no option sets a chunk size.
- **The first message carries the metadata**: tenant id, bucket, file id,
  `size_bytes` (the exact total), `content_type`, `checksum`, `request_id`, and
  — only when restoring a file's dates — `created_at` and `updated_at`. Later
  messages are read for their chunk only.
- **`created_at` and `updated_at` stay empty for a new file**, and the server
  stamps the commit time. Set `Timestamps` on the upload options only to give
  a file back an age it had elsewhere — a restore, a copy between
  installations. Both are sent together, in RFC 3339; the server stores them
  as written and `StatFile` returns them unchanged. One without the other, or a
  `CreatedAt` later than `UpdatedAt`, is rejected with `INVALID_ARGUMENT`
  before any chunk is written. A server older than rocia-db 1.0.0 ignores both.
- **`checksum` must be exactly 32 raw bytes**, a SHA-256 digest; any other
  length, empty included, is `INVALID_ARGUMENT`. The options type it as
  `[32]byte`, so the length is the compiler's business. **The server never
  verifies that the digest matches the bytes** — only that it is 32 bytes long.
- **The chunks must add up to `size_bytes` exactly**, or the server rejects
  the upload at the end of the stream with `INVALID_ARGUMENT`. That is what
  makes the stored size something the server checked rather than a claim.
- **Re-uploading an existing file id replaces it**, with no error for the
  duplicate. The replacement is atomic: a download that started before the
  commit serves the old version in full, one that starts after serves the new
  one, and there is never a mixed file.
- **Files over the server's `limits.max_file_bytes` (5 GiB by default) are
  rejected.** `UploadFile` and `UploadFileChunked` check the client's own
  ceiling first — see [below](#the-client-side-size-ceiling).
- **An empty file is valid**: one message, metadata only, with an empty chunk.
- **A file becomes visible only once the whole stream has been received and
  validated.** Until then it is absent from `ListFiles`, `StatFile` and the
  downloads. An interrupted stream leaves chunks that a background garbage
  collection reclaims; the partial file never appears anywhere.

`WithRequestTimeout` does **not** cover any of this: how long a transfer takes
is a property of the file's size and the link, not of one round trip. Bound an
upload or a download with the context you pass it.

## Tokens on a streaming call

A gRPC server validates the token **once, when it accepts the call**, so a
transfer that runs for an hour on a ten-minute token is not a problem. What is
a problem is a stream that *starts* on a token about to be rejected:

- **Every** streaming call — all three uploads and every download — refreshes
  the token before opening if less than five seconds of its lifetime is left.
  A refresh that fails there is logged as a warning, and the call goes ahead
  with the cached token.
- `UploadFile` and the call that opens a download additionally get the
  refresh-and-replay a unary call gets: an `UNAUTHENTICATED` answer triggers
  one refresh and one re-issue. `UploadFile` re-sends its bytes under the same
  request ID, so a replay landing on an upload already committed is absorbed.
- `UploadFileChunked` and `UploadFileStream` get the pre-flight refresh and
  nothing more, because their source cannot be read twice. Recover with
  `RefreshAuthToken` and a fresh source under the same request ID — see
  [authentication](authentication.md).

## The three uploads

| Method | Input | Does for you | Use when |
| ------ | ----- | ------------ | -------- |
| `UploadFile` | `[]byte` | chunking, the SHA-256 digest, the size ceiling, **and** one replay after `UNAUTHENTICATED` | the file fits in memory |
| `UploadFileChunked` | `io.Reader` plus its declared size and digest | re-chunking, the size ceiling, the byte count checked against the declared size, a failed read reported as `KindIO` | the file does not fit in memory but can be hashed ahead of time |
| `UploadFileStream` | `iter.Seq2[*UploadRequest, error]` | nothing at all | you need to build every message yourself |

All three are writes: when no request ID is given, the first two generate
`"upload_file:<uuid>"`, and `UploadFileStream` sends whatever its first message
carries.

### `UploadFile` — an in-memory buffer

<!-- example: ExampleClient_UploadFile -->
```go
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
```

With `FileUploadOptions.Checksum` left nil — the default — the SHA-256 digest
of the bytes is computed and sent for you. Set it only when the digest is
already known from elsewhere (a manifest, an earlier pass). `ContentType`
defaults to `"application/octet-stream"`; the server records it as given and
never inspects the bytes. The slice is not copied: do not modify it until
`UploadFile` returns.

### `UploadFileChunked` — a source you cannot buffer

Any `io.Reader` works — an `*os.File`, a socket, a decompressor — and its
reads may be any size: the bytes are re-sliced into 1 MiB messages, and never
more than one message's worth is held at a time.

<!-- example: ExampleClient_UploadFileChunked -->
```go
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
```

`SizeBytes` and `Checksum` are required because the metadata travels on the
very first message, before a byte has been read from the source: neither can
be derived on the fly the way `UploadFile` derives them from a complete
buffer. Hash the source ahead of time. The checksum is sent as declared and
not checked here: a wrong one
produces an upload that looks successful while recording a digest the stored
file does not satisfy. A [verified download](#the-verified-downloads-and-what-they-actually-prove)
is how you check it afterwards.

The byte count, on the other hand, is checked as the bytes go by, and the
message that would complete the upload is held back until it has been. When
the count disagrees, or the source fails, the stream is aborted rather than
closed, so the server never sees a complete upload and stores nothing:

- the source produces more than `SizeBytes`: a `KindValidation` error as soon
  as the excess is read, and the excess is never sent;
- the source ends short: a `KindValidation` error naming both counts;
- the source fails partway through: a `KindIO` error wrapping its error.

These take precedence over whatever status the server returns for the stream
that then ended early, because they say what actually went wrong. A source
that keeps returning `(0, nil)` is given up on with `io.ErrNoProgress` after
100 consecutive reads.

**"Partway through" is exact.** The source is read once past the declared
total, since that is how an over-long source is caught, so a source that fails
*immediately after* its last byte — a socket reset after the final frame — has
already had every declared byte read. That upload completes, the call returns
the server's verdict, and the read failure is logged as a warning rather than
reported, since the file stored is complete and correct. The exception is a
`SizeBytes` of zero, where nothing was read at all: a failing source is then
always reported, because publishing an empty file would replace whatever is
stored under that id.

A `Read` that blocks forever blocks the upload: the context does not
interrupt the source itself.

### `UploadFileStream` — the raw escape hatch

No re-chunking, no size check, no checksum, no ceiling and no generated
request ID: the messages go out as they are, and the caller owns the wire
contract above.

<!-- example: ExampleClient_UploadFileStream -->
```go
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
```

`UploadRequest` is the generated protobuf message; build it with named fields,
since it gains a field whenever the server's contract does. An error yielded
by the sequence aborts the stream (the server stores nothing) and is returned
as a `KindIO` error wrapping it.

Getting the chunk *size* wrong fails fast with `INVALID_ARGUMENT`, but a
`checksum` that does not match the bytes still produces an upload that looks
successful. Prefer `UploadFileChunked` unless you specifically need to build
the messages yourself.

## The client-side size ceiling

`WithMaxFileBytes(n)` sets the largest file `UploadFile` and
`UploadFileChunked` will send. It defaults to **5 GiB**, the default of the
server setting it mirrors (`limits.max_file_bytes`), and zero is refused by
`New` with a `KindConfig` error.

<!-- example: ExampleWithMaxFileBytes -->
```go
ctx := context.Background()
// This deployment never stores anything over 256 MiB, so an oversized
// upload should fail here rather than after minutes on the wire.
client, err := rociadb.New(ctx, rociadb.WithMaxFileBytes(256<<20))
if err != nil {
	log.Fatal(err)
}
defer client.Close()
```

**It only mirrors the server's limit — the server has the final say**, and the
client cannot read its configuration:

- set it **below** the server's limit and an oversized upload fails at once,
  locally, with a `KindValidation` error naming both sizes;
- set it **above** and nothing is unlocked: the failure moves to the server,
  arriving as `INVALID_ARGUMENT` once enough of the stream has been sent;
- leave it alone and you get the server's *default*, which is right until
  somebody changes it there.

`UploadFileStream` is unaffected: it checks nothing by design.

## Downloads

<!-- example: ExampleClient_DownloadFileVerified -->
```go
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
```

`DownloadFile` collects the stream into one buffer and checks nothing. Nothing
bounds what it allocates either: the buffer grows for as long as the server
sends. On a file whose size you do not control, prefer one of the three
bounded alternatives below.

Verified but **not** buffered: `DownloadFileVerifiedTo` applies the same
checks while writing into any `io.Writer` — a file, a socket, a hash — and
returns the number of bytes written, so a 5 GiB file costs one chunk of
memory.

<!-- example: ExampleClient_DownloadFileVerifiedTo -->
```go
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
```

Raw, when you want the bytes as a stream: `DownloadFileStream` returns an
`io.ReadCloser` and checks nothing.

<!-- example: ExampleClient_DownloadFileStream -->
```go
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
```

A status that ends the stream after it opened is returned from `Read` as a
`KindStatus` error, not retried; when the context ends, `Read` returns a
`KindStatus` error that also wraps the context's error. Close the reader when
done with it, even after `io.EOF`; `Close` cancels the stream.

That is a real asymmetry with the upload side: every upload sends a SHA-256
digest with the file, and `FileMetadata.Checksum` exposes the one recorded,
but neither `DownloadFile` nor `DownloadFileStream` checks anything. The
transport catches corruption in transit, which says nothing about whether the
bytes stored on the server still match what was uploaded.

### The verified downloads, and what they actually prove

Both call `StatFile` first, stream the download while hashing every chunk with
SHA-256, and check the byte count against `FileMetadata.SizeBytes` and then
the digest against `FileMetadata.Checksum` before reporting success. A file
whose stored bytes were corrupted or truncated fails here instead of being
returned as if nothing were wrong. They differ in where the bytes go:

| Method | Destination | Returns | Memory |
| ------ | ----------- | ------- | ------ |
| `DownloadFileVerified` | a buffer it owns | `[]byte` | the whole file |
| `DownloadFileVerifiedTo` | an `io.Writer` you own | `uint64`, the bytes written | one chunk |

**But the server never verified the uploader's checksum.** It checks that the
value is 32 bytes long and stores it; it never hashes what it received. So a
match proves the bytes you received are the bytes the uploader *declared*: it
catches storage corruption, a truncated transfer and a partially overwritten
file, and it does **not** catch an uploader that sent a checksum which never
matched its own payload. End-to-end integrity against a source you do not
control needs a digest carried out of band.

Nothing is checked atomically with the download either: the Stat and the
download are two calls, so a file replaced between them reads as a mismatch
rather than as the new version. Replacement is atomic on the server, so a
mismatch is the worst case, never a mixed file.

Failures are `KindSizeMismatch` (checked first, and as soon as the stream
overshoots, so a server sending more than it declared is cut off rather than
buffered), then `KindChecksumMismatch` — including when the stored checksum is
not a 32-byte digest at all. `DownloadFileVerifiedTo` adds a `KindIO` error,
with `Message` `"writing the downloaded file"`, when your writer refuses a
chunk. Otherwise whatever `StatFile` and the download return: `NOT_FOUND` for
an unknown file, and so on. `WithRequestTimeout` covers the Stat call, not the
download.

`DownloadFileVerified` pre-allocates its buffer from the reported size,
**capped at 64 MiB**, so a server reporting an absurd size cannot make the
client reserve gigabytes before a byte has arrived.

#### A failed verification has already written bytes

This is what `DownloadFileVerifiedTo` asks of you in exchange for the memory
it saves. **Verification can only fail at the end**, because a digest is not
known until the last byte has arrived. So when it returns `KindSizeMismatch`
or `KindChecksumMismatch`, your writer has already received most or all of the
file, and **discarding it is your job**. Writing straight to the destination
path lets a failure overwrite good data with bad: download to a temporary name
and rename once it returns nil, as above. `DownloadFileVerified` has no such
hazard — it owns the buffer it throws away — which is reason enough to prefer
it whenever the file fits in memory.

## Metadata, listing and deletion

`StatFile` returns a `*FileMetadata`:

| Field | Type | What it is |
| ----- | ---- | ---------- |
| `SizeBytes` | `uint64` | the stored file's length, which the server checked against the chunks it received |
| `ContentType` | `string` | the MIME type the uploader declared, never checked against the bytes |
| `Checksum` | `[]byte` | the SHA-256 digest the uploader declared, 32 raw bytes, **never verified by the server** |
| `CreatedAt` | `FileTimestamp` | when this file id was first uploaded |
| `UpdatedAt` | `FileTimestamp` | when it was most recently uploaded — equal to `CreatedAt` until the file is replaced |

It describes the **published** version, so an upload still in flight is
`NOT_FOUND` here until its stream has been received in full. Since
`DeleteFile` is idempotent, `StatFile` is also how you learn whether a file
exists at all.

<!-- example: ExampleClient_StatFile -->
```go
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
```

### What `FileTimestamp` assumes, and what it does when it is wrong

The two timestamps are strings on the wire, and **nothing in the contract says
which format the server writes them in.** So `StatFile` does not bet on a
guess: a `FileTimestamp` keeps the server's own text and parses it only when
asked.

- `String` always works, whatever the server sent.
- `Time` and `UnixNanos` parse **RFC 3339**: `2026-09-19T14:03:07Z`,
  `2026-09-19 14:03:07.250+02:00`. A `T` in either case or a single space
  separates date and time, the fraction is optional and may have any number of
  digits (the first nine are kept, the rest truncated), and the offset is `Z`,
  `z` or `±hh:mm`. Every field is range-checked against the calendar. Anything
  else is rejected — a **missing offset included**, the likeliest departure a
  server makes.
- A rejection is a `KindDecode` error with `Message` `"file timestamp"`,
  quoting the value and saying what is wrong with it. The rest of the metadata
  is unaffected: the call itself succeeded, and the string is still there.

<!-- example: ExampleFileTimestamp_Time -->
```go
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
```

Two decisions worth stating: a **leap second** (`:60`) is rejected, because
Unix time has no separate instant to map it to; and an instant **before 1970**
is supported, as a `time.Time` and as a negative `UnixNanos`. `==` on two
`FileTimestamp` values compares their text, so compare instants with
`time.Time.Equal` or `UnixNanos`.

To restore a file's dates elsewhere, pass the parsed instants as
`FileTimestamps` on the upload options: `Time` keeps the server's offset, so
the dates round-trip.

### Listing and deletion

<!-- example: ExampleClient_ListFiles -->
```go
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
```

`ListBuckets` lists the names of buckets holding at least one file, and
`ListFiles` the file ids published in one bucket; an unknown bucket is an
empty page, and neither reports a total. `DeleteFile` is **idempotent**, like
`DeleteDocument` and `DeleteEdge`: deleting a file id that does not exist
succeeds and touches nothing, so call `StatFile` first when you need to know
whether the file was there. Only the published version is removed; an upload
in flight is never erased. When `WriteOptions.RequestID` is empty the
generated key is `"delete_file:<uuid>"`.
