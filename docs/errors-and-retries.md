# Errors and retries

Every failure a client method returns is a `*rociadb.Error`, with two
exceptions. `Retry` returns the operation's own error, or, when the context
ends while it waits between attempts, an error wrapping both the context
error and the last failure. The `io.ReadCloser` that `DownloadFileStream`
returns follows `io.Reader`: `Read` returns `io.EOF` at the end of the file
and an error wrapping `fs.ErrClosed` after `Close`; any other `Read` failure
is a `*rociadb.Error`. Reach it with
`errors.As` and switch on its `Kind`, or use the `Is*` predicates, which do
the `errors.As` for you. `Unwrap` returns the cause, so `errors.Is` sees
through it to a wrapped `context.Canceled`, an `io.ErrNoProgress` or an
`*auth.TokenError`.

<!-- example: ExampleError -->
```go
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
```

## The kinds

| Kind | Raised when |
| ---- | ----------- |
| `KindStatus` | a call returned a non-OK gRPC status; `Op` names the operation and `Err` is the status error, so nothing is lost compared with calling the generated client |
| `KindConfig` | the client is misconfigured, detected by `New` or `NewWithConn` **before** anything is dialed |
| `KindConnection` | `New` could not connect against a usable configuration — a DNS failure, a refused connection, no ready connection within the connect timeout, a TLS handshake — or a call was made after `Close` |
| `KindAuth` | obtaining or refreshing a token failed; the cause is an `*auth.TokenError` |
| `KindEncode` | a value could not be encoded to JSON before being sent |
| `KindDecode` | a value received could not be decoded into the target given — for a page of documents the cause leads with `item <index>: `, naming the position — or, with `Message` `"file timestamp"`, a `FileTimestamp` asked to parse a format it does not read |
| `KindIO` | an I/O handle **you** handed over failed: the `io.Reader` of `UploadFileChunked`, the sequence of `UploadFileStream`, or the `io.Writer` of `DownloadFileVerifiedTo` |
| `KindValidation` | a client-side rule on one call's arguments was broken, before any network call |
| `KindChecksumMismatch` | a verified download's SHA-256 digest disagrees with the stored checksum (`ExpectedChecksum`, `ActualChecksum`) |
| `KindSizeMismatch` | a verified download's byte count disagrees with the stored size (`ExpectedSize`, `ActualSize`) |

`Error()` folds the cause into the text, so a logged error already tells a DNS
failure from a TLS mismatch from a refused connection.

`KindDecode` is the one kind a *successful* call can still hand you later:
`StatFile` never parses the timestamps it returns, so `FileTimestamp.Time` (or
`UnixNanos`) is what reports a format it cannot read — and
`FileTimestamp.String` still has the raw text. See
[files](files.md#what-filetimestamp-assumes-and-what-it-does-when-it-is-wrong).

### `KindConfig`, `KindConnection` and `KindValidation`

Three kinds carry no gRPC status because nothing reached the server, and the
boundary between them is the one worth knowing. A `KindConfig` error is fixed
by changing how the client is built, a `KindConnection` error by fixing the
network or the server, a `KindValidation` error by changing the arguments of
one call.

| Failure | Kind |
| ------- | ---- |
| a host without an `http` or `https` scheme, or with a path, query string, fragment or user information; a port out of range | `KindConfig` |
| `AUTH_TOKEN_URL`, `AUTH_CLIENT_ID` or `AUTH_CLIENT_SECRET` not set | `KindConfig` |
| a zero or negative connect or request timeout, a zero `WithMaxFileBytes`, a negative `WithMaxDecodingMessageSize` | `KindConfig` |
| a failed dial, a DNS failure, a refused connection, no ready connection in time | `KindConnection` |
| a call after `Close` | `KindConnection` |
| a file over `WithMaxFileBytes`, a zero page limit, an `UploadFileChunked` source whose length disagrees with the declared size | `KindValidation` |

A transport failure on a client that has been built is *not* a
`KindConnection`: the gRPC runtime reports it as a status, so it is a
`KindStatus` with code `UNAVAILABLE`.

### `KindIO`

A fourth kind carries no status, for a third reason: the failure is in an I/O
handle **you** handed over. `Message` says which:

- `"reading the upload source"` — the `io.Reader` given to
  `UploadFileChunked` failed partway through (or kept returning `(0, nil)`,
  reported as `io.ErrNoProgress`). Nothing further is read and nothing is
  stored. **One exception, and it is a success:** a source that fails right
  after its last declared byte has already had every byte read, so the upload
  completes and the failure is logged as a warning instead — except for a
  declared size of zero, where a failing source is always reported. See
  [files](files.md#uploadfilechunked--a-source-you-cannot-buffer).
- `"the upload request stream"` — the sequence given to `UploadFileStream`
  yielded an error; the stream is aborted and nothing is stored.
- `"writing the downloaded file"` — the `io.Writer` given to
  `DownloadFileVerifiedTo` refused a chunk (a short write counts as
  `io.ErrShortWrite`). What was already written is yours to clean up.

### `KindChecksumMismatch` and `KindSizeMismatch`

These two are different again: the call *succeeded* and the data it returned
is wrong. Only the two verified downloads raise them —
`DownloadFileVerified` and `DownloadFileVerifiedTo`, the only calls that check
what they downloaded. The size is checked first, because a truncated transfer
fails both checks and the byte count is the more actionable report. The
digests are carried as raw bytes; `Error()` renders them in hex. See
[files](files.md#the-verified-downloads-and-what-they-actually-prove) for what
a match does and does not prove.

## Reading a status

For a `KindStatus` error:

- `Code()` returns the `codes.Code` and `true`; for every other kind it
  returns `codes.OK` and `false`.
- `Status()` returns the `*status.Status`, for anything the others do not
  cover; nil for every other kind.
- `Reason()` returns the `reason` trailing metadata the server attaches to
  every error, or `""`.

For most errors the reason is the snake_case name of the code returned with
it — `invalid_argument`, `not_found`, `already_exists`, `permission_denied`,
`unauthenticated`, `internal` — so branching on `Reason()` partitions them no
differently than branching on `Code()`. `ABORTED` carries `"conflict"` rather
than `"aborted"`; the naming carries no extra meaning.

Three codes are different: the code says what kind of refusal it is, and only
the reason says why — which decides what to do next.

| Code | Reason | What happened | Replay? |
| ---- | ------ | ------------- | ------- |
| `FAILED_PRECONDITION` | `tenant_purging` | the operator is erasing this tenant; any call naming it is refused, reads included | **no** — nothing it held will be served again; once the purge ends, the tenant starts over empty on its next write |
| `FAILED_PRECONDITION` | `installation_purging`, `installation_purged` | the whole installation is being decommissioned | **no**, not here and not on another node of the same installation |
| `RESOURCE_EXHAUSTED` | `storage_quota_exceeded` | the write would take the installation past `limits.max_storage_bytes`; the message gives usage and quota in bytes | **not as is** — reads, deletes and writes that do not grow still pass, so free space first |
| `RESOURCE_EXHAUSTED` | `disk_full` | a storage node is under its disk reserve and refuses every write, deletes included; reads pass | **not as is** — an operator has to add space |
| `UNAVAILABLE` | `write_timeout` | a storage write did not finish within `purge.write_timeout_ms` (10 s by default) | **yes**, spaced, with the **same request ID**: the write may have landed |
| `UNAVAILABLE` | `storage_unavailable` | the storage cluster did not answer, after up to about thirty seconds | **yes**, spaced, with the **same request ID**: the write may have landed |
| `UNAVAILABLE` | `purge_marks_stale` | this node has not been able to re-read the purge marks for too long and serves nothing until it does | **yes**, spaced, here or on another node |

There is no predicate for these three codes: compare `Code()` with
`codes.FailedPrecondition`, `codes.ResourceExhausted` or `codes.Unavailable`
(from `google.golang.org/grpc/codes`) and read `Reason()`. An `UNAVAILABLE`
the client raised itself, because it could not reach a server at all, carries
no reason.

<!-- example: ExampleError_Reason -->
```go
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
```

`DEADLINE_EXCEEDED` is the one code the client produces without the server
saying anything: it is what [`WithRequestTimeout`](transport.md#request-timeout)
expiring looks like, and its `Reason()` is therefore `""`. Anything branching
on `Reason()` has to allow for that, which is one more reason to prefer
`Code()` for control flow. When it is the caller's own context that ended, the
error also wraps the context's error, so `errors.Is(err, context.Canceled)` or
`errors.Is(err, context.DeadlineExceeded)` holds; the client's own request
timeout does not wrap one, since the caller's context has not ended.

## Predicates

| Predicate | Code | What it means here |
| --------- | ---- | ------------------ |
| `IsUnauthenticated` | `UNAUTHENTICATED` | on every call except `UploadFileChunked` and `UploadFileStream`, a *refreshed* credential was rejected too — see [authentication](authentication.md) |
| `IsPermissionDenied` | `PERMISSION_DENIED` | a valid token without the scope — a write with a read-only token, or any call at all with an admin-scoped token: final, a refresh will not help |
| `IsNotFound` | `NOT_FOUND` | every single-item read can return it, and so can `AddEdge` when an endpoint node is missing. Listings return an empty page instead, and the deletes are idempotent, so neither reports it |
| `IsInvalidArgument` | `INVALID_ARGUMENT` | a rule only the server knows; retrying changes nothing |
| `IsAlreadyExists` | `ALREADY_EXISTS` | only `AddEdge` and `AddEdges`, from the `(from, label, to)` uniqueness rule |
| `IsAborted` | `ABORTED` | a transient storage conflict the caller is expected to replay — below |

## `ABORTED`: the code every caller must replay

`ABORTED` is the one status in this API a caller must retry automatically, not
merely may. It reports a transient storage conflict, never a terminal refusal:
the identical request would very likely succeed moments later.

**It is not limited to writes.** A write conflict is only one of its causes; a
lock held by a concurrent transaction and a storage region error are the
others, and both can surface on *any* call, reads included: `GetDocument`,
`ListDocuments`, `QueryDocuments`, `SearchDocuments`, `ListCollections` and
`DownloadFile` can all return it. A retry policy that wraps only writes will
be caught out by one on a plain read.

`PutDocument` and `DeleteDocument` absorb transient conflicts with up to **5
server-side retries** before surfacing `ABORTED`. Every other write and every
read has no such cushion. What the caller has to do is the same either way.

**"Transient" does not mean "nothing was written."** A document write, its
index entries, its collection counter and its idempotency marker commit in one
transaction, so a conflict on that transaction leaves nothing behind. But
confirming the marker is a separate step *after* that commit, so an `ABORTED`
raised there arrives on a document that is already written. Retrying is
harmless: the replay, with the same request ID, is recognised as a duplicate
of an applied write and answered OK without writing again. It does mean
`ABORTED` must never be read as proof that a write did not happen.

A genuinely concurrent duplicate — a second call sharing a request ID with one
still in flight — also gets `ABORTED`, because the original has not finished
and the server cannot claim success on its behalf. Replaying afterwards with
the same request ID finds the finished write and returns OK. The same holds if
the in-flight call was interrupted (a dropped connection, an expired deadline,
a server dying between the write and the marker): the reservation holds for
`gc.request_lease_secs` (**300 seconds by default**), every replay before it
expires gets `ABORTED`, and the first one after it re-executes the write.
Nothing is lost or corrupted either way.

Space retries out under sustained contention rather than looping tightly:
several minutes of `ABORTED` on a call whose deadline has already expired
client-side is expected there, not a sign of an outage.

## `RetryPolicy` and `Retry`

`RetryPolicy` describes how long to wait between attempts, and the package
function `rociadb.Retry(ctx, policy, op)` runs an operation under it. Start
from `DefaultRetryPolicy()`, or set the fields yourself:

<!-- example: ExampleRetryPolicy -->
```go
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
```

**Schedule.** Retry *n* (zero-based, so retry *n* is attempt *n + 1*) waits a
random duration drawn uniformly from `[0, min(BaseDelay * 2^n, MaxDelay)]`:
exponential backoff with *full jitter*. Full jitter rather than a fixed delay
because the callers that see `ABORTED` are usually contending with each other,
and identical backoffs would collide again on the next attempt. With the
defaults the ceilings are 100 ms, 200 ms, 400 ms, and so on up to 2 s, and the
actual waits are uniform below each.

| Field | Default | Notes |
| ----- | ------- | ----- |
| `MaxAttempts` | 3 | the first attempt included, so at most two retries; `1` disables retrying, `0` is read as `1` |
| `BaseDelay` | 100 ms | zero retries with no wait at all |
| `MaxDelay` | 2 s | applied last, so a value below `BaseDelay` wins |
| `RetryUnavailable` | `false` | also retry `UNAVAILABLE` |

The zero `RetryPolicy` is usable but retries nothing: it makes one attempt.

**What is retried.** `ABORTED` always. `UNAVAILABLE` only with
`RetryUnavailable` set. That code has two sources: the client could not reach
a working server at all, or the server reached its storage too slowly or not
at all (`write_timeout`, `storage_unavailable`, `purge_marks_stale`,
[above](#reading-a-status)). Retrying it is safe for a read, and for a write
**that carries a caller-supplied request ID**; it is off by default because
for a write with a generated key a retry is a second, distinct write as far as
the server is concerned, and the original may well have been applied. Under
`storage_unavailable` the server has already waited up to about thirty seconds
before answering, so give such a policy a `MaxDelay` measured in seconds.
Nothing else is ever retried: replaying an `INVALID_ARGUMENT` or a `NOT_FOUND`
would only turn one clear failure into several slow ones, a
`FAILED_PRECONDITION` or a `RESOURCE_EXHAUSTED` would be refused the same way
until an operator acts, and `UNAUTHENTICATED` is already refreshed and
replayed inside the client.

**Reuse one request ID across every attempt.** Because `ABORTED` never proves
nothing was written, a retried write must carry the *same* key as the attempt
that failed. Build it once, outside `op`, and pass it in through the call's
options — `WriteOptions`, `DocumentWriteOptions`, `FileUploadOptions`,
`FileStreamUploadOptions`, `NodeInput` or `EdgeInput`. An `op` that leaves the
request ID empty gets a *fresh* generated key on every attempt, which is
exactly the case the server cannot deduplicate. Reads need no such care.

**Errors.** `Retry` never invents a "retries exhausted" error: the first error
the policy does not retry is returned as it is, and so is the last one once
`MaxAttempts` is spent, so `Code()` and `Reason()` still describe what the
server said. When `ctx` ends during a wait, `Retry` stops and returns an error
wrapping both the context's error and the last failure, so
`errors.Is(err, context.Canceled)` and `IsAborted(err)` both hold. `op`
receives `ctx` and must build the whole call on every attempt.
