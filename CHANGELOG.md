# Changelog

All notable changes to this module are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## 2.0.1 — 2026-11-30

### Fixed

- `NewWithConn` no longer shows part of a password in the client's label —
  `String()` and the debug line — when the `WithHost` label carries user
  information whose password contains an unencoded `?`, `#` or `/`. The label
  now drops everything up to the last `@` before it cuts the query and the
  fragment. `New` was not affected: it refuses a host with user information.

## 2.0.0 — 2026-11-30

The first release of the Go client, at the 2.0 feature set: every one of the
23 RPCs of the rocia-db 1.0.0 contract, behind one `*rociadb.Client`. The
module path is `github.com/RociaDB/rociadb-core-sdk-go/v2`, and it needs Go
1.26 or later.

### Added

- **The client.** `New` validates the configuration, dials, waits until the
  connection is ready and fetches the first token; `NewWithConn` builds a
  client on a `*grpc.ClientConn` the caller owns. Options: `WithHost`,
  `WithClientCredentials`, `WithoutAuth`, `WithConnectTimeout` (10 s by
  default), `WithRequestTimeout` (per attempt, unary calls only, no default),
  `WithTLSConfig`, `WithKeepAlive`, `WithMaxDecodingMessageSize`,
  `WithMaxFileBytes` (5 GiB by default) and `WithLogger`. A `*Client` is safe
  for concurrent use; `Close` stops the token refresh and closes the
  connection `New` opened.
- **Documents**: `PutDocument` (with an optional graph node binding through
  `DocumentWriteOptions.NodeBinding`), `GetDocument`, `DeleteDocument`,
  `ListDocuments`, `SearchDocuments`, `QueryDocuments` (`QueryFilter`,
  `QueryEq` / `QueryIn` / `QueryContains`, `QuerySort`, `SortAsc` /
  `SortDesc`) and `ListCollections`. The three document listings return a
  `DocumentPage` with `Items`, `IDs`, `NextCursor` and `TotalCount`, and
  `Decode` / `DecodeAll` helpers.
- **Graph**: `PutNode`, `PutNodes`, `GetNode`, `AddEdge`, `AddEdges`, `GetEdge`
  (returning an `Edge` that feeds straight back into `EdgeInput`),
  `DeleteEdge`, `NeighborsOut`, `NeighborsIn`, `ListGraphs` and `ListNodes`,
  plus the payload helpers `NeighborNodesOut` / `NeighborNodesIn` (one page)
  and `GetOutgoingNeighborNodes` / `GetIncomingNeighborNodes` (every page,
  unbounded). The batches keep at most 10 calls in flight and serialise items
  that share an id.
- **Files**: `UploadFile` (in memory, SHA-256 computed, replayed once after
  `UNAUTHENTICATED`), `UploadFileChunked` (from an `io.Reader`, re-chunked to
  1 MiB, byte count checked, never committing a stream it refuses),
  `UploadFileStream` (caller-built `iter.Seq2[*UploadRequest, error]`),
  `DownloadFile`, `DownloadFileStream` (an `io.ReadCloser`),
  `DownloadFileVerified` and `DownloadFileVerifiedTo` (size, then SHA-256,
  checked against `StatFile`), `StatFile` (a `FileMetadata` whose
  `FileTimestamp` dates parse RFC 3339 on demand), `DeleteFile`,
  `ListBuckets` and `ListFiles`. `FileTimestamps` restores a file's dates on
  upload.
- **Tenants**: `ListTenants`.
- **Pagination**: `Page[T]`, `Limit`, an explicit default page size of 20, and
  a zero limit refused locally.
- **Idempotency keys** on every write through `WriteOptions`,
  `DocumentWriteOptions`, `FileUploadOptions`, `FileStreamUploadOptions`,
  `NodeInput` and `EdgeInput`, generated as `"<operation>:<uuid>"` when none
  is given; a document write and its node binding share one key.
- **Authentication**: OAuth2 client credentials from the options or from
  `AUTH_TOKEN_URL`, `AUTH_CLIENT_ID` and `AUTH_CLIENT_SECRET`; a background
  refresh at two thirds of the token's lifetime, with jittered backoff after a
  failure; one refresh and replay of every unary call answered
  `UNAUTHENTICATED`; a pre-flight refresh before every streaming call;
  `RefreshAuthToken` and `InvalidateAuthToken`. The public `auth` package
  exposes `FetchToken`, `TokenManager`, `Credentials`, `TokenResponse` and
  `TokenError` for driving authentication directly.
- **Errors**: one `*Error` type with a `Kind` (`KindStatus`, `KindConfig`,
  `KindConnection`, `KindAuth`, `KindEncode`, `KindDecode`, `KindIO`,
  `KindValidation`, `KindChecksumMismatch`, `KindSizeMismatch`), the `Code`,
  `Status` and `Reason` accessors, and the predicates `IsUnauthenticated`,
  `IsPermissionDenied`, `IsNotFound`, `IsInvalidArgument`, `IsAlreadyExists`
  and `IsAborted`.
- **Retries**: `Retry`, `RetryPolicy` and `DefaultRetryPolicy`, replaying
  `ABORTED` (and optionally `UNAVAILABLE`) with exponential backoff and full
  jitter.
- **Logging** through `log/slog`, silent by default; nothing logged ever
  contains a token, the client secret, the client id, the token URL or a
  payload.
- **Documentation**: the README, eight guides under `docs/`, and compiled
  examples — every Go block in the Markdown is the body of an `Example`
  function, checked by `TestMarkdownExamples`.
