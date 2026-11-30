# Repository Guidelines

## Project Structure & Module Organization

This repository holds the Go client for RociaDB's gRPC services, module
`github.com/RociaDB/rociadb-core-sdk-go/v2`, package `rociadb`.

- The root package is the client. `client.go` holds `New`, `NewWithConn`,
  `Client` and the private call helpers every service shares; `options.go` the
  `With*` options and their validation; each service owns a file
  (`document.go`, `graph.go`, `file.go`, `tenant.go`), with `errors.go` for
  `Error` and its predicates, `retry.go` for `Retry`, `page.go`,
  `writeopts.go` and `ids.go` for pagination, write options and idempotency
  keys, `filetime.go` for `FileTimestamp`, `types.go` for the aliases of
  generated messages, and `doc.go` for the package documentation.
- `auth/` — the one public subpackage: OAuth2 client-credentials tokens
  (`FetchToken`, `TokenManager`).
- `internal/pb/` — the generated protobuf and gRPC code. Never edit it by
  hand; regenerate it.
- `internal/testharness/` — the in-process server and mock identity provider
  the tests run against.
- `proto/rocia/v1/rocia.proto` — the contract, a copy of the published one;
  `proto/CONTRACT` names its version. See *Protobuf* below.
- `docs/` — the guides the README links to.
- `scripts/generate.sh` regenerates `internal/pb` with pinned tools, and
  `scripts/check-proto.sh` checks `proto/` against the published contract.

## Build, Test, and Development Commands

- `gofmt -l .` must print nothing; `gofmt -w .` fixes it.
- `go vet ./...`
- `go run honnef.co/go/tools/cmd/staticcheck@v0.8.2 ./...`
- `go test -race ./...` runs the unit and integration tests, compiles every
  `Example`, and checks the Markdown code against them.
- `go run golang.org/x/vuln/cmd/govulncheck@v1.10.0 ./...`
- `scripts/generate.sh && git diff --exit-code internal/pb` — the generated
  code is what the pinned tools produce from the contract.
- `go mod tidy && git diff --exit-code go.mod go.sum` — the module files are
  tidy.
- `scripts/check-proto.sh` — `proto/rocia/v1/rocia.proto` is still the
  published contract for the version in `proto/CONTRACT` (it fetches it, so it
  needs network access).
- The word grep of the `foreign-names` job in `.github/workflows/ci.yml` must
  print nothing: no Go or Markdown file names another SDK or its language.
  Run it as written there (locally, add `--exclude-dir=.superpowers
  --exclude-dir=superpowers` for the untracked working notes).

Run all of them before submitting changes.

## Continuous integration

`.github/workflows/ci.yml` runs on every push to `main` and every pull request,
on GitHub-hosted `ubuntu-latest` runners with `contents: read` permissions;
a newer run cancels a superseded one. One job per command above:

- `fmt`, `vet`, `staticcheck` — formatting and static analysis.
- `test` — `go test -race ./...` on Go `1.26.x` (the floor in `go.mod`) and on
  `stable`.
- `govulncheck` — known vulnerabilities in the dependencies and the toolchain.
- `generated` — `scripts/generate.sh`, then `git diff --exit-code internal/pb`.
- `proto-contract` — `scripts/check-proto.sh`.
- `mod-tidy` — `go mod tidy`, then `git diff --exit-code go.mod go.sum`.
- `foreign-names` — the word grep above; it fails when it prints anything.

Keep the jobs on hosted runners: this repository accepts forks, and the tests
run repository code.

**Go 1.26 is the floor.** `go.mod` says `go 1.26.0` and has no `toolchain`
line. The floor is the oldest Go release still supported upstream; do not use
a standard-library API added after it. Dependency requirements are raised
when a security fix needs it: `govulncheck` must stay clean, and raising a
requirement may raise the floor. The only direct dependencies are
`google.golang.org/grpc` and `google.golang.org/protobuf`: no UUID, OAuth2,
assertion or mocking library.

**Code generation needs Go only.** `scripts/generate.sh` installs pinned
copies of `buf` (v1.50.0), `protoc-gen-go` (v1.36.10) and `protoc-gen-go-grpc`
(v1.5.1) into a temporary directory and runs `buf generate` with
`buf.gen.yaml`; there is no `protoc` to install. Building the module needs no
code generation at all, since `internal/pb` is committed.

## Coding Style & Naming Conventions

gofmt formatting and idiomatic Go naming. Every exported identifier has a doc
comment, struct fields and constants included. Write all code, comments and
documentation in English only. Do not edit generated output.

### API conventions

- **Exactly one method per server operation.** Optional per-call parameters
  travel in an options or input struct passed last (`WriteOptions`,
  `DocumentWriteOptions`, `FileUploadOptions`, `FileStreamUploadOptions`,
  `NodeInput`, `EdgeInput`), never in a sibling method. Their zero value means
  "the defaults", so a new field is additive.
- **Argument order**: `ctx` first, then `tenantID` on every tenant-scoped
  call, then the names of what is addressed, then the value, then the options.
  Pagination is positional and last: `limit *uint32` (nil for the default of
  20, `Limit(n)` otherwise) and `cursor string` (`""` for the first page). A
  zero limit is a `KindValidation` error. Listings return `*Page[T]` or
  `*DocumentPage`; an empty `NextCursor` ends a listing.
- **Client construction** uses functional options (`Option`), which only
  record what they are given; every rule is checked in `New` / `NewWithConn`
  and reported as a `KindConfig` error. When two options set the same thing,
  the later one wins.
- **Payloads are `encoding/json`.** Writes take `any`; reads that decode take
  an `out` pointer and refuse a nil or non-pointer one with `KindDecode`
  before sending anything. Generated messages are exposed only as type
  aliases (`CollectionInfo`, `Neighbor`, `UploadRequest`),
  always by pointer.
- **Idempotency keys**: when the caller gives none, every write generates one
  — `put_document:{collection}:<uuid>`, `delete_document:{collection}:<uuid>`,
  `put_node:<uuid>`, `add_edge:<uuid>`, `delete_edge:<uuid>`,
  `upload_file:<uuid>`, `delete_file:<uuid>` (a lowercase hyphenated v4
  UUID). A document write with a node binding reuses its key for the node
  write. `UploadFileStream` generates none.
- **Every unary RPC goes through the private `unary` helper in `client.go`.**
  It refuses a call after `Close`, applies the per-attempt request timeout,
  captures the trailing metadata (the server's `reason` travels there), maps
  a failure into a `KindStatus` `*Error` that also wraps the caller's context
  error when that context ended, and replays once after `UNAUTHENTICATED`
  through `refreshForReplay`, the one place that rule lives. Do not call a
  generated client directly from a new method. `serverStreaming` opens the
  `Download` stream with the same replay and no request timeout. The `Upload`
  RPC is opened from one place in `file.go`, because its request is a stream;
  `UploadFile` replays it by rebuilding that stream and consulting the same
  `refreshForReplay`. Every streaming call first runs `refreshBeforeStream`,
  a pre-flight `TokenManager.EnsureFresh` with a five-second margin whose
  failure is a warning, never an error.
- **Errors are `*Error`.** `Client` methods return `error` values that are
  always `*Error` (or nil). The exceptions are deliberate: `Retry` returns
  the operation's error, or a wrapper of the context error and the last
  failure when ctx ends while it waits; the download reader's `Read` returns
  `io.EOF` and an `fs.ErrClosed` wrapper, as an `io.Reader` must. For a new fallible case pick the right `Kind`, or
  add one, rather than returning a bare error — and keep the boundary between
  kinds: `KindConfig` for a configuration mistake, `KindConnection` for a
  failed dial or a closed client, `KindValidation` for a client-side rule on
  one call's arguments, `KindIO` for a handle the caller supplied.
- Only the client-side validations that exist are wanted: no "must not be
  empty" checks on required strings, which are the server's to make.
- No panics in public paths, and no unchecked conversions of sizes or counts.

### Logging policy

This is a library. It logs through the `*slog.Logger` given to `WithLogger`
and is silent otherwise. `Debug` says what is about to happen — one line per
RPC with its identifying fields (tenant, collection, graph or bucket, ids) —
and **nothing is ever logged at `Info` or `Error`**: the caller receives the
error and decides how to log it. `Warn` is reserved for exactly seven
conditions:

1. building a client `WithoutAuth` (`client.go`);
2. fetching a token over a non-`https` token URL, on every fetch
   (`auth/manager.go`);
3. a token response with no `expires_in`, when a 300-second lifetime is
   assumed (`auth/manager.go`);
4. a failed background token refresh (`auth/manager.go`);
5. a token refresh that failed after an `UNAUTHENTICATED` response, when the
   original error is returned (`client.go`);
6. a failed pre-flight token refresh before a streaming RPC, when the call
   goes ahead with the cached token (`client.go`);
7. an `UploadFileChunked` source that failed after every declared byte had
   already been *read* — sent or still buffered — when the upload completes
   anyway; a zero-byte upload is excluded, since publishing one would replace
   a stored file (`file.go`).

The last three share the rule worth keeping: an error the client ran into on
its own behalf and then decided to carry on without is a warning, because the
result the caller sees says nothing about it. The two token-URL and
`expires_in` warnings belong to `TokenManager`; the client does not repeat
them.

**Never log a secret.** No tokens, no client secret, no client id, no token
URL, and no document, node, edge or file payloads. Keep the redaction that
exists for this reason as it is: `auth.Credentials`, `auth.TokenResponse` and
`auth.TokenManager` format as redacted through `String`, `GoString` and
`LogValue`; `Client.String` reports only the host and whether auth is
enabled; `auth.TokenError` strips the URL that `net/http` puts in its errors;
and host validation errors never quote the host, which may carry user
information.

## Documentation

- **Every exported identifier has a doc comment.**
- Document the server's behaviour where a caller can trip over it: idempotent
  deletes, the `(from, label, to)` edge uniqueness rule, what `TotalCount`
  costs, what a verified download does and does not prove. State the
  limitation rather than implying a guarantee the server does not make.
- `README.md` stays short: what the module is, installation, a quick start,
  the conventions that apply everywhere, and links into `docs/`. Reference
  material belongs in a guide.
- **Every Go block in the Markdown is compiled.** Each one is preceded by an
  `<!-- example: ExampleName -->` line and must equal, up to gofmt, the body
  of that `Example` function in `example_test.go`; `TestMarkdownExamples` in
  `docs_test.go` enforces it, and fails on an untagged Go block or on any code
  block without a language (` ```bash `, ` ```text `). Change the example and
  the Markdown together. The examples talk to a server, so they have no
  `// Output:` comment: they are compiled, not run.
- Adding a guide means adding it to `markdownFiles` in `docs_test.go`.
- Examples use only the public API.

## Testing Guidelines

- **Unit tests** live next to the code in `package rociadb` (or `auth`). Keep
  them deterministic and independent of a live RociaDB or identity provider:
  pure helpers are factored out so their rules can be asserted without a
  socket. Token timing is driven through the injected clock in `auth`, not by
  sleeping.
- **Integration tests** (`package rociadb_test`: the `*_integration_test.go`
  files, `client_test.go` and `tenant_test.go`) run against
  `internal/testharness`: `NewServer`, an in-memory implementation of all
  four services, and `NewIdP`, a mock identity provider. Both listen on
  `127.0.0.1:0`, so the suite is loopback-only, parallel-safe and needs
  nothing installed. The harness scripts per-RPC failures (`FailNext`,
  `FailNextWithReason`), delays (`Delay`), parks calls until released
  (`Hold`), and records every request with the `authorization` header it
  carried (`Requests`, `CallCount`, `MaxInFlight`) — use those instead of
  adding a mocking dependency. **Prefer `Hold` to a sleep** whenever a test
  needs a call to be in flight at a known moment. The package documentation
  of `testharness` states the fidelity of the fake store and its limits: it
  proves things about the client, never about the real server.
- Run with `-race`; a test that is flaky under it is a bug.
- Cover success paths, invalid configuration, authentication behaviour,
  pagination, and encoding edge cases relevant to each change.

## Changelog

Every user-visible change gets an entry in `CHANGELOG.md`, under the
unreleased version's `Breaking` / `Added` / `Changed` / `Removed` / `Fixed`
heading. Say what changed and what a caller has to do about it; a breaking
rename or signature change belongs in a migration table, with the old spelling
on the left and its replacement on the right. Verify that every API name an
entry mentions exists before committing it.

## Commit & Pull Request Guidelines

Use concise, imperative commit subjects (for example, `Add query sort
support`) and keep commits narrowly scoped. Pull requests explain the
behaviour change, the motivation, the validation commands run and any
compatibility impact; include request and response examples for API changes
and note the effect of a regenerated `internal/pb`.

## Releasing

1. Pick the version by the RociaDB versioning policy,
   [`VERSIONING.md`](https://github.com/RociaDB/rociadb-sdks/blob/main/VERSIONING.md):
   `MAJOR.MINOR` is a feature set defined there and must be implemented
   exactly, and a `PATCH` release carries fixes only — never an addition or a
   change in behaviour.
2. A new major version changes the module path (`/v2`, `/v3`, …) in `go.mod`
   and in every import.
3. Replace `Unreleased` with the release date in that version's
   `CHANGELOG.md` heading.
4. Run every command above; they must all pass.
5. Merge to `main`, tag the merge commit `vX.Y.Z` (the first release is
   `v2.0.0`), and push the tag. The Go module proxy serves the tag; there is
   nothing else to publish.

## Protobuf

**Never edit `proto/rocia/v1/rocia.proto` here.** The server repository is
private; its contract is published, one immutable file per server release, in
[`rociadb-sdks`](https://github.com/RociaDB/rociadb-sdks) (`proto/vX.Y.Z/rocia.proto`),
and this repository's copy must stay byte-for-byte identical to the file for
the version written in `proto/CONTRACT`. `scripts/check-proto.sh` fails when
it drifts.

To adopt a new server contract: write the new version in `proto/CONTRACT`,
copy the matching published file over `proto/rocia/v1/rocia.proto` without
changing a byte, run `scripts/check-proto.sh`, regenerate with
`scripts/generate.sh`, and wrap whatever the contract added. A change the
contract needs belongs in the server repository first, then in
`rociadb-sdks`, never here.

## Security & Configuration

Authentication reads `AUTH_TOKEN_URL`, `AUTH_CLIENT_ID` and
`AUTH_CLIENT_SECRET` unless `WithClientCredentials` is given. Never commit
real credentials, tokens or environment files. Use `WithoutAuth` only for
controlled local or test environments. A tenant id is a business-level
partition, not a security boundary — see `docs/tenancy.md`.
