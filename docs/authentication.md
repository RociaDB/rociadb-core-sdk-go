# Authentication

The client authenticates with the OAuth2 **client-credentials** grant, and has
it enabled by default. `rociadb.New` fetches the first token, attaches it to
every outgoing RPC as an `authorization` header, and starts a background loop
that keeps it fresh until `Client.Close`.

Four things then happen on their own, and none of them needs calling code:
scheduled refresh, fast recovery from a failed refresh, refresh-and-replay on
`UNAUTHENTICATED`, and a pre-flight refresh before a streaming call.

## Configuring credentials

Supply the credentials as an option, or leave them to the environment:

<!-- example: ExampleWithClientCredentials -->
```go
ctx := context.Background()
client, err := rociadb.New(ctx,
	rociadb.WithHost("https://rociadb.internal:443"),
	rociadb.WithClientCredentials("https://example.com/token", "client-id", "client-secret"),
)
if err != nil {
	log.Fatal(err)
}
defer client.Close()
```

Without `WithClientCredentials`, `New` reads three environment variables, and
fails with a `KindConfig` error naming the first one that is not set:

| Variable | Meaning |
| -------- | ------- |
| `AUTH_TOKEN_URL` | OAuth2 token endpoint |
| `AUTH_CLIENT_ID` | client identifier |
| `AUTH_CLIENT_SECRET` | client secret |

For a controlled local or test deployment, turn the whole mechanism off. No
token is fetched, no `authorization` header is sent, and building the client
logs a warning:

<!-- example: ExampleWithoutAuth -->
```go
ctx := context.Background()
client, err := rociadb.New(ctx,
	rociadb.WithHost("http://127.0.0.1:50051"),
	rociadb.WithoutAuth(),
)
if err != nil {
	log.Fatal(err)
}
defer client.Close()
```

A token URL that is not `https` is accepted — local development needs it —
but every token fetch over it logs a warning, because the client id, the
client secret and the token that comes back all cross the network in
cleartext.

A failure to obtain the first token is a `KindAuth` error from `New`, whose
cause is an `*auth.TokenError`.

## Nothing secret is ever formatted

The credentials are held in `auth.Credentials`, whose fields are unexported
and whose `String`, `GoString` and `LogValue` report only whether each field
is set. The token URL and the client id are treated like the secret: neither
is a secret in the cryptographic sense, but both expose the authentication
infrastructure. `auth.TokenResponse` redacts its `AccessToken` the same way,
`Client.String` reports the host and whether auth is enabled and nothing
else, and an `*auth.TokenError` has the token URL that `net/http` puts in its
errors stripped before the cause is wrapped. None of the three credential
values, and no token, appears in a log line or an error.

## Token lifetime and scheduled refresh

The identity provider (`rocia-idp`) issues bearer tokens that live for exactly
**600 seconds**, fixed server-side; there is no asking for a longer-lived one.

The background loop refreshes at two thirds of the advertised lifetime, never
sooner than 5 seconds apart and never past the token's own expiry (at most the
lifetime less one second): every 400 seconds for a 600-second token,
leaving a third of the lifetime as margin. The lifetime is re-read on every
refresh, so the cadence follows an identity provider that changes it.
`auth.TokenManager.RefreshInterval` reports the current value.

## Recovering from a failed refresh

A refresh that fails is **not** left to the next regular tick — that would be
400 seconds away and would leave a window, the last 200 seconds of the
token's life, in which every call fails with `UNAUTHENTICATED`.

Consecutive failures back off exponentially with jitter instead: roughly 1 s,
2 s, 4 s, 8 s, 16 s, then 30 s for every attempt after that, each delay drawn
from the **upper half** of its ceiling (the first retry lands between 0.5 s
and 1 s, the second between 1 s and 2 s, and so on). The jitter keeps a fleet
of clients whose tokens expire together from converging on the identity
provider at the same instant. The first success returns the loop to the
regular cadence.

Every failure is logged once as a warning carrying the error, how many
refreshes have failed in a row and when the next attempt is due. A cached
token is never discarded because a refresh failed: the last good token keeps
being sent until a replacement arrives.

## Refresh-and-replay on `UNAUTHENTICATED`

Every **unary** call goes through one code path. When auth is enabled and the
server answers `UNAUTHENTICATED` — its way of saying "renew your token" — the
client refreshes the token once and re-issues the call exactly once.

- Never more than once. A second `UNAUTHENTICATED` against a token minted
  moments earlier is a credential or scope problem that looping cannot fix.
- If the refresh itself fails, the **original** `UNAUTHENTICATED` is returned
  (it describes what the caller asked for) and the refresh failure is logged
  as a warning.
- A context that has already ended is not replayed.
- The deadline from `WithRequestTimeout` is per attempt, so a replayed call
  can take up to twice that long.

So a caller who sees `IsUnauthenticated(err)` on a call covered here is seeing
a *refreshed* credential being rejected too: the client id or secret is
wrong, revoked, or not entitled to this deployment. The fix is in the
configuration, not in another retry.

## What the streaming calls get

The `Upload` and `Download` RPCs stream, and what can be replayed differs
between them. Both halves below are automatic.

| Call | Pre-flight refresh | Replay after `UNAUTHENTICATED` |
| ---- | ------------------ | ------------------------------ |
| `UploadFile` | yes | **yes** — the same bytes, the same request ID |
| `UploadFileChunked` | yes | no |
| `UploadFileStream` | yes | no |
| `DownloadFileStream`, `DownloadFile`, `DownloadFileVerified`, `DownloadFileVerifiedTo` | yes | **yes** — on the call that opens the stream |

**The pre-flight refresh.** Before opening any of these calls, the client
refreshes the token if less than **five seconds** of its advertised lifetime
is left, and otherwise does nothing. Five seconds is enough because a gRPC
server validates the token **once, when it accepts the call**: a transfer
that outlives its token keeps running, so the margin only has to cover the
moment between reading the cached token and the server checking it. A
pre-flight refresh that fails is a warning, not an error: the cached token
may still be valid, so the call goes ahead with it, and if it really has
expired the server's `UNAUTHENTICATED` reaches you as usual.
`auth.TokenManager.EnsureFresh` is the same check, for code driving
authentication itself.

**The replay.** `UploadFile` owns its bytes, so it can rebuild the request
stream and send it again once — with the **same** request ID, which is what
makes that safe: a replay that lands on an upload the server had already
committed is recognised and absorbed rather than written twice. A download is
replayable for a different reason: a server that rejects a download does so
before any byte exists, so there is nothing consumed to replay around.
Neither is covered once the stream is under way; a status that ends it later
is returned as it is.

**Why not the other two.** `UploadFileChunked` reads an `io.Reader` and
`UploadFileStream` an `iter.Seq2`, both the caller's, and both partly consumed
by the time the server answers. Replaying would mean reading them a second
time, which the client cannot do. Recover by hand: call `RefreshAuthToken`,
then re-issue with a fresh source and the same request ID, so the server
recognises the replay.

## `RefreshAuthToken` and `InvalidateAuthToken`

Both are for driving a refresh out of band, and both do nothing when the
client was built `WithoutAuth`.

`RefreshAuthToken(ctx)` **waits**: it returns once a new token is in hand, or
with a `KindAuth` error. Concurrent callers share one request to the identity
provider — **including when it fails**: a caller that was already waiting
when the attempt completed takes its outcome, error included, rather than
repeating the request, so a fleet of goroutines recovering at once sends one
request rather than one each, and none of them queues behind the others'
timeouts. A caller arriving after an attempt has completed makes its own, so
one bad minute at the identity provider does not wedge the client. Reach for
it for a token you know has been revoked, a credential rotation to pick up at
once, or after an `UNAUTHENTICATED` from `UploadFileChunked` or
`UploadFileStream`, the two calls nothing replays for you.

`InvalidateAuthToken()` is its **non-blocking** counterpart: it marks the
token stale and returns at once, and the background loop fetches a new one
immediately — even while it is backing off after a failure — while the next
streaming call refreshes first. Nobody waits for the round trip.

<!-- example: ExampleClient_RefreshAuthToken -->
```go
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
```

## `UNAUTHENTICATED` and `PERMISSION_DENIED`

The two need different handling, and confusing them wastes retries.

- **`UNAUTHENTICATED`** — the token is missing, expired, malformed, or issued
  by another issuer. This is the renewal signal, and every call except
  `UploadFileChunked` and `UploadFileStream` already acts on it.
- **`PERMISSION_DENIED`** — the token is valid but lacks the required scope.
  A refreshed token carries the same scope, so retrying does not help. It
  happens in exactly two cases: a read-only client calling one of the seven
  write RPCs, or an admin-scoped token (from `rocia-idp`'s account-management
  API) calling *any* of the 23 RPCs, reads included. See
  [tenancy and authorization](tenancy.md).

## Driving authentication yourself

The `auth` package is public for callers who need a token outside a client —
to attach the same credential to a connection of their own, for example.

<!-- example: Example_tokenManager -->
```go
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
```

`auth.FetchToken` is the one-shot fetch underneath it, and
`auth.TokenResponse` what it returns: `AccessToken`, `TokenType` and
`ExpiresIn`, which is the assumed 300 seconds when the identity provider
omitted `expires_in`. The access token is a live credential, never to be
logged.

## What the client accepts from an identity provider

Decoding the token response is tolerant of how real providers differ from the
letter of RFC 6749, since the alternative is a `New` that fails against a
perfectly usable identity provider:

| Field | Accepted | Missing |
| ----- | -------- | ------- |
| `access_token` | a JSON string | an error |
| `expires_in` | a JSON number, whole (`3600`) or fractional (`3600.5`, truncated toward zero), **or** either written as a string (`"3600"`) | a 300-second lifetime is assumed, with a warning |
| `token_type` | any JSON string, case preserved | `"Bearer"` is assumed |

Unknown fields — `scope`, `refresh_token`, anything vendor-specific — are
ignored. An `expires_in` that is present but not a usable non-negative number
is still an error: the identity provider is saying something about the
lifetime, and the client must not substitute a guess for it.
