# Transport and TLS

## Where TLS terminates

**RociaDB does not implement TLS itself and never will: the server always
listens in plaintext.** In production, TLS terminates at a reverse proxy in
front of it, which holds the certificates and handles renewal. The client
connects to the proxy with `https`, typically on port 443, and the proxy
forwards plaintext gRPC to the backend on its own port.

The proxy must speak **HTTP/2 end to end**: a TLS-to-HTTP/1.1 downgrade toward
the backend makes every gRPC call fail at once, usually with `UNAVAILABLE`.

Connecting with `http` directly to the bare server — as the examples in these
guides do — is appropriate only for local development or an already-encrypted
internal network.

**The scheme alone decides whether the connection is encrypted.** An `http`
host is dialed in plaintext and an `https` host over TLS; `WithTLSConfig` has
no effect on an `http` one. If TLS matters, the host must say `https`.

## Host validation

`WithHost` takes a URL with an `http` or `https` scheme, a host name or
address, and an optional port — `"https://db.example.com:443"`. A missing port
means 80 or 443. `New` refuses anything more with a `KindConfig` error,
**before anything is dialed**: a path (other than a lone `/`), a query string,
a fragment, user information, or a port outside 1–65535. A mistyped host with
a leftover path (`http://127.0.0.1:50051/v1`) fails loudly instead of being
dialed with the path silently dropped. The error never quotes the host itself,
which might carry credentials.

The default host is `http://127.0.0.1:50051`.

## Connect timeout

`New` dials and **waits until the connection is ready**, so an unreachable or
mistyped server fails there, as a `KindConnection` error, rather than on the
first call. It waits for at most the connect timeout — **10 seconds** unless
`WithConnectTimeout` says otherwise — or until `ctx` ends, and returns as soon
as a connection attempt fails outright (a refused connection, a DNS failure, a
TLS handshake that does not verify). Zero or a negative value is refused with
a `KindConfig` error.

The same value bounds each connection to the identity provider; the token
client also has a fixed 30-second limit on each request, so an identity
provider that accepts the connection and never answers cannot hang `New` or a
later refresh.

Once built, the connection reconnects on its own; a call made while it cannot
fails with `UNAVAILABLE`.

## Request timeout

`WithRequestTimeout` puts a deadline on every **unary** call. It has no
default, because a sensible value depends on what the caller's calls do — a
`QueryDocuments` over a large collection is not a `GetDocument` — so the client
never invents one. Zero or a negative value is refused.

<!-- example: ExampleWithRequestTimeout -->
```go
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
```

The deadline is applied to the call's context, on top of any deadline the
caller's own context carries, so gRPC sends it to the server, which can
abandon work nobody is waiting for. The call then fails with a `KindStatus`
error whose code is `DEADLINE_EXCEEDED` and whose `Reason()` is empty.

**It is per attempt, not per call.** When the first attempt comes back
`UNAUTHENTICATED` and is replayed with a refreshed token, the replay gets a
fresh deadline of its own, so a single call can take up to twice this long.
Each attempt made by `rociadb.Retry` likewise gets its own.

**File transfers are deliberately not covered** — not the uploads, and not the
downloads, including the call that opens one (the `StatFile` call inside the
verified downloads is a unary call, and is covered). How long a transfer takes
is a property of its size and the link, and a deadline meant for one round
trip would abort a perfectly healthy multi-gigabyte transfer. Bound a
transfer with a deadline on the context you pass it.

## Message size

`WithMaxDecodingMessageSize(n)` sets the largest single message the client
decodes, in bytes, on every call. Left unset, gRPC's default of 4 MiB applies.
It limits one message, not a call or a file: a download arrives as many
messages, and only each one has to fit. Raise it when one document, or one
page of documents, can exceed 4 MiB — to what your data needs, since it is a
memory bound per concurrent call. A message over the limit fails with
`RESOURCE_EXHAUSTED`. Unlike the transport options it also applies to
`NewWithConn`.

## Maximum file size

`WithMaxFileBytes` has nothing to do with the transport: it caps the size of a
file `UploadFile` and `UploadFileChunked` will send, defaults to **5 GiB**,
mirrors the server's `limits.max_file_bytes` (which still has the final say),
and refuses zero with a `KindConfig` error. It applies to `NewWithConn` too.
See [files](files.md#the-client-side-size-ceiling).

## Custom TLS

`WithTLSConfig` replaces the TLS configuration used to dial an `https` host,
which by default verifies the server against the system's certificate store. A
`*tls.Config` whose `RootCAs` is nil still verifies against the system store,
so setting only `ServerName` (to verify the certificate against another name)
or only `Certificates` (to present a client certificate) changes just that.
Setting `RootCAs` **replaces** the system store: a pool holding only your
private CA accepts no other certificate. To add a CA rather than replace the
store, start from `x509.SystemCertPool`:

<!-- example: ExampleWithTLSConfig -->
```go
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
```

**A private CA may have to be installed in two places.** `WithTLSConfig`
governs the gRPC connection only. The token client starts from a copy of
`http.DefaultTransport`, so it verifies certificates the way that transport
does — against the system store, unless the program configured
`http.DefaultTransport` otherwise.
Narrowing the gRPC connection to a private CA while the token endpoint
presents a publicly signed certificate, or the reverse, leaves a connection
that works and a token fetch that fails verification, which `New` reports as
a `KindAuth` error. Installing the CA in the system store keeps the two in
agreement.

## HTTP/2 keep-alive

`WithKeepAlive(interval, timeout)` sends a keep-alive ping every `interval`
and closes the connection when one goes unanswered for `timeout`. It is off by
default.

Turn it on for a client that holds a connection open through something that
silently drops idle flows — a NAT, a stateful firewall, a cloud load balancer:
without it the client discovers the dead connection only when the next call
fails on it. The pings continue while no call is in flight, which is exactly
when the flow would otherwise be reaped.

<!-- example: ExampleWithKeepAlive -->
```go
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
```

Pick an `interval` comfortably shorter than the idle timeout you are working
around and a `timeout` of a few seconds. The gRPC runtime raises an interval
under 10 seconds to 10 seconds, and some servers reject pings they consider
too frequent.

## Bringing your own connection

`NewWithConn` takes a `*grpc.ClientConn` you built, for a transport the
options cannot express: a custom dialer, a Unix socket, a load-balancing
configuration, or an in-process server in a test.

<!-- example: ExampleNewWithConn -->
```go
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
```

The connection stays yours: `Client.Close` does not close it. What belongs to
the connection is not applied — the host checks, `WithTLSConfig` and
`WithKeepAlive` — and `NewWithConn` does not wait for it to be ready, so a
connection that cannot connect fails on the first call instead. `WithHost`
only labels the client in `Client.String`, which otherwise shows the
connection's target; either label is unvalidated, so user information, a
query string and a fragment are dropped from it before it is logged or
shown. Everything else happens exactly as in `New`: both
timeouts and the file ceiling are validated, the request timeout and the
decode ceiling apply to every call, the connect timeout bounds connecting to
the identity provider, and the first token is fetched and the background
refresh started.

## Sharing a client

A `*Client` is safe for concurrent use by many goroutines and meant to be
built once and shared: every call uses the one connection and the one token.
`Close` stops the background refresh and, for a client built by `New`, closes
the connection; every call that starts after it fails with a `KindConnection`
error. It is safe to call more than once.
