// Package rociadb is a client for RociaDB's gRPC API: documents, graphs,
// files and the tenant registry, all 23 RPCs of the rocia-db 1.0.0 contract
// behind one [Client].
//
// The guides in the repository's docs directory go deeper than this page:
// authentication, documents, graph, files, pagination, errors and retries,
// tenancy, and transport and TLS.
//
// # Building a client
//
// [New] validates the configuration, dials, waits until the connection is
// ready and, with auth enabled, fetches the first OAuth2 token:
//
//	client, err := rociadb.New(ctx,
//		rociadb.WithHost("https://db.example.com:443"),
//		rociadb.WithClientCredentials(tokenURL, clientID, clientSecret),
//	)
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//
// Without [WithClientCredentials] the credentials are read from the
// AUTH_TOKEN_URL, AUTH_CLIENT_ID and AUTH_CLIENT_SECRET environment
// variables. [WithoutAuth] disables authentication, for a controlled local
// or test deployment only. [NewWithConn] builds a client on a
// *grpc.ClientConn the caller already has, and leaves closing it to them.
// The other options set the timeouts ([WithConnectTimeout],
// [WithRequestTimeout]), TLS ([WithTLSConfig]), keep-alive pings
// ([WithKeepAlive]), the decode ceiling ([WithMaxDecodingMessageSize]), the
// upload ceiling ([WithMaxFileBytes]) and logging ([WithLogger]).
//
// A [Client] is safe for concurrent use and meant to be shared. It keeps its
// token fresh in the background, refreshes and replays a unary call once when
// the server answers UNAUTHENTICATED, and refreshes before a streaming call
// when the token is about to expire. Only [Client.UploadFileChunked] and
// [Client.UploadFileStream] are left to recover by hand from an
// UNAUTHENTICATED answer, since their source cannot be read twice.
//
// # Conventions
//
// Every call takes a context first; its deadline and cancellation apply.
// [WithRequestTimeout] adds a per-attempt deadline to unary calls, never to a
// file transfer. Tenant-scoped calls take the tenant id next. Everything
// optional travels in one options or input struct passed last, whose zero
// value means the defaults: [WriteOptions], [DocumentWriteOptions],
// [FileUploadOptions], [FileStreamUploadOptions], [NodeInput], [EdgeInput].
//
// Values are encoded with encoding/json, and reads that decode take a
// pointer to decode into, as [encoding/json.Unmarshal] does.
//
// Listings take a limit (nil for the default of 20, see [Limit]) and a
// cursor ("" for the first page), and return a [Page] or a [DocumentPage]
// whose NextCursor is "" on the last page. An empty NextCursor is the only
// end-of-list signal: a page can be short, or empty, in the middle of a
// listing.
//
// # Idempotency
//
// The server deduplicates a write on (tenant, operation, target, request
// id). Every write accepts a RequestID in its options and generates one when
// it is empty; supply your own, and reuse it on every retry, whenever a
// replay after a timeout must not write twice.
//
// # Errors
//
// Every failure a [Client] method returns is an [*Error], with two
// exceptions that still let errors.As find one where there is one: [Retry]
// returns the operation's own error, or, when ctx ends while it waits, an
// error wrapping both ctx's error and the last failure; and the reader
// [Client.DownloadFileStream] returns follows io.Reader, so its Read
// returns io.EOF at the end of the file and an error wrapping fs.ErrClosed
// after Close (any other Read failure is an [*Error]). The Kind says what
// failed: [KindConfig] for
// a configuration mistake found while building the client, [KindConnection]
// for a failed dial or a closed client, [KindAuth] for the identity provider,
// [KindValidation] for a client-side rule on one call's arguments, and
// [KindStatus] for a call the server (or the gRPC runtime) answered with a
// non-OK status, available through [Error.Code], [Error.Status] and
// [Error.Reason]. A transport failure on a built client is a [KindStatus]
// with code UNAVAILABLE, not a [KindConnection]. The Is* predicates, such as
// [IsNotFound], test for the codes worth branching on.
//
// ABORTED is the one status every caller must replay, reads included; [Retry]
// does so under a [RetryPolicy], with exponential backoff and full jitter.
//
// # Logging
//
// The client is silent unless [WithLogger] gives it a logger. It then logs
// one debug line per call, and a warning only for a condition the result of
// a call would not reveal. It never logs a token, the client secret, the
// client id, the token URL or a payload.
package rociadb
