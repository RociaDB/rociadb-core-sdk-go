// Package rociadb is a client for RociaDB's gRPC API: documents, graphs,
// files and the tenant registry.
//
// # Building a client
//
// [New] dials the server and, with auth enabled, fetches the first OAuth2
// token:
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
//
// A [Client] is safe for concurrent use and meant to be shared. It keeps its
// token fresh in the background, refreshes and replays a unary call once when
// the server answers UNAUTHENTICATED, and refreshes before a streaming call
// when the token is about to expire.
//
// # Conventions
//
// Every call takes a context first; its deadline and cancellation apply.
// [WithRequestTimeout] adds a per-attempt deadline to unary calls, never to a
// file transfer. Tenant-scoped calls take the tenant id next. Listings take
// a limit (nil for the default of 20, see [Limit]) and a cursor ("" for the
// first page), and return a [Page] whose NextCursor is "" on the last page.
//
// # Errors
//
// Every failure is an [*Error]. Its Kind says what failed: [KindConfig] for
// a configuration mistake found while building the client, [KindConnection]
// for a failed dial or a closed client, [KindAuth] for the identity provider,
// [KindValidation] for a client-side rule on one call's arguments, and
// [KindStatus] for a call the server (or the gRPC runtime) answered with a
// non-OK status, available through [Error.Code], [Error.Status] and
// [Error.Reason]. A transport failure on a built client is a [KindStatus]
// with code UNAVAILABLE, not a [KindConnection].
//
// # Logging
//
// The client is silent unless [WithLogger] gives it a logger. It then logs
// one debug line per call, and a warning only for a condition the result of
// a call would not reveal. It never logs a token, the client secret, the
// client id, the token URL or a payload.
package rociadb
