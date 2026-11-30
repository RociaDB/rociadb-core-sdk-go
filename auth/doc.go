// Package auth obtains and refreshes OAuth2 client-credentials access tokens
// for RociaDB's gRPC API.
//
// [TokenManager] owns one token: it fetches the first one when it is built,
// hands out [credentials.PerRPCCredentials] that attach the cached
// authorization header to every outgoing RPC, and, once
// [TokenManager.StartRefresh] is running, replaces that token before it
// expires. [TokenManager.RefreshNow] forces a refresh,
// [TokenManager.EnsureFresh] forces one only when the cached token is close to
// expiring, and [TokenManager.RequestRefresh] asks for one without waiting.
// The rociadb client wires all of this up; use this package directly only
// when you drive authentication yourself.
//
// Neither the client secret nor an access token is ever logged or put in an
// error: every type that holds one formats it as redacted, and a failed token
// fetch's error is stripped of the token URL.
//
// [credentials.PerRPCCredentials]: https://pkg.go.dev/google.golang.org/grpc/credentials#PerRPCCredentials
package auth
