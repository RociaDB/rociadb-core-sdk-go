package auth

import (
	"fmt"
	"log/slog"
)

// Credentials are the OAuth2 client credentials a [TokenManager] exchanges
// for access tokens: the token endpoint's URL, the client id and the client
// secret.
//
// All three are held in unexported fields and never formatted: String,
// GoString and LogValue report only whether each one is set. The token URL
// and client id are not secrets in the cryptographic sense, but both expose
// the authentication infrastructure, so they are treated like the secret.
type Credentials struct {
	tokenURL     string
	clientID     string
	clientSecret string
}

// NewCredentials returns client credentials for the token endpoint at
// tokenURL. No validation is performed: a bad URL or a rejected credential
// surfaces as a [*TokenError] on the first fetch.
func NewCredentials(tokenURL, clientID, clientSecret string) Credentials {
	return Credentials{tokenURL: tokenURL, clientID: clientID, clientSecret: clientSecret}
}

func setOrUnset(s string) string {
	if s == "" {
		return "unset"
	}
	return "set"
}

func (c Credentials) fields() string {
	return fmt.Sprintf("{TokenURL: %s, ClientID: %s, ClientSecret: %s}",
		setOrUnset(c.tokenURL), setOrUnset(c.clientID), setOrUnset(c.clientSecret))
}

// String reports which fields are set, never their values.
func (c Credentials) String() string { return "Credentials" + c.fields() }

// GoString reports which fields are set, never their values.
func (c Credentials) GoString() string { return "auth.Credentials" + c.fields() }

// LogValue reports which fields are set, never their values.
func (c Credentials) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Bool("token_url_set", c.tokenURL != ""),
		slog.Bool("client_id_set", c.clientID != ""),
		slog.Bool("client_secret_set", c.clientSecret != ""),
	)
}
