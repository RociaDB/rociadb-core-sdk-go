package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// tokenHTTPTimeout bounds one token request when the caller supplies no
// *http.Client of its own.
const tokenHTTPTimeout = 30 * time.Second

// defaultTokenType is assumed when the token response omits token_type.
// RFC 6749 section 5.1 requires the field, but not every deployment sends it.
const defaultTokenType = "Bearer"

// maxTokenResponseBytes caps how much of a token response is read.
const maxTokenResponseBytes = 1 << 20

// defaultHTTPClient is used for token requests when the caller passes a nil
// *http.Client.
var defaultHTTPClient = &http.Client{Timeout: tokenHTTPTimeout}

// errInvalidTokenURL replaces the error for a token URL that does not parse.
var errInvalidTokenURL = errors.New("invalid token URL")

// TokenError is a failure to obtain or refresh an access token.
//
// Its text never contains the token URL, the client id, the client secret or
// a token: the URL that net/http puts in its errors is stripped before the
// cause is wrapped.
type TokenError struct {
	// Message names the step that failed, such as "token request failed".
	Message string
	// Err is the underlying cause, or nil.
	Err error
}

// Error returns the message followed by the cause, if any.
func (e *TokenError) Error() string {
	if e.Err == nil {
		return e.Message
	}
	return e.Message + ": " + e.Err.Error()
}

// Unwrap returns the underlying cause.
func (e *TokenError) Unwrap() error { return e.Err }

// TokenResponse is an OAuth2 client-credentials token response.
//
// Decoding is tolerant of how real identity providers differ from the letter
// of RFC 6749: expires_in is accepted as a whole number (3600), a fractional
// one (3600.5, truncated toward zero) or either written as a string
// ("3600"); a missing or null expires_in is read as an assumed 300 seconds
// (the [TokenManager] warns when it installs such a token); a missing
// token_type becomes "Bearer". Unknown fields are ignored. A missing
// access_token, or an expires_in that is present but not a usable
// non-negative number, is an error rather than a guess.
//
// String, GoString and LogValue redact AccessToken.
type TokenResponse struct {
	// AccessToken is the token itself, sent verbatim after TokenType in the
	// authorization header. It is a live credential: never log it.
	AccessToken string
	// TokenType is the token type the identity provider reported, case
	// preserved, or "Bearer" when it reported none.
	TokenType string
	// ExpiresIn is the lifetime the identity provider advertised, counted
	// from issuance, in whole seconds, or the assumed 300 seconds when the
	// response carried no expires_in.
	ExpiresIn time.Duration

	// expiresInOmitted records that ExpiresIn is the assumed lifetime, so
	// the TokenManager can warn when it installs the token.
	expiresInOmitted bool
}

func (t TokenResponse) fields() string {
	return fmt.Sprintf("{AccessToken: [REDACTED], TokenType: %q, ExpiresIn: %v}",
		t.TokenType, t.ExpiresIn)
}

// String formats the response with the access token redacted.
func (t TokenResponse) String() string { return "TokenResponse" + t.fields() }

// GoString formats the response with the access token redacted.
func (t TokenResponse) GoString() string { return "auth.TokenResponse" + t.fields() }

// LogValue reports the response with the access token redacted.
func (t TokenResponse) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("access_token", "[REDACTED]"),
		slog.String("token_type", t.TokenType),
		slog.Duration("expires_in", t.ExpiresIn),
	)
}

// FetchToken exchanges client credentials for an access token: a form POST
// to tokenURL carrying grant_type=client_credentials, client_id and
// client_secret in the body.
//
// A nil client uses one with a 30-second timeout. A caller-supplied client is
// used as given and should carry its own timeout: an identity provider that
// accepts the connection and never answers would otherwise hang the call for
// as long as ctx allows.
//
// tokenURL is not required to be https. Over plain http the credentials and
// the token cross the wire in cleartext; a [TokenManager] logs a warning for
// that on every fetch, but FetchToken has no logger and says nothing.
//
// Every failure is a [*TokenError] naming the step that failed; its text
// never contains tokenURL, clientID or clientSecret.
func FetchToken(ctx context.Context, client *http.Client, tokenURL, clientID, clientSecret string) (*TokenResponse, error) {
	if client == nil {
		client = defaultHTTPClient
	}
	form := url.Values{
		"grant_type":    {"client_credentials"},
		"client_id":     {clientID},
		"client_secret": {clientSecret},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		// The parse error quotes the offending part of the URL, so none of it
		// is kept.
		return nil, &TokenError{Message: "token request failed", Err: errInvalidTokenURL}
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return nil, &TokenError{Message: "token request failed", Err: redact(err, tokenURL)}
	}
	defer resp.Body.Close()
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxTokenResponseBytes))

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil, &TokenError{Message: "token endpoint returned error", Err: &httpStatusError{code: resp.StatusCode}}
	}
	if readErr != nil {
		return nil, &TokenError{Message: "failed to parse token response", Err: redact(readErr, tokenURL)}
	}
	tr, err := parseTokenResponse(body)
	if err != nil {
		return nil, &TokenError{Message: "failed to parse token response", Err: err}
	}
	return tr, nil
}

// httpStatusError is a non-2xx answer from the token endpoint. The response
// body is deliberately not kept: it is the identity provider's to word, and
// may echo back what it was sent.
type httpStatusError struct{ code int }

func (e *httpStatusError) Error() string {
	kind := "server"
	if e.code < 500 {
		kind = "client"
	}
	return fmt.Sprintf("HTTP status %s error (%d %s)", kind, e.code, http.StatusText(e.code))
}

// redact removes the token URL from an error net/http produced for it.
//
// A *url.Error renders as `Post "<url>": <cause>`, so it is replaced by its
// cause. A *net.OpError or *net.DNSError in the cause names the endpoint's
// address or host name, so it is rebuilt without them. Should the remaining
// text still contain the URL, its host or its host name (a TLS certificate
// error naming the host, say), the error is replaced by an opaque one with
// those scrubbed out.
func redact(err error, tokenURL string) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		err = ue.Err
	}
	var oe *net.OpError
	if errors.As(err, &oe) && err == error(oe) {
		err = &net.OpError{Op: oe.Op, Net: oe.Net, Err: oe.Err}
		oe = err.(*net.OpError)
		var de *net.DNSError
		if errors.As(oe.Err, &de) {
			oe.Err = &net.DNSError{Name: "[REDACTED]", Err: de.Err, IsTimeout: de.IsTimeout, IsTemporary: de.IsTemporary, IsNotFound: de.IsNotFound}
		}
	}

	sensitive := []string{tokenURL}
	if u, perr := url.Parse(tokenURL); perr == nil {
		sensitive = append(sensitive, u.Host, u.Hostname())
	}
	text := err.Error()
	leaks := false
	for _, s := range sensitive {
		if s != "" && strings.Contains(text, s) {
			leaks = true
			text = strings.ReplaceAll(text, s, "[REDACTED]")
		}
	}
	if leaks {
		return errors.New(text)
	}
	return err
}

// insecureTokenURL reports whether credentials sent to tokenURL would cross
// the wire unencrypted.
func insecureTokenURL(tokenURL string) bool {
	return !strings.HasPrefix(strings.ToLower(tokenURL), "https://")
}

// wireTokenResponse is the token response as it arrives, before the two
// optional fields are defaulted.
type wireTokenResponse struct {
	AccessToken *string         `json:"access_token"`
	ExpiresIn   json.RawMessage `json:"expires_in"`
	TokenType   *string         `json:"token_type"`
}

// parseTokenResponse decodes a token response body; see [TokenResponse] for
// what it accepts.
func parseTokenResponse(body []byte) (*TokenResponse, error) {
	var wire wireTokenResponse
	if err := json.Unmarshal(body, &wire); err != nil {
		return nil, err
	}
	if wire.AccessToken == nil {
		return nil, errors.New("missing field access_token")
	}
	tr := &TokenResponse{AccessToken: *wire.AccessToken, TokenType: defaultTokenType}
	if wire.TokenType != nil {
		tr.TokenType = *wire.TokenType
	}
	raw := bytes.TrimSpace(wire.ExpiresIn)
	if len(raw) > 0 && !bytes.Equal(raw, []byte("null")) {
		d, err := parseExpiresIn(raw)
		if err != nil {
			return nil, err
		}
		tr.ExpiresIn = d
	} else {
		tr.ExpiresIn, tr.expiresInOmitted = assumedExpiresIn, true
	}
	return tr, nil
}

// maxExpiresInSeconds is the largest whole number of seconds a
// time.Duration holds.
const maxExpiresInSeconds = uint64(math.MaxInt64 / int64(time.Second))

// parseExpiresIn reads expires_in as a JSON number or a JSON string holding
// one, truncating a fraction toward zero (rounding a lifetime down only
// tightens the refresh cadence) and saturating at the largest representable
// duration.
func parseExpiresIn(raw []byte) (time.Duration, error) {
	text := string(raw)
	if raw[0] == '"' {
		if err := json.Unmarshal(raw, &text); err != nil {
			return 0, err
		}
		text = strings.TrimSpace(text)
	}
	if n, err := strconv.ParseUint(text, 10, 64); err == nil {
		return time.Duration(min(n, maxExpiresInSeconds)) * time.Second, nil
	}
	f, err := strconv.ParseFloat(text, 64)
	if err != nil && !errors.Is(err, strconv.ErrRange) || math.IsNaN(f) || math.IsInf(f, 0) || f < 0 {
		return 0, fmt.Errorf("invalid expires_in value %s: want a non-negative number of seconds", raw)
	}
	if f >= float64(maxExpiresInSeconds) {
		return time.Duration(maxExpiresInSeconds) * time.Second, nil
	}
	return time.Duration(uint64(f)) * time.Second, nil
}

// authorizationValue renders the authorization header for a token,
// rejecting characters a header value cannot carry.
func authorizationValue(t *TokenResponse) (string, error) {
	v := t.TokenType + " " + t.AccessToken
	for i := 0; i < len(v); i++ {
		if c := v[i]; c < 0x20 || c > 0x7e {
			return "", &TokenError{Message: "invalid access token metadata value",
				Err: fmt.Errorf("byte 0x%02x at offset %d is not visible ASCII", c, i)}
		}
	}
	return v, nil
}
