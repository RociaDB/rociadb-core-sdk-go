package rociadb

import (
	"crypto/tls"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/auth"
)

const (
	// defaultHost is the host dialed when [WithHost] is not given.
	defaultHost = "http://127.0.0.1:50051"
	// defaultConnectTimeout bounds the dial when [WithConnectTimeout] is not
	// given, so a host that never answers cannot hang [New].
	defaultConnectTimeout = 10 * time.Second
	// defaultMaxFileBytes is the server's own default limits.max_file_bytes:
	// 5 GiB.
	defaultMaxFileBytes uint64 = 5 << 30
	// tokenHTTPTimeout bounds one request to the identity provider.
	tokenHTTPTimeout = 30 * time.Second

	envTokenURL     = "AUTH_TOKEN_URL"
	envClientID     = "AUTH_CLIENT_ID"
	envClientSecret = "AUTH_CLIENT_SECRET"
)

// Option configures a [Client] built by [New] or [NewWithConn].
//
// Options only record what they are given; every rule (a zero timeout, a
// malformed host, missing credentials) is checked when the client is built,
// and reported there as a [KindConfig] error. When two options set the same
// thing, the later one wins.
type Option func(*config)

// config is what the options recorded. A nil pointer means "not given".
type config struct {
	host                   string
	hostSet                bool
	authDisabled           bool
	creds                  *auth.Credentials
	connectTimeout         *time.Duration
	requestTimeout         *time.Duration
	tlsConfig              *tls.Config
	keepAlive              *keepAlive
	maxDecodingMessageSize *int
	maxFileBytes           *uint64
	logger                 *slog.Logger
}

type keepAlive struct {
	interval, timeout time.Duration
}

// newConfig applies opts over the defaults.
func newConfig(opts []Option) *config {
	cfg := &config{host: defaultHost}
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
	if cfg.logger == nil {
		cfg.logger = slog.New(slog.DiscardHandler)
	}
	return cfg
}

// WithHost sets the server to dial, as a URL with an http or https scheme, a
// host name or address, and an optional port: for example
// "https://db.example.com:443". The default is "http://127.0.0.1:50051".
//
// Only a scheme, host and port are accepted: a path, query string or
// fragment is refused by [New] rather than silently dropped. An http host
// is dialed in plaintext and an https host over TLS; a missing port means
// 80 or 443 respectively.
//
// With [NewWithConn] the host is not dialed or validated; it only labels
// the client in [Client.String], with any user information, query and
// fragment removed.
func WithHost(host string) Option {
	return func(c *config) { c.host, c.hostSet = host, true }
}

// WithClientCredentials sets the OAuth2 client credentials the client
// exchanges for access tokens, overriding the AUTH_TOKEN_URL,
// AUTH_CLIENT_ID and AUTH_CLIENT_SECRET environment variables that are read
// otherwise. It re-enables auth if [WithoutAuth] was given earlier.
//
// None of the three values is ever logged or put in an error. A token URL
// that is not https is accepted, with a warning on every token fetch: the
// credentials and the token then cross the network in cleartext.
func WithClientCredentials(tokenURL, clientID, clientSecret string) Option {
	return func(c *config) {
		creds := auth.NewCredentials(tokenURL, clientID, clientSecret)
		c.creds, c.authDisabled = &creds, false
	}
}

// WithoutAuth disables authentication: no token is fetched and no
// authorization header is sent. It is meant for a controlled local or test
// deployment only, and building such a client logs a warning.
func WithoutAuth() Option {
	return func(c *config) { c.creds, c.authDisabled = nil, true }
}

// WithConnectTimeout bounds how long [New] waits for the connection to the
// server to become ready, and how long connecting to the identity provider
// may take. The default is 10 seconds; zero or a negative value is refused.
func WithConnectTimeout(d time.Duration) Option {
	return func(c *config) { c.connectTimeout = &d }
}

// WithRequestTimeout sets a deadline for every unary call, on top of any
// deadline the caller's context carries. There is no default: how long a
// call may take depends on what it does, so the client never guesses. Zero
// or a negative value is refused.
//
// The deadline is per attempt, not per call: when a call is answered
// UNAUTHENTICATED and replayed once with a refreshed token, the replay gets
// a fresh deadline of its own, so a single call can take up to twice this
// long.
//
// File transfers are deliberately not covered: neither the two streaming
// RPCs nor the upload and download helpers built on them. How long a
// transfer takes is a property of its size and the link, and a deadline
// meant for one round trip would abort a healthy multi-gigabyte transfer.
// Bound a transfer with a deadline on the context you pass it.
func WithRequestTimeout(d time.Duration) Option {
	return func(c *config) { c.requestTimeout = &d }
}

// WithTLSConfig replaces the TLS configuration used to dial an https host.
// Without it the system's certificate store is used. Supply your own to
// accept a private CA (RootCAs), present a client certificate (Certificates), or
// verify the server's certificate against another name (ServerName).
//
// TLS applies to an https host only: an http host stays plaintext whatever
// is configured here. It has no effect on [NewWithConn], whose connection
// has already decided its transport.
func WithTLSConfig(cfg *tls.Config) Option {
	return func(c *config) { c.tlsConfig = cfg }
}

// WithKeepAlive sends HTTP/2 keep-alive pings every interval, closing the
// connection when one goes unanswered for timeout. Pings continue while no
// call is in flight, which is exactly when a NAT, a stateful firewall or a
// load balancer would otherwise drop the idle connection. Off by default.
//
// Pick an interval comfortably shorter than the idle timeout you are working
// around, and a timeout of a few seconds; the gRPC runtime raises an interval
// under 10 seconds to 10 seconds, and some servers reject pings they find
// too frequent. It has no effect on [NewWithConn].
func WithKeepAlive(interval, timeout time.Duration) Option {
	return func(c *config) { c.keepAlive = &keepAlive{interval: interval, timeout: timeout} }
}

// WithMaxDecodingMessageSize sets the largest single message the client
// decodes, in bytes, on every call. Left unset, the gRPC default of 4 MiB
// applies. It limits one message, not a call or a file: a download arrives
// as many messages and only each one has to fit.
//
// Raise it when one document, or one page of documents, can exceed 4 MiB.
// It is a memory bound, applied per concurrent call, so raise it to what
// your data needs rather than to the maximum. A message over the limit fails
// with RESOURCE_EXHAUSTED. A negative value is refused. Unlike the transport
// options it also applies to [NewWithConn].
func WithMaxDecodingMessageSize(n int) Option {
	return func(c *config) { c.maxDecodingMessageSize = &n }
}

// WithMaxFileBytes sets the largest file the upload helpers send, in bytes.
// The default is 5 GiB, the default of the server setting it mirrors
// (limits.max_file_bytes). A larger file is refused with a [KindValidation]
// error before a byte is sent.
//
// The server always has the final say and the client cannot read its
// configuration: set this below the server's limit for an immediate local
// refusal; above it, the failure simply moves to the server. Zero is
// refused; there is no upper bound.
func WithMaxFileBytes(n uint64) Option {
	return func(c *config) { c.maxFileBytes = &n }
}

// WithLogger sets where the client logs. The default discards everything,
// so the client is silent unless asked. It logs one debug line per call
// with its identifying fields, and a warning only for a condition the
// caller would otherwise not see (auth disabled, a failed background or
// pre-flight token refresh, a refresh that failed after an UNAUTHENTICATED
// answer). It never logs a token, the client secret, the client id, the
// token URL or a payload. nil restores the default.
func WithLogger(logger *slog.Logger) Option {
	return func(c *config) { c.logger = logger }
}

// settings are the resolved values both constructors need.
type settings struct {
	connectTimeout    time.Duration
	requestTimeout    time.Duration // zero means none
	maxFileBytes      uint64
	maxRecvMsgSize    int
	hasMaxRecvMsgSize bool
}

// resolveTransport applies the defaults and refuses a zero (or negative)
// timeout, a zero file ceiling and a negative decode ceiling.
func (c *config) resolveTransport() (settings, error) {
	s := settings{connectTimeout: defaultConnectTimeout, maxFileBytes: defaultMaxFileBytes}
	if c.connectTimeout != nil {
		if *c.connectTimeout <= 0 {
			return settings{}, configError("connect timeout must be greater than zero", nil)
		}
		s.connectTimeout = *c.connectTimeout
	}
	if c.requestTimeout != nil {
		if *c.requestTimeout <= 0 {
			return settings{}, configError("request timeout must be greater than zero", nil)
		}
		s.requestTimeout = *c.requestTimeout
	}
	if c.maxFileBytes != nil {
		if *c.maxFileBytes == 0 {
			return settings{}, configError("max file bytes must be greater than zero", nil)
		}
		s.maxFileBytes = *c.maxFileBytes
	}
	if c.maxDecodingMessageSize != nil {
		if *c.maxDecodingMessageSize < 0 {
			return settings{}, configError("max decoding message size must be zero or more", nil)
		}
		s.maxRecvMsgSize, s.hasMaxRecvMsgSize = *c.maxDecodingMessageSize, true
	}
	return s, nil
}

// resolveCredentials returns the credentials to authenticate with, or nil
// when auth is disabled. Credentials not given explicitly are read from the
// environment; a missing variable is a [KindConfig] error naming it.
func (c *config) resolveCredentials() (*auth.Credentials, error) {
	if c.authDisabled {
		return nil, nil
	}
	if c.creds != nil {
		return c.creds, nil
	}
	tokenURL, ok := os.LookupEnv(envTokenURL)
	if !ok {
		return nil, configError("missing auth token url (set "+envTokenURL+")", nil)
	}
	clientID, ok := os.LookupEnv(envClientID)
	if !ok {
		return nil, configError("missing auth client id (set "+envClientID+")", nil)
	}
	clientSecret, ok := os.LookupEnv(envClientSecret)
	if !ok {
		return nil, configError("missing auth client secret (set "+envClientSecret+")", nil)
	}
	creds := auth.NewCredentials(tokenURL, clientID, clientSecret)
	return &creds, nil
}

// parseHost validates host and returns the dial target (host:port, with the
// scheme's default port filled in) and whether the host asks for TLS.
//
// Its errors never quote host itself, which may carry user information or a
// query string: they say what is wrong, naming only the scheme or the path.
func parseHost(host string) (target string, secure bool, err error) {
	reject := func(what string) (string, bool, error) {
		return "", false, configError("RociaDB host must contain only a scheme, hostname and port, got "+what, nil)
	}
	if strings.Contains(host, "#") {
		return reject("a fragment")
	}
	u, perr := url.Parse(host)
	if perr != nil {
		// The parse error quotes the whole input, so it is not kept.
		return "", false, configError("invalid RociaDB host: it does not parse as a URL", nil)
	}
	var port string
	switch strings.ToLower(u.Scheme) {
	case "http":
		port = "80"
	case "https":
		port, secure = "443", true
	case "":
		return "", false, configError("RociaDB host must start with http:// or https://, got no scheme", nil)
	default:
		// The scheme is not quoted either: "user:secret@host" parses as
		// scheme "user".
		return "", false, configError("RociaDB host must start with http:// or https://, got another scheme", nil)
	}
	if u.Opaque != "" || u.Hostname() == "" {
		return "", false, configError("RociaDB host must name a host after the scheme", nil)
	}
	if u.User != nil {
		return reject("user information")
	}
	if u.Path != "" && u.Path != "/" {
		return reject(fmt.Sprintf("path %q", u.Path))
	}
	if u.RawQuery != "" || u.ForceQuery {
		return reject("a query string")
	}
	if p := u.Port(); p != "" {
		if n, perr := strconv.ParseUint(p, 10, 16); perr != nil || n == 0 {
			return "", false, configError("RociaDB host must have a port between 1 and 65535", nil)
		}
		port = p
	}
	return net.JoinHostPort(u.Hostname(), port), secure, nil
}
