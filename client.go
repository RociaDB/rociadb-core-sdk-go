package rociadb

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/auth"
	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"
)

// streamingRefreshMargin is how much of the cached token's lifetime must be
// left for a streaming RPC to open without refreshing it first. The server
// validates the token once, when it accepts the call, so the margin only has
// to cover the gap between reading the token and the server checking it; a
// transfer that outlives the token is not a problem.
const streamingRefreshMargin = 5 * time.Second

// Client is a client for RociaDB's document, graph, file and tenant
// services. Build one with [New] or [NewWithConn]; the zero value is not
// usable.
//
// A Client is safe for concurrent use by many goroutines, and is meant to be
// built once and shared. With auth enabled it keeps its access token fresh
// in the background; every unary call also refreshes the token and replays
// once when the server answers UNAUTHENTICATED, and every streaming call
// refreshes first when the token is about to expire.
//
// Call [Client.Close] when done with it. String reports the host and whether
// auth is enabled, never a token or a credential.
type Client struct {
	conn     *grpc.ClientConn
	ownsConn bool

	docs    pb.DocumentServiceClient
	graph   pb.GraphServiceClient
	files   pb.FileServiceClient
	tenants pb.TenantServiceClient

	host           string
	requestTimeout time.Duration // zero means no client-side deadline
	maxFileBytes   uint64
	baseCallOpts   []grpc.CallOption
	logger         *slog.Logger

	tokens      *auth.TokenManager // nil when auth is disabled
	stopRefresh func()
	tokenHTTP   *http.Client // the identity provider's client; nil when auth is disabled

	closed    atomic.Bool
	closeOnce sync.Once
}

// New dials the server and returns a client for it.
//
// Everything about the configuration is checked first, before any socket is
// opened: a malformed host, a zero timeout or file ceiling, or missing
// credentials is a [KindConfig] error. New then dials and waits until the
// connection is ready, for at most the connect timeout (10 seconds unless
// [WithConnectTimeout] says otherwise) or until ctx ends; a dial that fails
// is a [KindConnection] error. With auth enabled it then fetches the first
// token, failing with a [KindAuth] error if the identity provider refuses,
// and starts refreshing it in the background.
//
// ctx bounds construction only; it is not retained.
func New(ctx context.Context, opts ...Option) (*Client, error) {
	cfg := newConfig(opts)
	// The host is logged only once it has been validated: before that it may
	// carry user information or a query string.
	target, secure, err := parseHost(cfg.host)
	if err != nil {
		return nil, err
	}
	cfg.logger.Debug("building rociadb client", "host", cfg.host, "auth_enabled", !cfg.authDisabled)
	s, err := cfg.resolveTransport()
	if err != nil {
		return nil, err
	}
	creds, err := cfg.resolveCredentials()
	if err != nil {
		return nil, err
	}

	transport := insecure.NewCredentials()
	if secure {
		tlsCfg := cfg.tlsConfig
		if tlsCfg == nil {
			// The system certificate store.
			tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		transport = credentials.NewTLS(tlsCfg)
	}
	dialOpts := []grpc.DialOption{grpc.WithTransportCredentials(transport)}
	if cfg.keepAlive != nil {
		dialOpts = append(dialOpts, grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                cfg.keepAlive.interval,
			Timeout:             cfg.keepAlive.timeout,
			PermitWithoutStream: true,
		}))
	}
	conn, err := grpc.NewClient(target, dialOpts...)
	if err != nil {
		return nil, configError("invalid RociaDB host", err)
	}
	if err := waitReady(ctx, conn, s.connectTimeout); err != nil {
		_ = conn.Close()
		return nil, connectionError("failed to connect to "+target, err)
	}
	c, err := build(ctx, cfg, s, creds, conn, cfg.host)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	c.ownsConn = true
	return c, nil
}

// NewWithConn returns a client that issues its calls on conn, a connection
// the caller built and still owns: [Client.Close] does not close it.
//
// Use it for a transport the options cannot express: a custom dialer, a
// Unix socket, a load-balancing configuration, or an in-process server in a
// test. The host, TLS and keep-alive options are not applied (the connection
// has already decided all of that); [WithHost] only labels the client in
// [Client.String], which otherwise shows the connection's target. Either
// label is unvalidated, so user information, a query string and a fragment
// are dropped from it before it is logged or shown. Everything else is as in [New]: the timeouts and the file ceiling are
// validated, the request timeout and decode ceiling apply to every call, the
// connect timeout bounds connecting to the identity provider, the first
// token is fetched and the background refresh started.
func NewWithConn(ctx context.Context, conn *grpc.ClientConn, opts ...Option) (*Client, error) {
	cfg := newConfig(opts)
	if conn == nil {
		return nil, configError("NewWithConn needs a connection, got nil", nil)
	}
	host := conn.Target()
	if cfg.hostSet {
		host = cfg.host
	}
	// Neither label is validated, so it is cleaned before it is logged or
	// shown by String: it may carry user information or a query string.
	host = connectionLabel(host)
	cfg.logger.Debug("building rociadb client on a caller-supplied connection", "host", host, "auth_enabled", !cfg.authDisabled)
	s, err := cfg.resolveTransport()
	if err != nil {
		return nil, err
	}
	creds, err := cfg.resolveCredentials()
	if err != nil {
		return nil, err
	}
	return build(ctx, cfg, s, creds, conn, host)
}

// connectionLabel is target with anything that may hold a credential
// removed: user information first, then a query string and a fragment. User
// information is taken to be everything up to the last "@" after the scheme
// and its leading slashes (a gRPC target may carry it in its authority or in
// its endpoint), and it is removed before the query is cut, because an
// unencoded password may itself contain "?", "#" or "/". It is only a label,
// so a "@" that belonged to a path or a query costs part of the label, never
// a secret.
func connectionLabel(target string) string {
	scheme, rest := "", target
	if i := strings.Index(target, "://"); i >= 0 {
		scheme, rest = target[:i+len("://")], target[i+len("://"):]
	}
	body := strings.TrimLeft(rest, "/")
	slashes := rest[:len(rest)-len(body)]
	if at := strings.LastIndexByte(body, '@'); at >= 0 {
		body = body[at+1:]
	}
	if i := strings.IndexAny(body, "?#"); i >= 0 {
		body = body[:i]
	}
	return scheme + slashes + body
}

// waitReady connects conn and waits until it is ready. It fails as soon as
// the first attempt fails, when timeout passes, or when ctx ends.
func waitReady(ctx context.Context, conn *grpc.ClientConn, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn.Connect()
	for {
		state := conn.GetState()
		switch state {
		case connectivity.Ready:
			return nil
		case connectivity.TransientFailure:
			if err := connectFailure(ctx, conn); err != nil {
				return err
			}
			continue
		case connectivity.Shutdown:
			return errors.New("the connection was shut down")
		}
		if !conn.WaitForStateChange(ctx, state) {
			return fmt.Errorf("no ready connection within %v: %w", timeout, context.Cause(ctx))
		}
	}
}

// connectFailure returns why conn's last connection attempt failed.
//
// gRPC keeps that error only in what it answers a call that cannot be
// placed, so it asks: a fail-fast call on a connection in transient failure
// is refused locally with UNAVAILABLE carrying the dial or handshake error,
// and nothing is sent. The call is the read-only tenant listing, so if the
// connection happens to become ready in between and the call goes out, it
// is harmless; any answer other than UNAVAILABLE then means the connection
// works, and nil is returned so the caller looks at the state again.
func connectFailure(ctx context.Context, conn *grpc.ClientConn) error {
	err := conn.Invoke(ctx, pb.TenantService_ListTenants_FullMethodName,
		&pb.ListTenantsRequest{Page: &pb.PageRequest{Limit: Limit(1)}}, new(pb.ListTenantsResponse))
	st := status.Convert(err)
	if err == nil || st.Code() != codes.Unavailable {
		return nil
	}
	return errors.New(st.Message())
}

// build is the half of construction that has nothing to do with dialing:
// authentication and the generated clients.
func build(ctx context.Context, cfg *config, s settings, creds *auth.Credentials, conn *grpc.ClientConn, host string) (*Client, error) {
	c := &Client{
		conn:           conn,
		docs:           pb.NewDocumentServiceClient(conn),
		graph:          pb.NewGraphServiceClient(conn),
		files:          pb.NewFileServiceClient(conn),
		tenants:        pb.NewTenantServiceClient(conn),
		host:           host,
		requestTimeout: s.requestTimeout,
		maxFileBytes:   s.maxFileBytes,
		logger:         cfg.logger,
	}
	if s.hasMaxRecvMsgSize {
		c.baseCallOpts = append(c.baseCallOpts, grpc.MaxCallRecvMsgSize(s.maxRecvMsgSize))
	}
	if creds == nil {
		cfg.logger.Warn("building rociadb client with auth disabled", "host", host)
		return c, nil
	}

	cfg.logger.Debug("initializing token manager", "host", host)
	tokenHTTP := tokenHTTPClient(s.connectTimeout)
	tokens, err := auth.NewTokenManager(ctx, tokenHTTP, *creds, cfg.logger)
	if err != nil {
		tokenHTTP.CloseIdleConnections()
		return nil, authError("failed to initialize token manager", err)
	}
	c.tokenHTTP = tokenHTTP
	cfg.logger.Debug("starting background token refresh", "host", host,
		"refresh_interval_secs", int64(tokens.RefreshInterval()/time.Second))
	c.tokens = tokens
	c.stopRefresh = tokens.StartRefresh()
	c.baseCallOpts = append(c.baseCallOpts, grpc.PerRPCCredentials(tokens.PerRPCCredentials()))
	return c, nil
}

// tokenHTTPClient is the HTTP client used for the identity provider: the
// connect timeout bounds each dial and a 30-second timeout each request, so
// an identity provider that accepts the connection and never answers cannot
// hang construction or a refresh.
//
// It starts from a copy of http.DefaultTransport, so the program's proxy and
// TLS settings apply, unless the program replaced it with something other
// than an *http.Transport; it then starts from the standard defaults.
func tokenHTTPClient(connectTimeout time.Duration) *http.Client {
	var transport *http.Transport
	if dt, ok := http.DefaultTransport.(*http.Transport); ok {
		transport = dt.Clone()
	} else {
		transport = &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          100,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: time.Second,
		}
	}
	transport.DialContext = (&net.Dialer{Timeout: connectTimeout, KeepAlive: 30 * time.Second}).DialContext
	return &http.Client{Transport: transport, Timeout: tokenHTTPTimeout}
}

// Close stops the background token refresh and, for a client built by
// [New], closes its connection. A client built by [NewWithConn] leaves the
// caller's connection open.
//
// Every call that starts after Close fails with a [KindConnection] error,
// as does [Client.RefreshAuthToken]; a call already in flight ends however
// the closing connection ends it. Close is
// safe to call more than once and from several goroutines; only the first
// call can return an error.
func (c *Client) Close() error {
	var err error
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		if c.stopRefresh != nil {
			c.stopRefresh()
		}
		if c.tokenHTTP != nil {
			// The transport is this client's own: release its idle
			// connections to the identity provider now, not 90 s later.
			c.tokenHTTP.CloseIdleConnections()
		}
		if c.ownsConn {
			if cerr := c.conn.Close(); cerr != nil {
				err = connectionError("failed to close the connection", cerr)
			}
		}
	})
	return err
}

// RefreshAuthToken fetches a new access token now and uses it from the next
// call on.
//
// Every unary call already refreshes and replays once when the server
// answers UNAUTHENTICATED, every streaming call refreshes first when the
// token is about to expire, and a background loop refreshes before expiry,
// so this is only for the out-of-band cases: a token known to be revoked, a
// credential rotation to pick up at once, or a streaming upload that failed
// with UNAUTHENTICATED (a request stream the caller supplied cannot be
// replayed for them). Concurrent refreshes share one request to the
// identity provider.
//
// A failure is a [KindAuth] error and leaves the cached token in place. With
// auth disabled it does nothing and returns nil. After [Client.Close] it
// returns a [KindConnection] error. PERMISSION_DENIED means the
// token lacks a scope; refreshing does not help.
func (c *Client) RefreshAuthToken(ctx context.Context) error {
	if err := c.checkOpen(); err != nil {
		return err
	}
	if c.tokens == nil {
		return nil
	}
	if err := c.tokens.RefreshNow(ctx); err != nil {
		return authError("failed to refresh the auth token", err)
	}
	return nil
}

// InvalidateAuthToken marks the cached token stale without waiting for a new
// one: the background refresh replaces it at once, and the next streaming
// call refreshes it first. It never blocks, so it suits a fire-and-forget
// error handler; use [Client.RefreshAuthToken] to wait for the new token.
// With auth disabled it does nothing.
func (c *Client) InvalidateAuthToken() {
	if c.tokens != nil {
		c.tokens.RequestRefresh()
	}
}

// String reports the host the client was built for and whether auth is
// enabled. It never includes a token or a credential.
func (c *Client) String() string {
	return fmt.Sprintf("rociadb.Client{host: %q, auth_enabled: %t}", c.host, c.tokens != nil)
}

// GoString is [Client.String], so %#v prints no internals either.
func (c *Client) GoString() string { return c.String() }

// callOptions returns the options every call carries: the per-RPC
// credentials when auth is enabled and the decode ceiling when one is set.
// The slice is fresh, so the caller may append to it.
func (c *Client) callOptions() []grpc.CallOption {
	return append(make([]grpc.CallOption, 0, len(c.baseCallOpts)+1), c.baseCallOpts...)
}

// checkOpen returns a [KindConnection] error once [Client.Close] has been
// called.
func (c *Client) checkOpen() error {
	if c.closed.Load() {
		return connectionError("the client is closed", nil)
	}
	return nil
}

// unary issues one unary RPC. Every unary call goes through here.
//
// The request timeout, when one is set, is applied to each attempt as a
// context deadline (which the server also receives). A call answered
// UNAUTHENTICATED with auth enabled is replayed exactly once after a token
// refresh (see [Client.refreshForReplay]); the replay gets a fresh deadline.
// A failure is a [KindStatus] error tagged with op and carrying the call's
// trailing metadata. After [Client.Close] nothing is sent and the result is
// a [KindConnection] error.
func unary[Req, Resp any](c *Client, ctx context.Context, op string, req Req, call func(context.Context, Req, ...grpc.CallOption) (Resp, error)) (Resp, error) {
	return withReplay(c, ctx, op, func() (Resp, error) {
		return attemptUnary(c, ctx, op, req, call)
	})
}

// attemptUnary is one attempt of a unary RPC under the request timeout.
//
// A CANCELLED or DEADLINE_EXCEEDED status that follows the caller's ctx
// ending also satisfies errors.Is against the context's error; the SDK's own
// request timeout does not, because the caller's context has not ended.
func attemptUnary[Req, Resp any](c *Client, ctx context.Context, op string, req Req, call func(context.Context, Req, ...grpc.CallOption) (Resp, error)) (Resp, error) {
	callerCtx := ctx
	if c.requestTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.requestTimeout)
		defer cancel()
	}
	var trailer metadata.MD
	resp, err := call(ctx, req, append(c.callOptions(), grpc.Trailer(&trailer))...)
	if err != nil {
		var zero Resp
		return zero, streamStatusError(callerCtx, op, err, trailer)
	}
	return resp, nil
}

// serverStreaming opens one server-streaming RPC with the same
// refresh-and-replay as [unary] and no request timeout: how long a transfer
// takes is a property of its size and the link, and a deadline meant for a
// round trip would cut a healthy one short. ctx governs the whole stream.
//
// The opening is complete once the server's response headers arrive. A
// server that rejects the call outright sends no headers, only a status, and
// that status is returned here as a [KindStatus] error — replayed once first
// if it is UNAUTHENTICATED — before any message exists, so nothing has been
// consumed. A status that arrives after the headers ends the stream and
// reaches the caller from its Recv.
func serverStreaming[Req any, S grpc.ClientStream](c *Client, ctx context.Context, op string, req Req, open func(context.Context, Req, ...grpc.CallOption) (S, error)) (S, error) {
	return withReplay(c, ctx, op, func() (S, error) {
		return attemptStream(c, ctx, op, req, open)
	})
}

// attemptStream is one attempt at opening a server-streaming RPC.
func attemptStream[Req any, S grpc.ClientStream](c *Client, ctx context.Context, op string, req Req, open func(context.Context, Req, ...grpc.CallOption) (S, error)) (S, error) {
	var zero S
	stream, err := open(ctx, req, c.callOptions()...)
	if err != nil {
		return zero, statusError(op, err, nil)
	}
	// Header blocks until the headers arrive, and returns nil when the
	// stream ended without any: a trailers-only answer. Its status is then
	// what the first RecvMsg returns, without reading a message (there is
	// none); io.EOF means an empty, successful stream.
	if md, _ := stream.Header(); md != nil {
		return stream, nil
	}
	err = stream.RecvMsg(new(emptypb.Empty))
	if err == nil || errors.Is(err, io.EOF) {
		return stream, nil
	}
	return zero, statusError(op, err, stream.Trailer())
}

// withReplay runs attempt, and once more after a token refresh when
// [Client.refreshForReplay] says the failure calls for it.
func withReplay[T any](c *Client, ctx context.Context, op string, attempt func() (T, error)) (T, error) {
	if err := c.checkOpen(); err != nil {
		var zero T
		return zero, err
	}
	resp, err := attempt()
	if err == nil || !c.refreshForReplay(ctx, op, err) {
		return resp, err
	}
	if err := c.checkOpen(); err != nil {
		var zero T
		return zero, err
	}
	return attempt()
}

// refreshForReplay reports whether a call that failed with err should be
// replayed once, refreshing the token first if so. It is the one place the
// "refresh once, then replay once" rule lives; a caller acts on true by
// replaying exactly once and never asks again for the same call.
//
// It is false for anything but an UNAUTHENTICATED status, when auth is
// disabled, when ctx has already ended, and when the refresh itself fails.
// The last case is logged as a warning, because the original
// UNAUTHENTICATED the caller then returns says nothing about why no new
// token could be had. Concurrent refreshes share one request to the
// identity provider.
func (c *Client) refreshForReplay(ctx context.Context, op string, err error) bool {
	if c.tokens == nil || !IsUnauthenticated(err) || ctx.Err() != nil {
		return false
	}
	c.logger.Debug("the server rejected the call as unauthenticated; refreshing the token and retrying once", "operation", op)
	if rerr := c.tokens.RefreshNow(ctx); rerr != nil {
		c.logger.Warn("refreshing the auth token after an UNAUTHENTICATED response failed; returning the original error",
			"operation", op, "error", rerr.Error())
		return false
	}
	return true
}

// refreshBeforeStream refreshes the token before a streaming RPC opens when
// less than five seconds of its lifetime is left, and carries on whatever
// happens. A failure is logged as a warning, not returned: the cached token
// may still be valid, and if it is not, the server's UNAUTHENTICATED reaches
// the caller. With auth disabled, or once ctx has ended, it does nothing:
// a refresh that failed because the caller's ctx ended is no warning, since
// the call itself reports the cancellation.
func (c *Client) refreshBeforeStream(ctx context.Context, op string) {
	if c.tokens == nil || ctx.Err() != nil {
		return
	}
	if err := c.tokens.EnsureFresh(ctx, streamingRefreshMargin); err != nil && ctx.Err() == nil {
		c.logger.Warn("refreshing the auth token before a streaming RPC failed; continuing with the cached token",
			"operation", op, "error", err.Error())
	}
}
