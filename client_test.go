package rociadb_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	rociadb "github.com/RociaDB/rociadb-core-sdk-go/v2"
	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"
	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/testharness"
)

const (
	listTenants = "/rocia.v1.TenantService/ListTenants"
	testClient  = "integration-test-client"
	testSecret  = "unmistakable-client-secret-9f3a7c"
)

// syncBuffer is a bytes.Buffer safe for the concurrent writes of a logger.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// captureLogs returns a debug-level logger writing text records into the
// returned buffer.
func captureLogs() (*slog.Logger, *syncBuffer) {
	buf := &syncBuffer{}
	return slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})), buf
}

// newClient builds a client with New and closes it at the end of the test.
func newClient(t *testing.T, opts ...rociadb.Option) *rociadb.Client {
	t.Helper()
	c, err := rociadb.New(context.Background(), opts...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// authedClient is a client for s authenticating against idp.
func authedClient(t *testing.T, s *testharness.Server, idp *testharness.IdP, opts ...rociadb.Option) *rociadb.Client {
	t.Helper()
	base := []rociadb.Option{
		rociadb.WithHost(s.Addr()),
		rociadb.WithClientCredentials(idp.URL(), testClient, testSecret),
	}
	return newClient(t, append(base, opts...)...)
}

// plainClient is a client for s with auth disabled.
func plainClient(t *testing.T, s *testharness.Server, opts ...rociadb.Option) *rociadb.Client {
	t.Helper()
	base := []rociadb.Option{rociadb.WithHost(s.Addr()), rociadb.WithoutAuth()}
	return newClient(t, append(base, opts...)...)
}

// rawConn dials addr ("http://host:port" or "host:port") in plaintext.
func rawConn(t *testing.T, addr string) *grpc.ClientConn {
	t.Helper()
	cc, err := grpc.NewClient(strings.TrimPrefix(addr, "http://"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return cc
}

// seedTenants registers tenants on s by writing one node under each.
func seedTenants(t *testing.T, s *testharness.Server, tenants ...string) {
	t.Helper()
	graph := pb.NewGraphServiceClient(rawConn(t, s.Addr()))
	for _, tenant := range tenants {
		if _, err := graph.PutNode(context.Background(), &pb.PutNodeRequest{TenantId: tenant, Graph: "g", NodeId: "n", Json: []byte(`{}`)}); err != nil {
			t.Fatalf("seed PutNode(%s): %v", tenant, err)
		}
	}
	s.ClearRequests()
}

func wantKind(t *testing.T, err error, kind rociadb.Kind) *rociadb.Error {
	t.Helper()
	var e *rociadb.Error
	if !errors.As(err, &e) {
		t.Fatalf("error %v (%T) is not an *rociadb.Error", err, err)
	}
	if e.Kind != kind {
		t.Fatalf("kind = %v (%v), want %v", e.Kind, err, kind)
	}
	return e
}

func wantCode(t *testing.T, err error, code codes.Code) *rociadb.Error {
	t.Helper()
	e := wantKind(t, err, rociadb.KindStatus)
	if got, ok := e.Code(); !ok || got != code {
		t.Fatalf("code = %v, %v (%v), want %v", got, ok, err, code)
	}
	return e
}

func authorizations(s *testharness.Server, method string) []string {
	var out []string
	for _, r := range s.Requests(method) {
		out = append(out, r.Authorization)
	}
	return out
}

func equal(a, b []string) bool { return fmt.Sprint(a) == fmt.Sprint(b) }

// refusedAddr returns a loopback address nothing listens on.
func refusedAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	return addr
}

// silentAddr returns a loopback address that accepts connections and never
// says anything.
func silentAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	var mu sync.Mutex
	var held []net.Conn
	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			held = append(held, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		_ = lis.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range held {
			_ = c.Close()
		}
	})
	return lis.Addr().String()
}

func TestInterceptorAttachesTheIdPToken(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	c := authedClient(t, s, idp)
	if idp.Requests() != 1 {
		t.Fatalf("New must fetch the first token, idp saw %d requests", idp.Requests())
	}
	for range 2 {
		if _, err := c.ListTenants(context.Background(), nil, ""); err != nil {
			t.Fatalf("ListTenants: %v", err)
		}
	}
	if got := authorizations(s, listTenants); !equal(got, []string{"Bearer token-1", "Bearer token-1"}) {
		t.Fatalf("authorization headers = %q", got)
	}
	if idp.Requests() != 1 {
		t.Fatalf("a valid token must not be re-fetched per call, idp saw %d", idp.Requests())
	}
	form := idp.Forms()[0]
	if form.Get("grant_type") != "client_credentials" || form.Get("client_id") != testClient {
		t.Fatalf("token request form = %v", form)
	}
}

func TestDisableAuthWarns(t *testing.T) {
	s := testharness.NewServer(t)
	logger, logs := captureLogs()
	c := plainClient(t, s, rociadb.WithLogger(logger))
	if _, err := c.ListTenants(context.Background(), nil, ""); err != nil {
		t.Fatalf("ListTenants: %v", err)
	}
	if got := authorizations(s, listTenants); !equal(got, []string{""}) {
		t.Fatalf("a client with auth disabled must send no authorization header, got %q", got)
	}
	out := logs.String()
	if !strings.Contains(out, "level=WARN") || !strings.Contains(out, "auth disabled") {
		t.Fatalf("WithoutAuth must log a warning, got:\n%s", out)
	}
	if strings.Count(out, "level=WARN") != 1 {
		t.Fatalf("exactly one warning expected, got:\n%s", out)
	}
	if strings.Contains(out, "level=INFO") || strings.Contains(out, "level=ERROR") {
		t.Fatalf("the client must never log at info or error, got:\n%s", out)
	}
}

func TestNewRejectsAHostWithAPath(t *testing.T) {
	s := testharness.NewServer(t)
	_, err := rociadb.New(context.Background(), rociadb.WithHost(s.Addr()+"/v1"), rociadb.WithoutAuth())
	e := wantKind(t, err, rociadb.KindConfig)
	if !strings.Contains(e.Error(), "/v1") {
		t.Fatalf("the message must name the path, got %q", e.Error())
	}
}

func TestZeroTimeoutsRefused(t *testing.T) {
	for name, opt := range map[string]rociadb.Option{
		"connect timeout": rociadb.WithConnectTimeout(0),
		"request timeout": rociadb.WithRequestTimeout(0),
		"max file bytes":  rociadb.WithMaxFileBytes(0),
	} {
		t.Run(name, func(t *testing.T) {
			idp := testharness.NewIdP(t)
			start := time.Now()
			_, err := rociadb.New(context.Background(),
				rociadb.WithHost("http://"+silentAddr(t)),
				rociadb.WithClientCredentials(idp.URL(), testClient, testSecret),
				opt)
			wantKind(t, err, rociadb.KindConfig)
			if time.Since(start) > time.Second {
				t.Fatalf("a configuration error must be reported before dialing, took %v", time.Since(start))
			}
			if idp.Requests() != 0 {
				t.Fatal("a configuration error must be reported before any token fetch")
			}

			_, err = rociadb.NewWithConn(context.Background(), rawConn(t, silentAddr(t)),
				rociadb.WithClientCredentials(idp.URL(), testClient, testSecret), opt)
			wantKind(t, err, rociadb.KindConfig)
			if idp.Requests() != 0 {
				t.Fatal("NewWithConn must validate before any token fetch")
			}
		})
	}
}

func TestCredentialsFromEnv(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	t.Setenv("AUTH_TOKEN_URL", idp.URL())
	t.Setenv("AUTH_CLIENT_ID", "env-client")
	t.Setenv("AUTH_CLIENT_SECRET", "env-secret")

	c := newClient(t, rociadb.WithHost(s.Addr()))
	if _, err := c.ListTenants(context.Background(), nil, ""); err != nil {
		t.Fatalf("ListTenants: %v", err)
	}
	if idp.Requests() != 1 || idp.Forms()[0].Get("client_id") != "env-client" || idp.Forms()[0].Get("client_secret") != "env-secret" {
		t.Fatalf("the credentials must come from the environment, got %v", idp.Forms())
	}
	if got := authorizations(s, listTenants); !equal(got, []string{"Bearer token-1"}) {
		t.Fatalf("authorization headers = %q", got)
	}
}

func TestMissingEnvNamesVariable(t *testing.T) {
	vars := []string{"AUTH_TOKEN_URL", "AUTH_CLIENT_ID", "AUTH_CLIENT_SECRET"}
	for i, missing := range vars {
		t.Run(missing, func(t *testing.T) {
			for _, v := range vars {
				t.Setenv(v, "value")
			}
			// Every variable before the missing one is set; the missing one
			// and the rest are unset, so the first unset one is named.
			for _, v := range vars[i:] {
				_ = os.Unsetenv(v)
			}
			start := time.Now()
			_, err := rociadb.New(context.Background(), rociadb.WithHost("http://"+silentAddr(t)))
			e := wantKind(t, err, rociadb.KindConfig)
			if !strings.Contains(e.Error(), missing) {
				t.Fatalf("the message must name %s, got %q", missing, e.Error())
			}
			if time.Since(start) > time.Second {
				t.Fatalf("missing credentials must be reported before dialing, took %v", time.Since(start))
			}
		})
	}
}

func TestNewReportsAnAuthErrorWhenTheIdPRejects(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	idp.FailNext(1, 500)
	_, err := rociadb.New(context.Background(),
		rociadb.WithHost(s.Addr()),
		rociadb.WithClientCredentials(idp.URL(), testClient, testSecret))
	e := wantKind(t, err, rociadb.KindAuth)
	if !strings.Contains(e.Error(), "token") {
		t.Fatalf("the message must name the step that failed, got %q", e.Error())
	}
	if strings.Contains(e.Error(), idp.URL()) || strings.Contains(e.Error(), testSecret) {
		t.Fatalf("the error must not carry the token URL or the secret, got %q", e.Error())
	}
}

func TestConnectFailure(t *testing.T) {
	start := time.Now()
	_, err := rociadb.New(context.Background(),
		rociadb.WithHost("http://"+refusedAddr(t)),
		rociadb.WithoutAuth(),
		rociadb.WithConnectTimeout(2*time.Second))
	e := wantKind(t, err, rociadb.KindConnection)
	if !strings.Contains(e.Error(), "refused") {
		t.Fatalf("the cause must say the connection was refused, got %q", e.Error())
	}
	if took := time.Since(start); took > 3*time.Second {
		t.Fatalf("a refused dial must fail within the connect timeout, took %v", took)
	}
}

func TestConnectTimeoutAgainstASilentHost(t *testing.T) {
	start := time.Now()
	_, err := rociadb.New(context.Background(),
		rociadb.WithHost("http://"+silentAddr(t)),
		rociadb.WithoutAuth(),
		rociadb.WithConnectTimeout(200*time.Millisecond))
	wantKind(t, err, rociadb.KindConnection)
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("the connect timeout must bound the dial, took %v", took)
	}
}

func TestNewHonoursTheCallerContextWhileDialing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := rociadb.New(ctx, rociadb.WithHost("http://"+silentAddr(t)), rociadb.WithoutAuth())
	e := wantKind(t, err, rociadb.KindConnection)
	if !errors.Is(e, context.DeadlineExceeded) {
		t.Fatalf("the cause must be the caller's context, got %v", e)
	}
}

func TestHTTPSHostUsesTLS(t *testing.T) {
	// The harness speaks plaintext, so a TLS handshake against it fails.
	s := testharness.NewServer(t)
	_, err := rociadb.New(context.Background(),
		rociadb.WithHost(strings.Replace(s.Addr(), "http://", "https://", 1)),
		rociadb.WithoutAuth(),
		rociadb.WithConnectTimeout(2*time.Second))
	wantKind(t, err, rociadb.KindConnection)
}

func TestHTTPHostStaysPlaintextWithATLSConfig(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s, rociadb.WithTLSConfig(&tls.Config{MinVersion: tls.VersionTLS13}))
	if _, err := c.ListTenants(context.Background(), nil, ""); err != nil {
		t.Fatalf("an http host must stay plaintext whatever the TLS configuration: %v", err)
	}
}

// tenantsOnly is a TenantService serving a fixed list.
type tenantsOnly struct {
	pb.UnimplementedTenantServiceServer
}

func (tenantsOnly) ListTenants(context.Context, *pb.ListTenantsRequest) (*pb.ListTenantsResponse, error) {
	return &pb.ListTenantsResponse{TenantIds: []string{"over-tls"}}, nil
}

// tlsServer starts a TLS gRPC server with a fresh self-signed certificate
// for 127.0.0.1 and returns its address and a pool that accepts it.
func tlsServer(t *testing.T) (addr string, roots *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "rociadb-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	roots = x509.NewCertPool()
	roots.AddCert(cert)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer(grpc.Creds(credentials.NewServerTLSFromCert(&tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key})))
	pb.RegisterTenantServiceServer(srv, tenantsOnly{})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String(), roots
}

func TestTLSConfigIsUsedForAnHTTPSHost(t *testing.T) {
	addr, roots := tlsServer(t)

	// The system roots do not accept the test certificate.
	_, err := rociadb.New(context.Background(), rociadb.WithHost("https://"+addr), rociadb.WithoutAuth(),
		rociadb.WithConnectTimeout(2*time.Second))
	e := wantKind(t, err, rociadb.KindConnection)
	if !strings.Contains(e.Error(), "certificate") {
		t.Fatalf("the cause must name the certificate problem, got %q", e.Error())
	}

	c := newClient(t, rociadb.WithHost("https://"+addr), rociadb.WithoutAuth(),
		rociadb.WithTLSConfig(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}))
	page, err := c.ListTenants(context.Background(), nil, "")
	if err != nil {
		t.Fatalf("ListTenants over TLS: %v", err)
	}
	if !equal(page.Items, []string{"over-tls"}) {
		t.Fatalf("items = %q", page.Items)
	}
}

func TestKeepAliveClientWorks(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s, rociadb.WithKeepAlive(30*time.Second, 5*time.Second))
	if _, err := c.ListTenants(context.Background(), nil, ""); err != nil {
		t.Fatalf("ListTenants: %v", err)
	}
}

func TestUnauthenticatedRetriedOnce(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	c := authedClient(t, s, idp)
	s.RequireToken("token-2")

	if _, err := c.ListTenants(context.Background(), nil, ""); err != nil {
		t.Fatalf("the replayed call must succeed transparently: %v", err)
	}
	if idp.Requests() != 2 {
		t.Fatalf("exactly one refresh expected, idp saw %d requests", idp.Requests())
	}
	if got := authorizations(s, listTenants); !equal(got, []string{"Bearer token-1", "Bearer token-2"}) {
		t.Fatalf("the replay must carry the new token, got %q", got)
	}
}

func TestUnauthenticatedTwiceSurfaces(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	c := authedClient(t, s, idp)
	s.FailNext(listTenants, 2, codes.Unauthenticated, "rejected")

	_, err := c.ListTenants(context.Background(), nil, "")
	if !rociadb.IsUnauthenticated(err) {
		t.Fatalf("want UNAUTHENTICATED, got %v", err)
	}
	if e := wantKind(t, err, rociadb.KindStatus); e.Reason() != "unauthenticated" {
		t.Fatalf("Reason() = %q, want unauthenticated", e.Reason())
	}
	if idp.Requests() != 2 {
		t.Fatalf("the token is refreshed exactly once, idp saw %d", idp.Requests())
	}
	if n := s.CallCount(listTenants); n != 2 {
		t.Fatalf("the call is replayed exactly once, server saw %d", n)
	}
}

func TestFailedRefreshReturnsTheOriginalUnauthenticated(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	logger, logs := captureLogs()
	c := authedClient(t, s, idp, rociadb.WithLogger(logger))
	s.FailNext(listTenants, 1, codes.Unauthenticated, "rejected")
	idp.FailNext(1, 500)

	_, err := c.ListTenants(context.Background(), nil, "")
	if !rociadb.IsUnauthenticated(err) {
		t.Fatalf("the original UNAUTHENTICATED must come back, got %v", err)
	}
	if idp.Requests() != 2 {
		t.Fatalf("the refresh must be attempted once, idp saw %d", idp.Requests())
	}
	if n := s.CallCount(listTenants); n != 1 {
		t.Fatalf("a call must not be replayed without a new token, server saw %d", n)
	}
	out := logs.String()
	if !strings.Contains(out, "level=WARN") || !strings.Contains(out, "UNAUTHENTICATED") {
		t.Fatalf("the failed refresh must be a warning, got:\n%s", out)
	}
	if strings.Contains(out, idp.URL()) || strings.Contains(out, testSecret) || strings.Contains(out, testClient) || strings.Contains(out, "token-1") {
		t.Fatalf("the logs must not carry a credential, got:\n%s", out)
	}
}

func TestNoReplayWithAuthDisabled(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	s.FailNext(listTenants, 1, codes.Unauthenticated, "rejected")
	_, err := c.ListTenants(context.Background(), nil, "")
	if !rociadb.IsUnauthenticated(err) {
		t.Fatalf("want UNAUTHENTICATED, got %v", err)
	}
	if n := s.CallCount(listTenants); n != 1 {
		t.Fatalf("with auth disabled nothing is replayed, server saw %d", n)
	}
}

func TestOtherCodesAreNotReplayed(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	c := authedClient(t, s, idp)
	s.FailNext(listTenants, 1, codes.PermissionDenied, "no scope")
	_, err := c.ListTenants(context.Background(), nil, "")
	if !rociadb.IsPermissionDenied(err) {
		t.Fatalf("want PERMISSION_DENIED, got %v", err)
	}
	if idp.Requests() != 1 || s.CallCount(listTenants) != 1 {
		t.Fatalf("PERMISSION_DENIED must not refresh or replay: idp %d, calls %d", idp.Requests(), s.CallCount(listTenants))
	}
}

func TestStatusErrorCarriesOpAndReason(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	s.FailNextWithReason(listTenants, 1, codes.FailedPrecondition, "purging", "tenant_purging")
	_, err := c.ListTenants(context.Background(), nil, "")
	e := wantCode(t, err, codes.FailedPrecondition)
	if e.Reason() != "tenant_purging" {
		t.Fatalf("Reason() = %q", e.Reason())
	}
	if !strings.HasPrefix(e.Error(), "failed to list tenants: ") {
		t.Fatalf("the operation must be named, got %q", e.Error())
	}
}

func TestRequestTimeoutApplies(t *testing.T) {
	s := testharness.NewServer(t)
	s.Delay(listTenants, 200*time.Millisecond)
	c := plainClient(t, s, rociadb.WithRequestTimeout(50*time.Millisecond))
	start := time.Now()
	_, err := c.ListTenants(context.Background(), nil, "")
	e := wantCode(t, err, codes.DeadlineExceeded)
	if took := time.Since(start); took > 190*time.Millisecond {
		t.Fatalf("the deadline must fire promptly, took %v", took)
	}
	if !strings.Contains(e.Error(), "failed to list tenants") {
		t.Fatalf("the operation must be named, got %q", e.Error())
	}
	if e.Reason() != "" {
		t.Fatalf("a client-side deadline carries no server reason, got %q", e.Reason())
	}
	if e.Status() == nil {
		t.Fatal("the raw status must be reachable")
	}
}

func TestRequestTimeoutLeavesAFastCallAlone(t *testing.T) {
	s := testharness.NewServer(t)
	s.Delay(listTenants, 20*time.Millisecond)
	c := plainClient(t, s, rociadb.WithRequestTimeout(5*time.Second))
	if _, err := c.ListTenants(context.Background(), nil, ""); err != nil {
		t.Fatalf("a call well inside the deadline must succeed: %v", err)
	}
}

func TestRequestTimeoutIsPerAttempt(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	c := authedClient(t, s, idp, rociadb.WithRequestTimeout(time.Second))
	s.RequireToken("token-2")
	release := idp.Hold()
	go func() {
		// Hold the refresh for most of the first attempt's budget: a retry
		// that inherited what was left would be born nearly expired.
		time.Sleep(600 * time.Millisecond)
		release()
	}()
	s.Delay(listTenants, 700*time.Millisecond)
	if _, err := c.ListTenants(context.Background(), nil, ""); err != nil {
		t.Fatalf("the retry must get a fresh deadline: %v", err)
	}
}

func TestRequestTimeoutAgainstASilentHost(t *testing.T) {
	c, err := rociadb.NewWithConn(context.Background(), rawConn(t, silentAddr(t)),
		rociadb.WithoutAuth(), rociadb.WithRequestTimeout(150*time.Millisecond))
	if err != nil {
		t.Fatalf("NewWithConn: %v", err)
	}
	defer c.Close()
	start := time.Now()
	_, err = c.ListTenants(context.Background(), rociadb.Limit(1), "")
	wantCode(t, err, codes.DeadlineExceeded)
	if took := time.Since(start); took > time.Second {
		t.Fatalf("the deadline must fire promptly, took %v", took)
	}
}

func TestCallerContextCancel(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	release := s.Hold(listTenants)
	defer release()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := c.ListTenants(ctx, nil, "")
		done <- err
	}()
	for s.CallCount(listTenants) == 0 {
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		wantCode(t, err, codes.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("cancelling the caller's context must end the call")
	}
}

func TestCallerDeadlineApplies(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	release := s.Hold(listTenants)
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := c.ListTenants(ctx, nil, "")
	wantCode(t, err, codes.DeadlineExceeded)
}

func TestTransportFailureAfterBuildIsAStatus(t *testing.T) {
	c, err := rociadb.NewWithConn(context.Background(), rawConn(t, refusedAddr(t)), rociadb.WithoutAuth())
	if err != nil {
		t.Fatalf("NewWithConn: %v", err)
	}
	defer c.Close()
	_, err = c.ListTenants(context.Background(), nil, "")
	wantCode(t, err, codes.Unavailable)
}

func TestNewWithConnDoesNotClose(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	conn := rawConn(t, s.Addr())
	c, err := rociadb.NewWithConn(context.Background(), conn,
		rociadb.WithClientCredentials(idp.URL(), testClient, testSecret))
	if err != nil {
		t.Fatalf("NewWithConn: %v", err)
	}
	if idp.Requests() != 1 {
		t.Fatalf("NewWithConn must fetch the first token, idp saw %d", idp.Requests())
	}
	if _, err := c.ListTenants(context.Background(), nil, ""); err != nil {
		t.Fatalf("ListTenants: %v", err)
	}
	if got := authorizations(s, listTenants); !equal(got, []string{"Bearer token-1"}) {
		t.Fatalf("NewWithConn must attach the token, got %q", got)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := pb.NewTenantServiceClient(conn).ListTenants(context.Background(), &pb.ListTenantsRequest{}); err != nil {
		t.Fatalf("the caller's connection must still be usable after Close: %v", err)
	}
}

func TestNewWithConnSkipsHostValidation(t *testing.T) {
	s := testharness.NewServer(t)
	logger, logs := captureLogs()
	c, err := rociadb.NewWithConn(context.Background(), rawConn(t, s.Addr()),
		rociadb.WithHost("http://user:hunter2@127.0.0.1:1/a/path?token=s3cr3t#frag"), rociadb.WithoutAuth(), rociadb.WithLogger(logger))
	if err != nil {
		t.Fatalf("NewWithConn must not validate the host: %v", err)
	}
	defer c.Close()
	// The label is kept, but cleaned of anything that may be a credential.
	if got := c.String(); got != `rociadb.Client{host: "http://127.0.0.1:1/a/path", auth_enabled: false}` {
		t.Fatalf("String() = %q", got)
	}
	out := logs.String()
	for _, secret := range []string{"hunter2", "user", "s3cr3t", "frag"} {
		if strings.Contains(out, secret) {
			t.Fatalf("the logs carry %q:\n%s", secret, out)
		}
	}
	if !strings.Contains(out, "host=http://127.0.0.1:1/a/path") {
		t.Fatalf("the cleaned label must still be logged:\n%s", out)
	}
}

func TestNewWithConnCleansTheConnectionTarget(t *testing.T) {
	s := testharness.NewServer(t)
	cc, err := grpc.NewClient("passthrough:///user:hunter2@"+strings.TrimPrefix(s.Addr(), "http://"),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	c, err := rociadb.NewWithConn(context.Background(), cc, rociadb.WithoutAuth())
	if err != nil {
		t.Fatalf("NewWithConn: %v", err)
	}
	defer c.Close()
	if got := c.String(); strings.Contains(got, "hunter2") || !strings.Contains(got, "passthrough:///127.0.0.1:") {
		t.Fatalf("String() = %q", got)
	}
}

func TestNewWithConnRefusesANilConn(t *testing.T) {
	_, err := rociadb.NewWithConn(context.Background(), nil, rociadb.WithoutAuth())
	wantKind(t, err, rociadb.KindConfig)
}

func TestCloseTwiceAndUseAfterClose(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	c, err := rociadb.New(context.Background(),
		rociadb.WithHost(s.Addr()),
		rociadb.WithClientCredentials(idp.URL(), testClient, testSecret))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close must return nil, got %v", err)
	}
	_, err = c.ListTenants(context.Background(), nil, "")
	wantKind(t, err, rociadb.KindConnection)
	if n := s.CallCount(listTenants); n != 0 {
		t.Fatalf("a closed client must send nothing, server saw %d", n)
	}
	wantKind(t, c.RefreshAuthToken(context.Background()), rociadb.KindConnection)
	if idp.Requests() != 1 {
		t.Fatalf("a closed client must not refresh, idp saw %d", idp.Requests())
	}
	c.InvalidateAuthToken() // must not panic or block
}

func TestNoReplayAfterClose(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	c, err := rociadb.New(context.Background(),
		rociadb.WithHost(s.Addr()),
		rociadb.WithClientCredentials(idp.URL(), testClient, testSecret))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	s.FailNext(listTenants, 1, codes.Unauthenticated, "rejected")
	release := idp.Hold()
	defer release()
	done := make(chan error, 1)
	go func() {
		_, err := c.ListTenants(context.Background(), nil, "")
		done <- err
	}()
	for idp.Requests() < 2 {
		time.Sleep(time.Millisecond)
	}
	// The refresh the rejection triggered is in flight; close, then let it
	// finish. The replay must not go out on a closed client.
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	release()
	select {
	case err := <-done:
		wantKind(t, err, rociadb.KindConnection)
	case <-time.After(5 * time.Second):
		t.Fatal("the call never returned")
	}
	if n := s.CallCount(listTenants); n != 1 {
		t.Fatalf("no replay may be sent after Close, server saw %d calls", n)
	}
}

// roundTripperFunc is an http.RoundTripper that is not an *http.Transport.
type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestAReplacedDefaultTransportIsTolerated(t *testing.T) {
	original := http.DefaultTransport
	http.DefaultTransport = roundTripperFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("the replaced default transport must not be used")
	})
	t.Cleanup(func() { http.DefaultTransport = original })

	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	c := authedClient(t, s, idp)
	if _, err := c.ListTenants(context.Background(), nil, ""); err != nil {
		t.Fatalf("ListTenants: %v", err)
	}
	if idp.Requests() != 1 {
		t.Fatalf("the token must be fetched with the client's own transport, idp saw %d", idp.Requests())
	}

	viaConn, err := rociadb.NewWithConn(context.Background(), rawConn(t, s.Addr()),
		rociadb.WithClientCredentials(idp.URL(), testClient, testSecret))
	if err != nil {
		t.Fatalf("NewWithConn: %v", err)
	}
	_ = viaConn.Close()
}

func TestHostIsNotLoggedBeforeValidation(t *testing.T) {
	logger, logs := captureLogs()
	_, err := rociadb.New(context.Background(), rociadb.WithHost("http://user:hunter2@127.0.0.1:1"),
		rociadb.WithoutAuth(), rociadb.WithLogger(logger))
	e := wantKind(t, err, rociadb.KindConfig)
	if strings.Contains(e.Error(), "hunter2") || strings.Contains(logs.String(), "hunter2") {
		t.Fatalf("a credential in the host leaked: error %q, logs %q", e.Error(), logs.String())
	}
}

func TestCloseIsSafeConcurrently(t *testing.T) {
	s := testharness.NewServer(t)
	c, err := rociadb.New(context.Background(), rociadb.WithHost(s.Addr()), rociadb.WithoutAuth())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(2)
		go func() { defer wg.Done(); _ = c.Close() }()
		go func() {
			defer wg.Done()
			_, err := c.ListTenants(context.Background(), nil, "")
			var e *rociadb.Error
			if err != nil && !errors.As(err, &e) {
				t.Errorf("a call racing Close must fail with an *Error, got %T", err)
			}
		}()
	}
	wg.Wait()
}

func TestConcurrentCallsDuringRefresh(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	c := authedClient(t, s, idp)
	accepted := make([]string, 0, 500)
	for i := 2; i <= 500; i++ {
		accepted = append(accepted, fmt.Sprintf("token-%d", i))
	}
	s.RequireToken(accepted...)

	const callers = 100
	const invalidations = 20
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := c.ListTenants(context.Background(), nil, ""); err != nil {
				errs <- err
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range invalidations {
			c.InvalidateAuthToken()
			time.Sleep(time.Millisecond)
		}
	}()
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("a call during a refresh must succeed after its replay: %v", err)
	}
	// One initial fetch, at most one refresh per rejected caller, and at
	// most one background refresh per invalidation: no caller loops.
	if n := idp.Requests(); n > 1+callers+invalidations {
		t.Fatalf("token fetches = %d, want at most %d", n, 1+callers+invalidations)
	}
	if n := s.CallCount(listTenants); n > 2*callers {
		t.Fatalf("server calls = %d, want at most %d (one replay each)", n, 2*callers)
	}
}

func TestRefreshAuthTokenFetchesANewToken(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	c := authedClient(t, s, idp)
	if _, err := c.ListTenants(context.Background(), nil, ""); err != nil {
		t.Fatalf("ListTenants: %v", err)
	}
	if err := c.RefreshAuthToken(context.Background()); err != nil {
		t.Fatalf("RefreshAuthToken: %v", err)
	}
	if idp.Requests() != 2 {
		t.Fatalf("idp saw %d requests, want 2", idp.Requests())
	}
	if _, err := c.ListTenants(context.Background(), nil, ""); err != nil {
		t.Fatalf("ListTenants: %v", err)
	}
	if got := authorizations(s, listTenants); !equal(got, []string{"Bearer token-1", "Bearer token-2"}) {
		t.Fatalf("authorization headers = %q", got)
	}
}

func TestRefreshAuthTokenFailureKeepsTheCachedToken(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	c := authedClient(t, s, idp)
	idp.FailNext(1, 503)
	err := c.RefreshAuthToken(context.Background())
	e := wantKind(t, err, rociadb.KindAuth)
	host := strings.TrimSuffix(strings.TrimPrefix(idp.URL(), "http://"), "/token")
	if strings.Contains(e.Error(), host) || strings.Contains(fmt.Sprintf("%#v", e), host) {
		t.Fatalf("a failed refresh must not name the token endpoint, got %q", e.Error())
	}
	if _, err := c.ListTenants(context.Background(), nil, ""); err != nil {
		t.Fatalf("the cached token must still be usable: %v", err)
	}
	if got := authorizations(s, listTenants); !equal(got, []string{"Bearer token-1"}) {
		t.Fatalf("authorization headers = %q", got)
	}
}

func TestRefreshAndInvalidateWithAuthDisabled(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	if err := c.RefreshAuthToken(context.Background()); err != nil {
		t.Fatalf("RefreshAuthToken must be a no-op with auth disabled, got %v", err)
	}
	c.InvalidateAuthToken()
}

func TestInvalidateAuthTokenWakesTheBackgroundRefresh(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	c := authedClient(t, s, idp)
	start := time.Now()
	c.InvalidateAuthToken()
	if took := time.Since(start); took > 100*time.Millisecond {
		t.Fatalf("InvalidateAuthToken must not wait for the refresh, took %v", took)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := c.ListTenants(context.Background(), nil, ""); err != nil {
			t.Fatalf("ListTenants: %v", err)
		}
		got := authorizations(s, listTenants)
		if got[len(got)-1] == "Bearer token-2" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the background refresh never installed token-2; headers %q", got)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestMaxDecodingMessageSizeApplies(t *testing.T) {
	s := testharness.NewServer(t)
	seedTenants(t, s, "tenant-with-a-long-identifier-1", "tenant-with-a-long-identifier-2")

	c := plainClient(t, s, rociadb.WithMaxDecodingMessageSize(16))
	_, err := c.ListTenants(context.Background(), nil, "")
	wantCode(t, err, codes.ResourceExhausted)

	viaConn, err := rociadb.NewWithConn(context.Background(), rawConn(t, s.Addr()),
		rociadb.WithoutAuth(), rociadb.WithMaxDecodingMessageSize(16))
	if err != nil {
		t.Fatalf("NewWithConn: %v", err)
	}
	defer viaConn.Close()
	_, err = viaConn.ListTenants(context.Background(), nil, "")
	wantCode(t, err, codes.ResourceExhausted)

	roomy := plainClient(t, s, rociadb.WithMaxDecodingMessageSize(1<<20))
	if _, err := roomy.ListTenants(context.Background(), nil, ""); err != nil {
		t.Fatalf("a large enough ceiling must decode: %v", err)
	}
}

func TestClientStringRedacts(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	c := authedClient(t, s, idp)
	for _, rendered := range []string{c.String(), fmt.Sprintf("%v", c), fmt.Sprintf("%+v", c), fmt.Sprintf("%#v", c)} {
		if !strings.Contains(rendered, s.Addr()) {
			t.Errorf("the rendering must name the host, got %q", rendered)
		}
		if !strings.Contains(rendered, "auth_enabled: true") {
			t.Errorf("the rendering must say auth is on, got %q", rendered)
		}
		for _, secret := range []string{testSecret, testClient, idp.URL(), "token-1"} {
			if strings.Contains(rendered, secret) {
				t.Errorf("the rendering must not contain %q, got %q", secret, rendered)
			}
		}
	}
	logger, logs := captureLogs()
	logger.Info("client", "client", c)
	if out := logs.String(); strings.Contains(out, testSecret) || strings.Contains(out, "token-1") {
		t.Fatalf("logging the client must not leak a credential, got %q", out)
	}
}

func TestDebugLogsNeverCarryCredentials(t *testing.T) {
	idp := testharness.NewIdP(t)
	s := testharness.NewServer(t)
	logger, logs := captureLogs()
	c := authedClient(t, s, idp, rociadb.WithLogger(logger))
	s.RequireToken("token-2")
	if _, err := c.ListTenants(context.Background(), nil, ""); err != nil {
		t.Fatalf("ListTenants: %v", err)
	}
	out := logs.String()
	if !strings.Contains(out, "level=DEBUG") {
		t.Fatalf("the client must log at debug, got:\n%s", out)
	}
	for _, secret := range []string{testSecret, testClient, idp.URL(), "token-1", "token-2"} {
		if strings.Contains(out, secret) {
			t.Fatalf("the logs must not contain %q, got:\n%s", secret, out)
		}
	}
	for _, line := range strings.Split(out, "\n") {
		// The token manager warns on every fetch from the mock's http URL.
		if strings.Contains(line, "level=WARN") && strings.Contains(line, "non-https token_url") {
			continue
		}
		if strings.Contains(line, "level=WARN") || strings.Contains(line, "level=INFO") || strings.Contains(line, "level=ERROR") {
			t.Fatalf("a successful replay logs at debug only, got:\n%s", out)
		}
	}
}

func TestCallerCancelSatisfiesContextCanceled(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	release := s.Hold(listTenants)
	defer release()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := c.ListTenants(ctx, nil, "")
		done <- err
	}()
	for s.CallCount(listTenants) == 0 {
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		wantCode(t, err, codes.Canceled)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("a call the caller cancelled must satisfy errors.Is(context.Canceled): %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancelling the caller's context must end the call")
	}
}

func TestCallerDeadlineSatisfiesContextDeadlineExceeded(t *testing.T) {
	s := testharness.NewServer(t)
	c := plainClient(t, s)
	release := s.Hold(listTenants)
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := c.ListTenants(ctx, nil, "")
	wantCode(t, err, codes.DeadlineExceeded)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a call that hit the caller's deadline must satisfy errors.Is(context.DeadlineExceeded): %v", err)
	}
}

func TestRequestTimeoutDoesNotSatisfyAContextError(t *testing.T) {
	s := testharness.NewServer(t)
	s.Delay(listTenants, 200*time.Millisecond)
	c := plainClient(t, s, rociadb.WithRequestTimeout(50*time.Millisecond))
	_, err := c.ListTenants(context.Background(), nil, "")
	wantCode(t, err, codes.DeadlineExceeded)
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		t.Fatalf("the SDK's own request timeout is not the caller's context ending: %v", err)
	}
}
