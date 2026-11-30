package rociadb

import (
	"crypto/tls"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/auth"
)

func wantKind(t *testing.T, err error, kind Kind) *Error {
	t.Helper()
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("error %v (%T) is not an *Error", err, err)
	}
	if e.Kind != kind {
		t.Fatalf("kind = %v (%v), want %v", e.Kind, err, kind)
	}
	return e
}

func TestHostValidation(t *testing.T) {
	for _, tc := range []struct {
		host    string
		mention string
	}{
		{host: "db:50051", mention: "http:// or https://"},
		{host: "https://h/path", mention: "/path"},
		{host: "https://h?q", mention: "query"},
		{host: "https://h?", mention: "query"},
		{host: "http://127.0.0.1:50051#note", mention: "fragment"},
		{host: "ftp://h", mention: "http:// or https://"},
		{host: "", mention: "no scheme"},
		{host: "http://", mention: "name a host"},
		{host: "127.0.0.1:50051", mention: "parse"},
		{host: "http://alice:hunter2@h:50051", mention: "user information"},
		{host: "https://s3cr3t-token@h", mention: "user information"},
		{host: "alice:hunter2@h", mention: "http:// or https://"},
		{host: "http://h:0", mention: "port"},
		{host: "http://h:65536", mention: "port"},
		{host: "http://h:99999999999", mention: "port"},
		{host: "http://h:abc", mention: "parse"},
	} {
		t.Run(tc.host, func(t *testing.T) {
			_, _, err := parseHost(tc.host)
			e := wantKind(t, err, KindConfig)
			msg := e.Error()
			if !strings.Contains(msg, tc.mention) {
				t.Fatalf("error %q does not mention %q", msg, tc.mention)
			}
			if tc.host != "" && strings.Contains(msg, tc.host) {
				t.Fatalf("error %q must not quote the host", msg)
			}
			for _, secret := range []string{"hunter2", "s3cr3t-token", "alice"} {
				if strings.Contains(msg, secret) {
					t.Fatalf("error %q leaks %q", msg, secret)
				}
			}
		})
	}
}

func TestHostValidationAccepts(t *testing.T) {
	for _, tc := range []struct {
		host   string
		target string
		secure bool
	}{
		{"http://127.0.0.1:50051", "127.0.0.1:50051", false},
		{"http://127.0.0.1:50051/", "127.0.0.1:50051", false},
		{"https://db.example.com:8443", "db.example.com:8443", true},
		{"https://db.example.com", "db.example.com:443", true},
		{"http://db.example.com", "db.example.com:80", false},
		{"HTTP://db.example.com", "db.example.com:80", false},
		{"http://[::1]:50051", "[::1]:50051", false},
		{"http://h:65535", "h:65535", false},
		{"https://h:1", "h:1", true},
	} {
		t.Run(tc.host, func(t *testing.T) {
			target, secure, err := parseHost(tc.host)
			if err != nil {
				t.Fatalf("parseHost: %v", err)
			}
			if target != tc.target || secure != tc.secure {
				t.Fatalf("parseHost = %q, %v, want %q, %v", target, secure, tc.target, tc.secure)
			}
		})
	}
}

func TestDefaults(t *testing.T) {
	cfg := newConfig(nil)
	if cfg.host != "http://127.0.0.1:50051" {
		t.Fatalf("default host = %q", cfg.host)
	}
	if cfg.authDisabled || cfg.creds != nil {
		t.Fatal("auth must be enabled and read from the environment by default")
	}
	if cfg.tlsConfig != nil || cfg.keepAlive != nil || cfg.maxDecodingMessageSize != nil {
		t.Fatal("TLS, keep-alive and the decode ceiling must be unset by default")
	}
	if cfg.logger == nil {
		t.Fatal("the default logger must not be nil")
	}
	s, err := cfg.resolveTransport()
	if err != nil {
		t.Fatalf("resolveTransport: %v", err)
	}
	if s.connectTimeout != 10*time.Second {
		t.Fatalf("default connect timeout = %v, want 10s", s.connectTimeout)
	}
	if s.requestTimeout != 0 {
		t.Fatalf("there must be no default request timeout, got %v", s.requestTimeout)
	}
	if s.maxFileBytes != 5368709120 {
		t.Fatalf("default max file bytes = %d, want 5 GiB", s.maxFileBytes)
	}
}

func TestOptionsAreStoredUnvalidated(t *testing.T) {
	tlsCfg := &tls.Config{ServerName: "db"}
	cfg := newConfig([]Option{
		WithHost("http://example.invalid:1/a/path"),
		WithConnectTimeout(0),
		WithRequestTimeout(0),
		WithTLSConfig(tlsCfg),
		WithKeepAlive(30*time.Second, 5*time.Second),
		WithMaxDecodingMessageSize(16 << 20),
		WithMaxFileBytes(0),
		WithLogger(nil),
	})
	if cfg.host != "http://example.invalid:1/a/path" {
		t.Fatalf("host = %q", cfg.host)
	}
	if cfg.connectTimeout == nil || *cfg.connectTimeout != 0 {
		t.Fatal("a zero connect timeout must be stored as given")
	}
	if cfg.requestTimeout == nil || *cfg.requestTimeout != 0 {
		t.Fatal("a zero request timeout must be stored as given")
	}
	if cfg.tlsConfig != tlsCfg {
		t.Fatal("the TLS configuration must be stored")
	}
	if cfg.keepAlive == nil || cfg.keepAlive.interval != 30*time.Second || cfg.keepAlive.timeout != 5*time.Second {
		t.Fatalf("keep-alive = %+v", cfg.keepAlive)
	}
	if cfg.maxDecodingMessageSize == nil || *cfg.maxDecodingMessageSize != 16<<20 {
		t.Fatal("the decode ceiling must be stored")
	}
	if cfg.maxFileBytes == nil || *cfg.maxFileBytes != 0 {
		t.Fatal("a zero file ceiling must be stored as given")
	}
	if cfg.logger == nil {
		t.Fatal("WithLogger(nil) must fall back to a discarding logger")
	}
}

func TestAuthOptionsLastOneWins(t *testing.T) {
	cfg := newConfig([]Option{WithoutAuth(), WithClientCredentials("u", "i", "s")})
	if cfg.authDisabled || cfg.creds == nil {
		t.Fatal("credentials given after WithoutAuth must re-enable auth")
	}
	cfg = newConfig([]Option{WithClientCredentials("u", "i", "s"), WithoutAuth()})
	if !cfg.authDisabled || cfg.creds != nil {
		t.Fatal("WithoutAuth given last must disable auth")
	}
}

func TestResolveRefusesZeroAndNegativeValues(t *testing.T) {
	for name, opt := range map[string]Option{
		"zero connect timeout":     WithConnectTimeout(0),
		"negative connect timeout": WithConnectTimeout(-time.Second),
		"zero request timeout":     WithRequestTimeout(0),
		"negative request timeout": WithRequestTimeout(-time.Second),
		"zero max file bytes":      WithMaxFileBytes(0),
		"negative decode ceiling":  WithMaxDecodingMessageSize(-1),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := newConfig([]Option{opt}).resolveTransport()
			e := wantKind(t, err, KindConfig)
			if !strings.Contains(e.Error(), "must be") {
				t.Fatalf("message %q does not state the rule", e.Error())
			}
		})
	}
}

func TestResolveKeepsExplicitValues(t *testing.T) {
	s, err := newConfig([]Option{
		WithConnectTimeout(7 * time.Second),
		WithRequestTimeout(9 * time.Second),
		WithMaxFileBytes(1),
		WithMaxDecodingMessageSize(0),
	}).resolveTransport()
	if err != nil {
		t.Fatalf("resolveTransport: %v", err)
	}
	if s.connectTimeout != 7*time.Second || s.requestTimeout != 9*time.Second || s.maxFileBytes != 1 {
		t.Fatalf("resolved = %+v", s)
	}
	if !s.hasMaxRecvMsgSize || s.maxRecvMsgSize != 0 {
		t.Fatalf("an explicit decode ceiling must be applied as given, got %+v", s)
	}

	s, err = newConfig([]Option{WithMaxFileBytes(^uint64(0))}).resolveTransport()
	if err != nil || s.maxFileBytes != ^uint64(0) {
		t.Fatalf("there is no upper bound on max file bytes: %+v, %v", s, err)
	}
}

func TestResolveCredentialsPrefersExplicitOverEnvironment(t *testing.T) {
	t.Setenv(envTokenURL, "https://env.example/token")
	t.Setenv(envClientID, "env-id")
	t.Setenv(envClientSecret, "env-secret")

	creds, err := newConfig([]Option{WithClientCredentials("https://arg.example/token", "arg-id", "arg-secret")}).resolveCredentials()
	if err != nil {
		t.Fatalf("resolveCredentials: %v", err)
	}
	if creds == nil || *creds != auth.NewCredentials("https://arg.example/token", "arg-id", "arg-secret") {
		t.Fatal("explicit credentials must win over the environment")
	}

	creds, err = newConfig(nil).resolveCredentials()
	if err != nil {
		t.Fatalf("resolveCredentials: %v", err)
	}
	if creds == nil || *creds != auth.NewCredentials("https://env.example/token", "env-id", "env-secret") {
		t.Fatal("the environment must be read when no credentials are given")
	}

	creds, err = newConfig([]Option{WithoutAuth()}).resolveCredentials()
	if err != nil || creds != nil {
		t.Fatalf("disabled auth resolves no credentials, got %v, %v", creds, err)
	}
}

func TestConnectionLabelDropsWhatMayBeACredential(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"127.0.0.1:50051", "127.0.0.1:50051"},
		{"dns:///rocia.internal:443", "dns:///rocia.internal:443"},
		{"http://user:pw@h:1/a/path?token=x#f", "http://h:1/a/path"},
		{"passthrough:///user:pw@127.0.0.1:1", "passthrough:///127.0.0.1:1"},
		{"dns://u:p@resolver/h:1", "dns://resolver/h:1"},
		{"u:p@h:1/a@b", "b"},
		{"http://alice:pa?ss@db:443", "http://db:443"},
		{"http://alice:pa#ss@db:443/x", "http://db:443/x"},
		{"http://alice:pa/ss@db:443", "http://db:443"},
		{"dns:///alice:p?w/x@h:1?q#f", "dns:///h:1"},
		{"unix:///tmp/rocia.sock", "unix:///tmp/rocia.sock"},
	} {
		if got := connectionLabel(c.in); got != c.want {
			t.Errorf("connectionLabel(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}
