package auth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/testharness"
)

func parse(t *testing.T, body string) *TokenResponse {
	t.Helper()
	tr, err := parseTokenResponse([]byte(body))
	if err != nil {
		t.Fatalf("parseTokenResponse(%s): %v", body, err)
	}
	return tr
}

func TestExpiresInForms(t *testing.T) {
	cases := []struct {
		json string
		want time.Duration
	}{
		{`3600`, 3600 * time.Second},
		{`3600.5`, 3600 * time.Second},
		{`"3600"`, 3600 * time.Second},
		{`" 3600 "`, 3600 * time.Second},
		{`3599.7`, 3599 * time.Second},
		{`"3599.7"`, 3599 * time.Second},
		{`3600.0`, 3600 * time.Second},
		{`1e3`, 1000 * time.Second},
		{`0`, 0},
	}
	for _, c := range cases {
		tr := parse(t, `{"access_token":"abc","expires_in":`+c.json+`,"token_type":"Bearer"}`)
		if tr.ExpiresIn != c.want || tr.expiresInOmitted {
			t.Errorf("expires_in %s: got %v (omitted=%v), want %v", c.json, tr.ExpiresIn, tr.expiresInOmitted, c.want)
		}
	}

	for _, bad := range []string{`"abc"`, `"soon"`, `-1`, `-1.5`, `"-1"`, `true`, `{"seconds":600}`, `[600]`} {
		_, err := parseTokenResponse([]byte(`{"access_token":"abc","expires_in":` + bad + `}`))
		if err == nil {
			t.Errorf("expires_in %s: want an error, got none", bad)
		}
	}
}

func TestExpiresInHugeValueDoesNotOverflow(t *testing.T) {
	for _, v := range []string{`1e30`, `"1e30"`, `18446744073709551615`} {
		tr := parse(t, `{"access_token":"abc","expires_in":`+v+`}`)
		if tr.ExpiresIn <= 0 {
			t.Errorf("expires_in %s overflowed to %v", v, tr.ExpiresIn)
		}
	}
}

func TestExpiresInAbsentOrNull(t *testing.T) {
	for _, body := range []string{
		`{"access_token":"abc","token_type":"Bearer"}`,
		`{"access_token":"abc","expires_in":null,"token_type":"B"}`,
	} {
		tr := parse(t, body)
		if !tr.expiresInOmitted || tr.ExpiresIn != 300*time.Second {
			t.Errorf("%s: got ExpiresIn=%v omitted=%v, want the assumed 300s", body, tr.ExpiresIn, tr.expiresInOmitted)
		}
	}
}

func TestTokenTypeDefaultsToBearer(t *testing.T) {
	tr := parse(t, `{"access_token":"abc","expires_in":600}`)
	if tr.TokenType != "Bearer" {
		t.Fatalf("TokenType = %q, want Bearer", tr.TokenType)
	}
	h, err := authorizationValue(tr)
	if err != nil || h != "Bearer abc" {
		t.Fatalf("authorizationValue = %q, %v", h, err)
	}
}

func TestTokenTypeCaseIsPreserved(t *testing.T) {
	tr := parse(t, `{"access_token":"abc","expires_in":600,"token_type":"bearer"}`)
	if tr.TokenType != "bearer" {
		t.Fatalf("TokenType = %q, want bearer", tr.TokenType)
	}
	if h, _ := authorizationValue(tr); h != "bearer abc" {
		t.Fatalf("authorizationValue = %q", h)
	}
}

func TestTokenResponseIgnoresUnknownFields(t *testing.T) {
	tr := parse(t, `{"access_token":"abc","expires_in":600,"token_type":"Bearer",
		"scope":"read write","refresh_token":"unused","vendor_extra":{"a":1}}`)
	if tr.AccessToken != "abc" || tr.ExpiresIn != 600*time.Second {
		t.Fatalf("got %+v", tr)
	}
}

func TestTokenResponseRejectsMissingAccessToken(t *testing.T) {
	for _, body := range []string{
		`{"expires_in":600,"token_type":"Bearer"}`,
		`{"access_token":null,"expires_in":600}`,
		`{"access_token":42}`,
		`not json`,
	} {
		if _, err := parseTokenResponse([]byte(body)); err == nil {
			t.Errorf("%s: want an error", body)
		}
	}
}

func TestTokenResponseFormattingRedacts(t *testing.T) {
	tr := TokenResponse{AccessToken: "live-bearer-credential", TokenType: "Bearer", ExpiresIn: 600 * time.Second}
	var logged strings.Builder
	slog.New(slog.NewTextHandler(&logged, nil)).Info("t", "token", tr, "ptr", &tr)
	out := fmt.Sprintf("%v %+v %#v %s %v %+v %#v", tr, tr, tr, tr, &tr, &tr, &tr) + logged.String()
	if strings.Contains(out, "live-bearer-credential") {
		t.Fatalf("access token leaked: %s", out)
	}
	if !strings.Contains(strings.ToLower(out), "redacted") {
		t.Fatalf("no redaction placeholder: %s", out)
	}
	if !strings.Contains(out, "Bearer") || !strings.Contains(out, "10m0s") {
		t.Fatalf("non-sensitive fields must stay visible: %s", out)
	}
}

func TestAuthorizationValueRejectsNonASCII(t *testing.T) {
	for _, tok := range []string{"bad\ntoken", "bad\ttoken", "bad\x7ftoken", "té"} {
		_, err := authorizationValue(&TokenResponse{AccessToken: tok, TokenType: "Bearer"})
		var te *TokenError
		if !errors.As(err, &te) || !strings.Contains(te.Error(), "invalid access token metadata value") {
			t.Errorf("%q: got %v", tok, err)
		}
		if err != nil && strings.Contains(err.Error(), tok) {
			t.Errorf("%q: the token leaked into the error", tok)
		}
	}
}

func TestFetchTokenSendsClientCredentialsInTheForm(t *testing.T) {
	idp := testharness.NewIdP(t)
	tr, err := FetchToken(context.Background(), nil, idp.URL(), "my-client", "s3cr3t")
	if err != nil {
		t.Fatal(err)
	}
	if tr.AccessToken != "token-1" || tr.TokenType != "Bearer" || tr.ExpiresIn != 600*time.Second || tr.expiresInOmitted {
		t.Fatalf("got %+v", *tr)
	}
	forms := idp.Forms()
	if len(forms) != 1 {
		t.Fatalf("forms = %v", forms)
	}
	f := forms[0]
	if f.Get("grant_type") != "client_credentials" || f.Get("client_id") != "my-client" || f.Get("client_secret") != "s3cr3t" || len(f) != 3 {
		t.Fatalf("form = %v", f)
	}
}

func TestFetchTokenDefaultsTo30sTimeout(t *testing.T) {
	if tokenHTTPTimeout != 30*time.Second || defaultHTTPClient.Timeout != tokenHTTPTimeout {
		t.Fatalf("default token HTTP client timeout = %v", defaultHTTPClient.Timeout)
	}
}

func TestFetchTokenHonoursContext(t *testing.T) {
	idp := testharness.NewIdP(t)
	idp.SetDelay(5 * time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := FetchToken(ctx, nil, idp.URL(), "id", "secret")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want DeadlineExceeded in the chain, got %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("FetchToken ignored its context")
	}
}

// renderChain renders err and every error it wraps.
func renderChain(err error) []string {
	out := []string{fmt.Sprintf("%v", err), fmt.Sprintf("%+v", err), fmt.Sprintf("%#v", err)}
	for e := errors.Unwrap(err); e != nil; e = errors.Unwrap(e) {
		out = append(out, e.Error(), fmt.Sprintf("%#v", e))
	}
	return out
}

func TestFetchTokenErrorHasNoURLOrSecret(t *testing.T) {
	idp := testharness.NewIdP(t)
	idp.FailNext(1, http.StatusInternalServerError)

	closed := httptest.NewServer(http.NotFoundHandler())
	closedURL := closed.URL + "/token"
	closed.Close()

	cases := []struct {
		name, url, wantMsg string
	}{
		{"status", idp.URL(), "token endpoint returned error"},
		{"not found", strings.TrimSuffix(idp.URL(), "/token") + "/elsewhere", "token endpoint returned error"},
		{"refused", closedURL, "token request failed"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := FetchToken(context.Background(), nil, c.url, "my-client-id", "s3cr3t")
			var te *TokenError
			if !errors.As(err, &te) {
				t.Fatalf("want *TokenError, got %T %v", err, err)
			}
			if te.Message != c.wantMsg {
				t.Fatalf("Message = %q, want %q", te.Message, c.wantMsg)
			}
			host := strings.TrimPrefix(strings.TrimSuffix(c.url, "/token"), "http://")
			host = strings.TrimSuffix(host, "/elsewhere")
			for _, text := range renderChain(err) {
				for _, secret := range []string{c.url, host, "s3cr3t", "my-client-id"} {
					if strings.Contains(text, secret) {
						t.Fatalf("error text %q contains %q", text, secret)
					}
				}
			}
		})
	}
}

func TestFetchTokenParseFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"access_token":"abc","expires_in":"soon"}`))
	}))
	defer srv.Close()
	_, err := FetchToken(context.Background(), nil, srv.URL, "id", "secret")
	var te *TokenError
	if !errors.As(err, &te) || te.Message != "failed to parse token response" {
		t.Fatalf("got %v", err)
	}
	if !strings.Contains(err.Error(), "soon") {
		t.Fatalf("the rejected value should be named: %v", err)
	}
}

func TestTokenErrorFormatting(t *testing.T) {
	cause := errors.New("cause")
	e := &TokenError{Message: "token request failed", Err: cause}
	if e.Error() != "token request failed: cause" || !errors.Is(e, cause) {
		t.Fatalf("got %q", e.Error())
	}
	if (&TokenError{Message: "m"}).Error() != "m" {
		t.Fatal("no cause must render the message alone")
	}
}

func TestInsecureTokenURL(t *testing.T) {
	for u, want := range map[string]bool{
		"https://idp/token": false,
		"HTTPS://idp/token": false,
		"http://idp/token":  true,
		"idp/token":         true,
	} {
		if got := insecureTokenURL(u); got != want {
			t.Errorf("insecureTokenURL(%q) = %v, want %v", u, got, want)
		}
	}
}

func TestFetchTokenMalformedURLLeaksNothing(t *testing.T) {
	for _, u := range []string{"http://idp.example:abc/secret-path", "http://[::1:bad/secret-path", "http://idp.example/%zz-secret"} {
		_, err := FetchToken(context.Background(), nil, u, "my-client-id", "s3cr3t")
		var te *TokenError
		if !errors.As(err, &te) || te.Message != "token request failed" || !errors.Is(err, errInvalidTokenURL) {
			t.Fatalf("%s: got %v", u, err)
		}
		for _, text := range renderChain(err) {
			for _, frag := range []string{"idp.example", "abc", "::1", "secret", "%zz", "my-client-id", "s3cr3t"} {
				if strings.Contains(text, frag) {
					t.Fatalf("%s: error text %q contains %q", u, text, frag)
				}
			}
		}
	}
}
