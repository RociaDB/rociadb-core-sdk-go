package auth

import (
	"fmt"
	"log/slog"
	"strings"
	"testing"
)

func TestCredentialsFormattingRedacts(t *testing.T) {
	c := NewCredentials("https://idp.example/token", "client-xyz", "s3cr3t")
	var logged strings.Builder
	slog.New(slog.NewJSONHandler(&logged, nil)).Info("creds", "c", c, "p", &c)
	out := fmt.Sprintf("%v %+v %#v %s %v %#v", c, c, c, c, &c, &c) + logged.String()
	for _, value := range []string{"idp.example", "client-xyz", "s3cr3t"} {
		if strings.Contains(out, value) {
			t.Fatalf("formatted credentials contain %q: %s", value, out)
		}
	}
	if !strings.Contains(out, "set") {
		t.Fatalf("formatting must report which fields are set: %s", out)
	}
}

func TestCredentialsFormattingReportsUnsetFields(t *testing.T) {
	got := NewCredentials("https://idp/token", "", "").String()
	want := "Credentials{TokenURL: set, ClientID: unset, ClientSecret: unset}"
	if got != want {
		t.Fatalf("String() = %q, want %q", got, want)
	}
	if NewCredentials("", "", "").GoString() != "auth.Credentials{TokenURL: unset, ClientID: unset, ClientSecret: unset}" {
		t.Fatalf("GoString() = %q", NewCredentials("", "", "").GoString())
	}
}
