package rociadb

import (
	"regexp"
	"testing"
)

const uuidPattern = `[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}`

func TestUUIDv4Format(t *testing.T) {
	re := regexp.MustCompile("^" + uuidPattern + "$")
	seen := make(map[string]struct{}, 1000)
	for i := 0; i < 1000; i++ {
		u := newUUID()
		if !re.MatchString(u) {
			t.Fatalf("bad uuid %q", u)
		}
		seen[u] = struct{}{}
	}
	if len(seen) != 1000 {
		t.Fatalf("distinct = %d, want 1000", len(seen))
	}
}

func TestRequestKeyPrefix(t *testing.T) {
	re := regexp.MustCompile("^put_node:" + uuidPattern + "$")
	if k := requestKey("", "put_node:"); !re.MatchString(k) {
		t.Fatalf("key = %q", k)
	}
	if k := requestKey("mine", "put_node:"); k != "mine" {
		t.Fatalf("key = %q, want mine", k)
	}
}

func TestWriteOptionsZeroValue(t *testing.T) {
	if (WriteOptions{}).RequestID != "" {
		t.Fatal("zero WriteOptions must carry no request id")
	}
}
