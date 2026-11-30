package rociadb

import (
	"crypto/rand"
	"encoding/hex"
)

// newUUID returns a random (version 4) UUID in lowercase hyphenated form.
func newUUID() string {
	var b [16]byte
	// Since Go 1.24 crypto/rand.Read is documented never to return an error;
	// it terminates the program irrecoverably instead, so the error is
	// ignored.
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	var out [36]byte
	hex.Encode(out[0:8], b[0:4])
	out[8] = '-'
	hex.Encode(out[9:13], b[4:6])
	out[13] = '-'
	hex.Encode(out[14:18], b[6:8])
	out[18] = '-'
	hex.Encode(out[19:23], b[8:10])
	out[23] = '-'
	hex.Encode(out[24:36], b[10:16])
	return string(out[:])
}

// requestKey returns the caller's idempotency key when one was given, and
// otherwise prefix followed by a fresh UUID.
func requestKey(given, prefix string) string {
	if given != "" {
		return given
	}
	return prefix + newUUID()
}
