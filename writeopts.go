package rociadb

// WriteOptions carries the per-call options of a write whose only tunable is
// its idempotency key.
//
// The server deduplicates a write on (tenant, operation, target, request id),
// so a replay carrying the same RequestID is recognised as the same write
// instead of being applied twice. Supply the key yourself, and reuse the same
// value on every retry, whenever a replay after a timeout must not write
// twice. Deduplication markers expire after the server's request TTL
// (24 hours by default). When RequestID is empty the SDK generates a fresh
// key for the call.
type WriteOptions struct {
	// RequestID is the idempotency key for the write. Empty lets the SDK
	// generate one.
	RequestID string
}
