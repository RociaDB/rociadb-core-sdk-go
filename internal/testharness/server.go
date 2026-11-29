// Package testharness holds the in-process fakes the SDK's tests run
// against: [Server], an in-memory implementation of all four RociaDB gRPC
// services, and [IdP], a mock OAuth2 identity provider. Both listen on
// 127.0.0.1 port 0, so the suite is loopback-only, parallel-safe and needs
// nothing installed. They prove things about the client, never about the
// real server or a real identity provider.
//
// # Fidelity, and its limits
//
// The store is a set of maps behind one mutex, and it reproduces the parts of
// the server's contract the SDK actually depends on: cursor pagination over
// a sorted key order, total_count and ids on the three document listings,
// the (from, label, to) edge uniqueness rule, idempotent deletes, the 1 MiB
// upload chunk cap, a 32-byte checksum length check that never looks at the
// bytes, created_at / updated_at as RFC 3339 instants that a replacement
// upload moves forward unless the upload supplies its own (stored as
// written, and never parsed here), the "reason" trailing metadata the real
// server attaches to every error, and request_id deduplication across all
// seven write RPCs. It is not a real database: no transactions, no indexes,
// no garbage collection, and nothing here proves anything about the real
// server's behaviour — only about the client's.
//
// Deduplication is keyed on (request_id, operation, target), exactly as the
// contract states it. Keying on the id alone would make this fake absorb
// writes a real server applies, which is the more dangerous direction to be
// wrong in: a test would pass while the SDK shipped a bug. The marker is
// written after the store write, so a call the server rejected burns no key
// and a corrected retry under it is applied. An empty request_id is not a
// key: the field has no presence on the wire, so "" and unset are the same.
//
// Only the sequential replay is modelled, and the rest is a divergence
// rather than a silence in the contract:
//
//   - A genuinely concurrent duplicate — a second call sharing a request_id
//     with one still in flight — gets ABORTED from the real server, because
//     the original has not finished. Here it is absorbed and answered OK:
//     every write handler checks the marker, writes and publishes the marker
//     under one lock, so the second caller never sees a gap. This runs the
//     dangerous way round — the harness reports success for a write that
//     never happened — so a test that a client copes with a concurrent
//     duplicate proves nothing here.
//   - An interrupted in-flight call leaves a reservation on the real server
//     for its request lease (300 seconds by default), during which every
//     replay gets ABORTED. There are no reservations here: an interrupted
//     call leaves no trace and the next replay is simply applied.
//   - Markers never expire here, where the real server drops them after its
//     request TTL (24 hours by default).
//
// The clock is deliberately less real than it could be: a fixed base
// (2024-01-01T00:00:00Z) plus one second per write, so a timestamp does not
// depend on when the suite runs. The format is a guess — nothing in the
// contract states the real server's — which is why
// [Server.EmitNonRFC3339Timestamps] exists.
//
// Query filters are evaluated naively: EQ and IN compare decoded JSON
// values, CONTAINS is a case-insensitive substring test on a string field
// and exact membership on an array field — enough for the SDK's tests, and
// deliberately less than the real server's indexed implementation.
//
// # Test knobs
//
//   - [Server.FailNext] and [Server.FailNextWithReason] script the next n
//     calls of one RPC to fail before they start.
//   - [Server.Delay] makes one RPC sleep before answering;
//     [Server.DelayDownloadChunks] delays each message of a Download stream.
//   - [Server.Hold] parks every call of one RPC until released.
//   - [Server.RequireToken] rejects any bearer token outside a set with
//     UNAUTHENTICATED.
//   - [Server.FailDownloadAfterChunks] tears a Download part-way through, and
//     [Server.FailUploadBeforeReading] rejects an Upload without reading its
//     request stream: the two interleavings FailNext cannot reach.
//   - [Server.CorruptStoredBytes], [Server.CorruptStoredChecksum] and
//     [Server.DropStoredByte] move a stored file and its metadata apart.
//   - [Server.Requests] returns every recorded request with the
//     authorization header it carried; [Server.CallCount] and
//     [Server.MaxInFlight] count calls and their peak concurrency.
package testharness

import (
	"context"
	"errors"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"
)

// maxMessageBytes is the largest message the harness decodes: well above
// gRPC's 4 MiB default, so the harness is never the ceiling a test trips
// over. A test about the client's own decode limit must be able to store a
// message larger than that limit first.
const maxMessageBytes = 64 << 20

// Server is a running in-process RociaDB server. It is stopped by the
// cleanup of the test that started it. All methods are safe for concurrent
// use.
type Server struct {
	addr string
	grpc *grpc.Server
	st   *state
}

// NewServer starts a plaintext gRPC server on 127.0.0.1:0 serving all four
// services from an empty store, and registers its shutdown with t.Cleanup.
func NewServer(t testing.TB) *Server {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("testharness: listen on loopback: %v", err)
	}
	s := &Server{addr: "http://" + lis.Addr().String(), st: newState()}
	s.grpc = grpc.NewServer(
		grpc.MaxRecvMsgSize(maxMessageBytes),
		grpc.MaxSendMsgSize(maxMessageBytes),
		grpc.UnaryInterceptor(s.unaryInterceptor),
		grpc.StreamInterceptor(s.streamInterceptor),
	)
	pb.RegisterDocumentServiceServer(s.grpc, documentService{st: s.st})
	pb.RegisterGraphServiceServer(s.grpc, graphService{st: s.st})
	pb.RegisterFileServiceServer(s.grpc, fileService{st: s.st})
	pb.RegisterTenantServiceServer(s.grpc, tenantService{st: s.st})
	go func() { _ = s.grpc.Serve(lis) }()
	t.Cleanup(s.grpc.Stop)
	return s
}

// Addr returns the server's address as a host for the SDK, in the form
// http://127.0.0.1:PORT.
func (s *Server) Addr() string { return s.addr }

// unaryInterceptor counts, records and gates every unary call before its
// handler runs, and attaches the reason trailer of a failed one.
func (s *Server) unaryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	done := s.st.enterCall(info.FullMethod)
	defer done()
	s.st.record(info.FullMethod, authorization(ctx), req.(proto.Message))
	resp, err := func() (any, error) {
		if err := s.st.gate(ctx, info.FullMethod, authorization(ctx)); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}()
	if md := reasonTrailer(err); md != nil {
		_ = grpc.SetTrailer(ctx, md)
	}
	return resp, err
}

// streamInterceptor counts every streaming call and attaches the reason
// trailer of a failed one. Recording and gating happen in the handlers,
// which alone know when the request has been read.
func (s *Server) streamInterceptor(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	done := s.st.enterCall(info.FullMethod)
	defer done()
	err := handler(srv, ss)
	if md := reasonTrailer(err); md != nil {
		ss.SetTrailer(md)
	}
	return err
}

// reasonTrailer is the trailing metadata carrying err's reason, or nil when
// err carries none.
func reasonTrailer(err error) metadata.MD {
	var re *rpcError
	if errors.As(err, &re) && re.reason != "" {
		return metadata.Pairs("reason", re.reason)
	}
	return nil
}

// authorization is the first authorization header value a call carried, or
// "" when it carried none.
func authorization(ctx context.Context) string {
	md, _ := metadata.FromIncomingContext(ctx)
	if v := md.Get("authorization"); len(v) > 0 {
		return v[0]
	}
	return ""
}
