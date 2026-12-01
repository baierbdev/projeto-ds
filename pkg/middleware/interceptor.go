package middleware

import (
	"context"
	"log"
	"os"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"minigrid/pkg/model"
)

const OriginMetadataKey = "x-minigrid-origin"

// AuditStore holds a bounded ring buffer of intercepted RPC calls.
type AuditStore struct {
	mu      sync.Mutex
	maxSize int
	entries []model.AuditLogEntry
}

// NewAuditStore creates a thread-safe audit log buffer.
func NewAuditStore(maxSize int) *AuditStore {
	if maxSize <= 0 {
		maxSize = 200
	}
	return &AuditStore{
		maxSize: maxSize,
		entries: make([]model.AuditLogEntry, 0, maxSize),
	}
}

// Record appends an audit entry, evicting the oldest entry if full.
func (s *AuditStore) Record(entry model.AuditLogEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.entries) >= s.maxSize {
		copy(s.entries, s.entries[1:])
		s.entries[len(s.entries)-1] = entry
		return
	}
	s.entries = append(s.entries, entry)
}

// Recent returns up to limit most recent entries.
func (s *AuditStore) Recent(limit int) []model.AuditLogEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit <= 0 || limit > len(s.entries) {
		limit = len(s.entries)
	}
	start := len(s.entries) - limit
	out := make([]model.AuditLogEntry, limit)
	copy(out, s.entries[start:])
	return out
}

func extractOrigin(ctx context.Context) string {
	originHeader := ""
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get(OriginMetadataKey); len(vals) > 0 {
			originHeader = vals[0]
		}
	}
	peerAddr := "unknown-peer"
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		peerAddr = p.Addr.String()
	}
	if originHeader != "" {
		return originHeader + "@" + peerAddr
	}
	return peerAddr
}

// UnaryServerInterceptor captures all unary RPCs, recording origin and response latency.
func UnaryServerInterceptor(coordinatorID string, store *AuditStore) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		origin := extractOrigin(ctx)

		resp, err := handler(ctx, req)

		dur := time.Since(start)
		code := status.Code(err).String()
		entry := model.AuditLogEntry{
			Method:        info.FullMethod,
			Origin:        origin,
			DurationUs:    dur.Microseconds(),
			Status:        code,
			CoordinatorID: coordinatorID,
			TimestampUnix: model.NowUnix(),
		}
		if store != nil {
			store.Record(entry)
		}
		log.Printf("[INTERCEPTOR][SERVER] coord=%s method=%s origin=%s latency=%s status=%s",
			coordinatorID, info.FullMethod, origin, dur.Round(time.Microsecond), code)
		return resp, err
	}
}

// StreamServerInterceptor captures all streaming RPCs, recording origin and stream lifetime.
func StreamServerInterceptor(coordinatorID string, store *AuditStore) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		start := time.Now()
		origin := extractOrigin(ss.Context())

		err := handler(srv, ss)

		dur := time.Since(start)
		code := status.Code(err).String()
		entry := model.AuditLogEntry{
			Method:        info.FullMethod,
			Origin:        origin,
			DurationUs:    dur.Microseconds(),
			Status:        code,
			CoordinatorID: coordinatorID,
			TimestampUnix: model.NowUnix(),
		}
		if store != nil {
			store.Record(entry)
		}
		log.Printf("[INTERCEPTOR][STREAM] coord=%s method=%s origin=%s duration=%s status=%s",
			coordinatorID, info.FullMethod, origin, dur.Round(time.Millisecond), code)
		return err
	}
}

// UnaryClientInterceptor injects the caller origin into outgoing metadata and measures client-side latency.
func UnaryClientInterceptor(origin string, onCall func(model.AuditLogEntry)) grpc.UnaryClientInterceptor {
	if origin == "" {
		host, _ := os.Hostname()
		if host == "" {
			host = "minigrid-client"
		}
		origin = host
	}
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		start := time.Now()
		outCtx := metadata.AppendToOutgoingContext(ctx, OriginMetadataKey, origin)

		err := invoker(outCtx, method, req, reply, cc, opts...)

		dur := time.Since(start)
		if onCall != nil {
			onCall(model.AuditLogEntry{
				Method:        method,
				Origin:        origin,
				DurationUs:    dur.Microseconds(),
				Status:        status.Code(err).String(),
				TimestampUnix: model.NowUnix(),
			})
		}
		return err
	}
}

// StreamClientInterceptor injects the caller origin into streaming RPC metadata.
func StreamClientInterceptor(origin string) grpc.StreamClientInterceptor {
	if origin == "" {
		host, _ := os.Hostname()
		if host == "" {
			host = "minigrid-client"
		}
		origin = host
	}
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		outCtx := metadata.AppendToOutgoingContext(ctx, OriginMetadataKey, origin)
		return streamer(outCtx, desc, cc, method, opts...)
	}
}
