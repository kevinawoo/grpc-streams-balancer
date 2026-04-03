// Package callwait provides a gRPC stats.Handler that measures the time from
// RPC initiation (TagRPC) to the moment HTTP/2 headers are written (OutHeader).
// This delta captures time spent waiting in the gRPC transport for a stream
// slot to become available under high concurrency.
package callwait

import (
	"context"
	"strings"
	"time"

	expstats "google.golang.org/grpc/experimental/stats"
	"google.golang.org/grpc/stats"
)

// MetricCallWaitMs is the name of the histogram metric emitted by Handler.
const MetricCallWaitMs = "grpc.call_wait_ms"

var Metrics = []string{MetricCallWaitMs}

var callWaitHandle = expstats.RegisterFloat64Histo(expstats.MetricDescriptor{
	Name:        MetricCallWaitMs,
	Description: "EXPERIMENTAL. ms from RPC initiation to OutHeader (HTTP/2 stream-slot queue wait).",
	Unit:        "ms",
	Labels:      []string{"grpc.method"},
	Default:     false,
})

// Handler implements grpc/stats.Handler. It records call-wait latency for
// every RPC via the injected MetricsRecorder.
type Handler struct {
	rec expstats.MetricsRecorder
}

// New returns a Handler that records metrics via rec.
func New(rec expstats.MetricsRecorder) *Handler {
	return &Handler{rec: rec}
}

type beginKey struct{}

type rpcTag struct {
	start  time.Time
	method string
}

func (h *Handler) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	method := info.FullMethodName
	if i := strings.LastIndexByte(method, '/'); i >= 0 {
		method = method[i+1:]
	}
	return context.WithValue(ctx, beginKey{}, rpcTag{start: time.Now(), method: method})
}

func (h *Handler) HandleRPC(ctx context.Context, s stats.RPCStats) {
	if _, ok := s.(*stats.OutHeader); !ok {
		return
	}
	tag, ok := ctx.Value(beginKey{}).(rpcTag)
	if !ok {
		return
	}
	ms := float64(time.Since(tag.start).Milliseconds())
	callWaitHandle.Record(h.rec, ms, tag.method)
}

func (h *Handler) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}
func (h *Handler) HandleConn(_ context.Context, _ stats.ConnStats) {}
