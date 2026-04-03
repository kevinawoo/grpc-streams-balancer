// server simulates a Temporal frontend with a deliberately low
// MAX_CONCURRENT_STREAMS so that a worker with more pollers than allowed
// streams will queue at the HTTP/2 layer.
package main

import (
	"context"
	"flag"
	"log"
	"net"
	"sync/atomic"
	"time"

	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	addr       = flag.String("addr", ":7233", "listen address")
	maxStreams = flag.Uint("max-streams", 100, "HTTP/2 MAX_CONCURRENT_STREAMS")
	pollTTL    = flag.Duration("poll-ttl", 60*time.Second, "how long each poll blocks before returning empty")
)

type fakeServer struct {
	workflowservice.UnimplementedWorkflowServiceServer
	active atomic.Int32
}

func (s *fakeServer) PollWorkflowTaskQueue(
	ctx context.Context,
	req *workflowservice.PollWorkflowTaskQueueRequest,
) (*workflowservice.PollWorkflowTaskQueueResponse, error) {
	n := s.active.Add(1)
	defer s.active.Add(-1)
	log.Printf("server: PollWorkflowTaskQueue started (active=%d, identity=%s)", n, req.GetIdentity())

	select {
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	case <-time.After(*pollTTL):
		log.Printf("server: PollWorkflowTaskQueue returning empty (active=%d)", s.active.Load())
		return &workflowservice.PollWorkflowTaskQueueResponse{}, nil
	}
}

func (s *fakeServer) PollActivityTaskQueue(
	ctx context.Context,
	req *workflowservice.PollActivityTaskQueueRequest,
) (*workflowservice.PollActivityTaskQueueResponse, error) {
	n := s.active.Add(1)
	defer s.active.Add(-1)
	log.Printf("server: PollActivityTaskQueue started (active=%d, identity=%s)", n, req.GetIdentity())

	select {
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	case <-time.After(*pollTTL):
		return &workflowservice.PollActivityTaskQueueResponse{}, nil
	}
}

func (s *fakeServer) DescribeNamespace(
	_ context.Context,
	req *workflowservice.DescribeNamespaceRequest,
) (*workflowservice.DescribeNamespaceResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "stub")
}

func (s *fakeServer) GetSystemInfo(
	_ context.Context,
	_ *workflowservice.GetSystemInfoRequest,
) (*workflowservice.GetSystemInfoResponse, error) {
	return &workflowservice.GetSystemInfoResponse{
		ServerVersion: "fake-1.0",
	}, nil
}

func main() {
	flag.Parse()
	log.SetFlags(log.Ltime | log.Lmicroseconds)

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}

	srv := grpc.NewServer(
		grpc.MaxConcurrentStreams(uint32(*maxStreams)),
	)
	workflowservice.RegisterWorkflowServiceServer(srv, &fakeServer{})

	log.Printf("server: listening on %s  MAX_CONCURRENT_STREAMS=%d  poll-ttl=%s",
		*addr, *maxStreams, *pollTTL)
	if err := srv.Serve(lis); err != nil {
		log.Fatalf("serve: %v", err)
	}
}
