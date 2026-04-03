# gRPC Stream Saturation: Detection and Mitigation

This repo demonstrates a subtle problem in gRPC-heavy systems: when a client opens more concurrent RPCs than the server allows concurrent HTTP/2 streams, the excess requests queue silently inside the gRPC transport layer.

## The Problem

gRPC runs over HTTP/2. Every in-flight RPC occupies one HTTP/2 stream, and servers (or application proxies) advertise a `MAX_CONCURRENT_STREAMS` limit. When a client tries to open more concurrent RPCs than that limit allows, the gRPC-go library queues them by default waiting for a stream slot to become available. From the application's perspective, a call was made and the deadline is already counting down. But the RPC is sitting in a queue inside the transport, waiting for another RPC on the same connection to complete and free a stream slot.

One key annoyance is that the gRPC stack doesn't expose the negotiated `MAX_CONCURRENT_STREAMS` at any level. There's an open feature request for this.

## Detecting it: `callwait` Stats Handler

gRPC-go exposes a [`stats.Handler`](https://pkg.go.dev/google.golang.org/grpc/stats#Handler) interface that receives lifecycle events for every RPC. One of those events is `OutHeader`, which fires when the HTTP/2 request headers are actually written to the wire. This can serve as a good proxy-signal for when the RPC call has an available stream.

The `callwait` stats handler ([`pkg/stats/callwait/handler.go`](pkg/stats/callwait/handler.go)) measures the elapsed time from RPC initiation (`TagRPC`) to `OutHeader`. This gap is how long before the call is actually being written to the wire. Being queued while waiting for an available stream is one of the reasons that this delay could be long.

The metric emitted is:

```
grpc.call_wait_ms  (histogram, labeled by grpc.method)
```

Under saturation, this histogram will show long tails — requests waiting hundreds of milliseconds or more just to start. Without saturation and absent other issues, it should be near zero.

The handler is injected into the gRPC connection via `grpc.WithStatsHandler(callwaitHandler)` in the worker's dial options.

## Reacting to it: `streambalancer`

**WARNING**: This example likely has flaws and is not production ready.

To open additional connections to the same backend once an existing connection approaches its stream limit, you can use a client-side loadbalancer. The `streambalancer` ([`pkg/balancer/streambalancer/stream_balancer.go`](pkg/balancer/streambalancer/stream_balancer.go)) is a custom gRPC load balancer that does exactly this.

It tracks in-flight RPCs per `SubConn`. When a connection's in-flight count reaches `SaturationThreshold`, the balancer opens a new connection to the same address. New RPCs are distributed across all connections using least-in-flight picking. Surplus connections that become idle are closed after `IdleTimeout`.

Key configuration:

| Field | Default | Description |
|---|---|---|
| `SaturationThreshold` | 100 | In-flight RPCs on a connection that triggers opening a new one. Should match or be slightly below the server's `MAX_CONCURRENT_STREAMS`. |
| `MaxConnsPerAddress` | 10 | Maximum simultaneous connections to a single backend address. |
| `IdleTimeout` | 30s | How long a surplus connection must be idle before it is shut down. |

The balancer also emits metrics (via OpenTelemetry) for saturation signals, connections opened/closed, and current in-flight RPC counts.

## Demo

This repo includes a fake Temporal server and a worker to demonstrate both the problem and the fix.

### Step 1: Start the fake server

```
go run ./cmd/server --max-streams=100 --poll-ttl=30s
```

The server limits HTTP/2 to 100 concurrent streams. Each poll call blocks for 30 seconds before returning an empty response. This simulates a Temporal frontend under load.

### Step 2: Start the worker (without stream balancer)

In a second terminal:

```
go run ./cmd/worker --workflow-pollers=75 --activity-pollers=75
```

This starts 150 concurrent pollers against a server that only allows 100 concurrent streams. The worker logs stats every 5 seconds. You should see `call_wait_ms` values reflecting the time pollers spend waiting in the transport queue.

You can also scrape Prometheus metrics directly:

```
curl -s http://localhost:2112/metrics | grep call_wait
```

Look for the `grpc_call_wait_ms_bucket` histogram. Under saturation, you'll see significant mass in the higher latency buckets.

Example output:

```console
$ go run ./cmd/worker --workflow-pollers=75 --activity-pollers=75
17:06:47.995612 worker: starting  workflow-pollers=75  activity-pollers=75  stats-every=5s  metrics=:2112
17:06:52.948946 grpc.call_wait_ms            {grpc.method="DescribeNamespace"}  n=1     sum=0s  [≤0s:1]
17:06:52.948982 grpc.call_wait_ms            {grpc.method="PollWorkflowTaskQueue"}  n=50    sum=0s  [≤0s:50]
17:06:52.948985 grpc.call_wait_ms            {grpc.method="GetSystemInfo"}  n=1     sum=1ms  [≤1ms:1]
17:06:52.948987 grpc.call_wait_ms            {grpc.method="PollActivityTaskQueue"}  n=50    sum=0s  [≤0s:50]
17:07:22.951316 grpc.call_wait_ms            {grpc.method="PollWorkflowTaskQueue"}  n=50    sum=12m29.269s  [≤0s:25 ≤30s:25]
17:07:22.951369 grpc.call_wait_ms            {grpc.method="PollActivityTaskQueue"}  n=50    sum=12m29.256s  [≤0s:25 ≤30s:25]
17:07:52.946832 grpc.call_wait_ms            {grpc.method="PollWorkflowTaskQueue"}  n=50    sum=12m29.807s  [≤0s:25 ≤30s:21 ≤1m0s:4]
17:07:52.946876 grpc.call_wait_ms            {grpc.method="PollActivityTaskQueue"}  n=50    sum=12m29.807s  [≤0s:25 ≤30s:21 ≤1m0s:4]
17:08:22.942208 grpc.call_wait_ms            {grpc.method="PollWorkflowTaskQueue"}  n=50    sum=12m29.729s  [≤0s:25 ≤30s:25]
17:08:22.942296 grpc.call_wait_ms            {grpc.method="PollActivityTaskQueue"}  n=50    sum=12m29.734s  [≤0s:25 ≤30s:24 ≤1m0s:1]
```

### Step 3: Restart the worker with the stream balancer

Stop the worker (Ctrl-C) and restart with `--stream-balancer`:

```
go run ./cmd/worker --workflow-pollers=75 --activity-pollers=75 --stream-balancer --saturation-threshold=95
```

With `--saturation-threshold=95`, the balancer opens a second connection once the first connection has 95 in-flight RPCs, slightly before hitting the server's limit of 100. The 150 pollers are now spread across two connections, and no queueing occurs. The `call_wait_ms` histogram should collapse to near zero.

Example:

```console
$ go run ./cmd/worker --workflow-pollers=75 --activity-pollers=75 --stream-balancer --saturation-threshold=95
17:09:41.386208 stream balancer: enabled  saturation-threshold=95  max-conns-per-address=0  idle-timeout=0s
17:09:41.440624 worker: starting  workflow-pollers=75  activity-pollers=75  stats-every=5s  metrics=:2112
17:09:46.390703 grpc.call_wait_ms            {grpc.method="PollActivityTaskQueue"}  n=75    sum=0s  [≤0s:75]
17:09:46.390743 grpc.call_wait_ms            {grpc.method="GetSystemInfo"}  n=1     sum=0s  [≤0s:1]
17:09:46.390746 grpc.call_wait_ms            {grpc.method="PollWorkflowTaskQueue"}  n=75    sum=0s  [≤0s:75]
17:09:46.390747 grpc.call_wait_ms            {grpc.method="DescribeNamespace"}  n=1     sum=0s  [≤0s:1]
17:10:16.388820 grpc.call_wait_ms            {grpc.method="PollActivityTaskQueue"}  n=75    sum=0s  [≤0s:75]
17:10:16.388872 grpc.call_wait_ms            {grpc.method="PollWorkflowTaskQueue"}  n=75    sum=0s  [≤0s:75]
17:10:46.387199 grpc.call_wait_ms            {grpc.method="PollActivityTaskQueue"}  n=75    sum=0s  [≤0s:75]
17:10:46.387254 grpc.call_wait_ms            {grpc.method="PollWorkflowTaskQueue"}  n=75    sum=0s  [≤0s:75]
```
