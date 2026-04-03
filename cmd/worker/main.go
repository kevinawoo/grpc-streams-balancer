// worker uses the Temporal Go SDK to drive polling.  A gRPC stats handler
// injected via ConnectionOptions.DialOptions records the delay from RPC Begin
// (when the SDK initiates a poll call) to OutHeader (when the HTTP/2 headers
// are actually written to the wire).  The gap captures time a request spends
// waiting in the gRPC-go transport queue for a stream slot to open up.
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"time"

	"go.opentelemetry.io/otel/exporters/prometheus"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"google.golang.org/grpc"
	otelgrpc "google.golang.org/grpc/stats/opentelemetry"

	"poller-blocking/pkg/balancer/streambalancer"
	"poller-blocking/pkg/stats/callwait"
	callwaitotel "poller-blocking/pkg/stats/callwait/otel"

	promhttp "github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	addr            = flag.String("addr", "localhost:7233", "server address")
	workflowPollers = flag.Int("workflow-pollers", 75, "MaxConcurrentWorkflowTaskPollers")
	activityPollers = flag.Int("activity-pollers", 75, "MaxConcurrentActivityTaskPollers")
	statsEvery      = flag.Duration("stats-every", 5*time.Second, "how often to print aggregate stats")
	metricsAddr     = flag.String("metrics-addr", ":2112", "Prometheus /metrics HTTP address")

	// streambalancer flags
	useStreamBalancer   = flag.Bool("stream-balancer", false, "use the multiconn stream balancer to open additional connections when streams are saturated")
	saturationThreshold = flag.Int("saturation-threshold", 0, "stream balancer: in-flight RPCs per conn that triggers a new connection (0 = default 100)")
	maxConnsPerAddress  = flag.Int("max-conns-per-address", 0, "stream balancer: max connections per backend address (0 = default 10)")
	balancerIdleTimeout = flag.Duration("balancer-idle-timeout", 0, "stream balancer: how long a surplus idle connection lives before shutdown (0 = default 30s)")
)

type nopLogger struct{}

func (nopLogger) Debug(string, ...interface{}) {}
func (nopLogger) Info(string, ...interface{})  {}
func (nopLogger) Warn(string, ...interface{})  {}
func (nopLogger) Error(string, ...interface{}) {}

// ----------------------------------------------------------------------------
// OTel setup
// ----------------------------------------------------------------------------

func newMeterProvider(interval time.Duration) (*sdkmetric.MeterProvider, error) {
	// Compact log exporter: one line per data point, delta temporality so each
	// interval shows only new observations.
	logReader := sdkmetric.NewPeriodicReader(logExporter{}, sdkmetric.WithInterval(interval))

	// Prometheus exporter: cumulative, scraped via GET /metrics.
	promReader, err := prometheus.New()
	if err != nil {
		return nil, err
	}

	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(logReader),
		sdkmetric.WithReader(promReader),
		sdkmetric.WithView(callwaitotel.View()),
	)
	return mp, nil
}

// ----------------------------------------------------------------------------
// main
// ----------------------------------------------------------------------------

func main() {
	flag.Parse()
	log.SetFlags(log.Ltime | log.Lmicroseconds)

	mp, err := newMeterProvider(*statsEvery)
	if err != nil {
		log.Fatalf("meter provider: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := mp.Shutdown(ctx); err != nil {
			log.Printf("meter provider shutdown: %v", err)
		}
	}()

	statsHandler, err := callwaitotel.NewHandler(mp)
	if err != nil {
		log.Fatalf("callwait handler: %v", err)
	}

	dialOpts := []grpc.DialOption{
		grpc.WithStatsHandler(statsHandler),
		otelgrpc.DialOption(otelgrpc.Options{
			MetricsOptions: otelgrpc.MetricsOptions{
				MeterProvider: mp,
				Metrics:       otelgrpc.DefaultMetrics().Add(streambalancer.Metrics...).Add(callwait.Metrics...),
			},
		}),
	}
	if *useStreamBalancer {
		streambalancer.Register(streambalancer.Config{
			SaturationThreshold: int32(*saturationThreshold),
			MaxConnsPerAddress:  *maxConnsPerAddress,
			IdleTimeout:         *balancerIdleTimeout,
		})
		dialOpts = append(dialOpts,
			grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"streambalancer":{}}]}`),
		)
		log.Printf("stream balancer: enabled  saturation-threshold=%d  max-conns-per-address=%d  idle-timeout=%s",
			*saturationThreshold, *maxConnsPerAddress, *balancerIdleTimeout)
	}

	c, err := client.Dial(client.Options{
		HostPort:  *addr,
		Namespace: "default",
		Logger:    nopLogger{},
		ConnectionOptions: client.ConnectionOptions{
			DialOptions: dialOpts,
		},
	})
	if err != nil {
		log.Fatalf("client.Dial: %v", err)
	}
	defer c.Close()

	w := worker.New(c, "test-queue", worker.Options{
		MaxConcurrentWorkflowTaskPollers: *workflowPollers,
		MaxConcurrentActivityTaskPollers: *activityPollers,
	})

	log.Printf("worker: starting  workflow-pollers=%d  activity-pollers=%d  stats-every=%s  metrics=%s",
		*workflowPollers, *activityPollers, *statsEvery, *metricsAddr)

	go func() {
		http.Handle("/metrics", promhttp.Handler())
		if err := http.ListenAndServe(*metricsAddr, nil); err != nil {
			log.Printf("metrics server: %v", err)
		}
	}()

	if err := w.Start(); err != nil {
		log.Fatalf("worker.Start: %v", err)
	}
	defer w.Stop()

	// Block forever; Ctrl-C stops the process.
	select {}
}
