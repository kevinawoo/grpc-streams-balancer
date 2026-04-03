// Package callwaitotel wires a callwait.Handler to an OpenTelemetry MeterProvider.
// Import this package in OTel-aware binaries; the core callwait package has no
// OTel dependency.
package callwaitotel

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	expstats "google.golang.org/grpc/experimental/stats"

	"poller-blocking/pkg/stats/callwait"
)

// View returns an sdkmetric.View that applies opinionated histogram bucket
// boundaries to the callwait metric. Pass it to sdkmetric.NewMeterProvider
// via sdkmetric.WithView(callwaitotel.View()).
func View() sdkmetric.View {
	return sdkmetric.NewView(
		sdkmetric.Instrument{Name: callwait.MetricCallWaitMs},
		sdkmetric.Stream{
			Aggregation: sdkmetric.AggregationExplicitBucketHistogram{
				Boundaries: []float64{0, 0.5, 1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 5000, 30000, 60000},
			},
		},
	)
}

// NewHandler creates a callwait.Handler backed by mp. The histogram instrument
// is created internally; callers do not need to call mp.Meter directly.
func NewHandler(mp otelmetric.MeterProvider) (*callwait.Handler, error) {
	hist, err := mp.Meter("callwait").Float64Histogram(
		callwait.MetricCallWaitMs,
		otelmetric.WithDescription("ms from RPC initiation to OutHeader (HTTP/2 stream-slot queue wait)"),
		otelmetric.WithUnit("ms"),
	)
	if err != nil {
		return nil, err
	}
	return callwait.New(&otelRecorder{hist: hist}), nil
}

type otelRecorder struct {
	expstats.UnimplementedMetricsRecorder
	hist otelmetric.Float64Histogram
}

func (r *otelRecorder) RecordFloat64Histo(_ *expstats.Float64HistoHandle, v float64, labels ...string) {
	method := ""
	if len(labels) > 0 {
		method = labels[0]
	}
	r.hist.Record(context.Background(), v, otelmetric.WithAttributes(attribute.String("grpc.method", method)))
}
