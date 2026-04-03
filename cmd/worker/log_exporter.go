package main

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"poller-blocking/pkg/stats/callwait"
)

// logExporter is a compact sdkmetric.Exporter that writes one log line per
// histogram data point.  Delta temporality is used so each periodic export
// reflects only the observations from the current interval.
type logExporter struct{}

func (logExporter) Temporality(_ sdkmetric.InstrumentKind) metricdata.Temporality {
	return metricdata.DeltaTemporality
}

func (logExporter) Aggregation(k sdkmetric.InstrumentKind) sdkmetric.Aggregation {
	return sdkmetric.DefaultAggregationSelector(k)
}

func (logExporter) Export(_ context.Context, rm *metricdata.ResourceMetrics) error {
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != callwait.MetricCallWaitMs {
				continue
			}
			if d, ok := m.Data.(metricdata.Histogram[float64]); ok {
				for _, dp := range d.DataPoints {
					logHistogramDP(m.Name, dp)
				}
			}
		}
	}
	return nil
}

func (logExporter) ForceFlush(_ context.Context) error { return nil }
func (logExporter) Shutdown(_ context.Context) error   { return nil }

// msToDuration converts a millisecond float64 to a time.Duration.
func msToDuration(ms float64) time.Duration {
	return time.Duration(ms * float64(time.Millisecond))
}

// logHistogramDP prints a single compact line, e.g.:
//
//	poll.stream_wait_ms {method="PollWorkflowTaskQueue"}  n=45   sum=1.2345s  [≤1ms:30 ≤5ms:12 >1m0s:3]
func logHistogramDP(name string, dp metricdata.HistogramDataPoint[float64]) {
	var attrs strings.Builder
	for _, kv := range dp.Attributes.ToSlice() {
		fmt.Fprintf(&attrs, `%s=%q `, kv.Key, kv.Value.AsString())
	}

	// Only print non-zero buckets to keep the line short.
	var buckets strings.Builder
	for i, count := range dp.BucketCounts {
		if count == 0 {
			continue
		}
		if i < len(dp.Bounds) {
			fmt.Fprintf(&buckets, "≤%s:%d ", msToDuration(dp.Bounds[i]), count)
		} else {
			fmt.Fprintf(&buckets, ">%s:%d ", msToDuration(dp.Bounds[len(dp.Bounds)-1]), count)
		}
	}

	log.Printf("%-28s {%s}  n=%-5d sum=%s  [%s]",
		name,
		strings.TrimSpace(attrs.String()),
		dp.Count,
		msToDuration(dp.Sum),
		strings.TrimSpace(buckets.String()),
	)
}
