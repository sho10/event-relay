package main

import (
	"context"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestCommittedDeliveryMetrics(t *testing.T) {
	ctx := context.Background()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer provider.Shutdown(ctx)
	d := newDeliveryMetrics(provider.Meter("test"))
	end := time.Now()
	record := func(rows int64, sent bool, status, rate string) {
		d.record(ctx, rows, sent, status, rate, end.Add(-time.Second), end.Add(-time.Minute), end)
	}
	record(0, true, "delivered", "allowed") // Lost lease.
	record(1, false, "retrying", "limited")
	record(1, false, "retrying", "error")
	record(1, true, "retrying", "allowed")
	record(1, true, "delivered", "allowed")
	record(1, true, "failed", "allowed")

	var data metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &data); err != nil {
		t.Fatal(err)
	}
	want := map[string]float64{
		"eventrelay.webhook.attempts":             3,
		"eventrelay.delivery.outcomes":            5,
		"eventrelay.redis.rate_limit.checks":      5,
		"eventrelay.delivery.processing.duration": 5,
		"eventrelay.delivery.latency":             120,
	}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			var total float64
			switch v := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, p := range v.DataPoints {
					total += float64(p.Value)
				}
			case metricdata.Histogram[float64]:
				for _, p := range v.DataPoints {
					total += p.Sum
				}
			}
			if total != want[m.Name] {
				t.Errorf("%s: got %v want %v", m.Name, total, want[m.Name])
			}
			delete(want, m.Name)
		}
	}
	if len(want) > 0 {
		t.Fatalf("missing metrics: %v", want)
	}
}
