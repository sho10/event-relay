package main

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type deliveryMetrics struct {
	attempts, outcomes, rateChecks metric.Int64Counter
	processing, latency            metric.Float64Histogram
}

func newDeliveryMetrics(m metric.Meter) deliveryMetrics {
	var d deliveryMetrics
	d.attempts, _ = m.Int64Counter("eventrelay.webhook.attempts", metric.WithDescription("Webhook requests with a committed delivery update"))
	d.outcomes, _ = m.Int64Counter("eventrelay.delivery.outcomes", metric.WithDescription("Committed delivery status transitions"))
	d.rateChecks, _ = m.Int64Counter("eventrelay.redis.rate_limit.checks", metric.WithDescription("Redis rate checks for committed claims"))
	d.processing, _ = m.Float64Histogram("eventrelay.delivery.processing.duration", metric.WithUnit("s"), metric.WithExplicitBucketBoundaries(.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 15))
	d.latency, _ = m.Float64Histogram("eventrelay.delivery.latency", metric.WithUnit("s"), metric.WithExplicitBucketBoundaries(.01, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300, 900, 3600))
	return d
}

var deliveries = newDeliveryMetrics(meter)

// A stale lease can finish HTTP but lose the update. Only the winning
// attempt contributes to the business metrics.
func (d deliveryMetrics) record(ctx context.Context, rows int64, sent bool, status, rateResult string, started, created, finished time.Time) {
	if rows != 1 {
		return
	}
	if sent {
		d.attempts.Add(ctx, 1)
	}
	d.rateChecks.Add(ctx, 1, metric.WithAttributes(attribute.String("result", rateResult)))
	outcome := metric.WithAttributes(attribute.String("status", status))
	d.outcomes.Add(ctx, 1, outcome)
	d.processing.Record(ctx, finished.Sub(started).Seconds(), outcome)
	if status != "retrying" && !created.IsZero() {
		d.latency.Record(ctx, max(0, finished.Sub(created).Seconds()), outcome)
	}
}
