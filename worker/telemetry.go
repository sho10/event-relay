package main

import (
	"context"
	"errors"
	"log"
	"math"
	"os"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const serviceName = "eventrelay-worker"

// The global API uses no-op providers until the SDK is enabled.
var (
	tracer        = otel.Tracer(serviceName)
	meter         = otel.Meter(serviceName)
	dbDuration, _ = meter.Float64Histogram("db.client.operation.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10))
	httpDuration, _ = meter.Float64Histogram("http.client.request.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(.005, .01, .025, .05, .075, .1, .25, .5, .75, 1, 2.5, 5, 7.5, 10))
)

func startTelemetry(ctx context.Context) func() {
	noop := func() {}
	if os.Getenv("OTEL_ENABLED") != "true" {
		return noop
	}
	ratio := 1.0
	if s := os.Getenv("OTEL_TRACES_SAMPLER_ARG"); s != "" {
		v, err := strconv.ParseFloat(s, 64)
		if err != nil || math.IsNaN(v) || v < 0 || v > 1 {
			log.Print("Invalid sampling ratio; worker telemetry disabled")
			return noop
		}
		ratio = v
	}
	// Both exporters read the standard OTEL_EXPORTER_OTLP_* endpoint variables.
	traces, err := otlptracehttp.New(ctx, otlptracehttp.WithTimeout(2*time.Second))
	if err != nil {
		log.Print("Worker trace exporter unavailable")
		return noop
	}
	metrics, err := otlpmetrichttp.New(ctx, otlpmetrichttp.WithTimeout(2*time.Second))
	if err != nil {
		_ = traces.Shutdown(ctx)
		log.Print("Worker metric exporter unavailable")
		return noop
	}
	instance := os.Getenv("OTEL_SERVICE_INSTANCE_ID")
	if instance == "" {
		instance, _ = os.Hostname()
	}
	res := resource.NewSchemaless(attribute.String("service.name", serviceName), attribute.String("service.instance.id", instance))
	tp := sdktrace.NewTracerProvider(sdktrace.WithResource(res), sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(ratio))), sdktrace.WithBatcher(traces))
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithResource(res), sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metrics, sdkmetric.WithInterval(5*time.Second))))
	otel.SetTracerProvider(tp)
	otel.SetMeterProvider(mp)
	return func() {
		flush, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if errors.Join(tp.Shutdown(flush), mp.Shutdown(flush)) != nil {
			log.Print("Worker telemetry flush incomplete")
		}
	}
}

// Only controlled operation names and status codes reach telemetry. Raw errors
// can include webhook URLs or database values.
func markFailed(span trace.Span) { span.SetStatus(codes.Error, "") }

func recordDB(ctx context.Context, operation string, start, end time.Time, failed bool) {
	attrs := []attribute.KeyValue{attribute.String("db.system.name", "postgresql"), attribute.String("db.operation.name", operation)}
	ctx, span := tracer.Start(ctx, operation+" deliveries", trace.WithTimestamp(start), trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attrs...))
	if failed {
		markFailed(span)
	}
	dbDuration.Record(ctx, end.Sub(start).Seconds(), metric.WithAttributes(attrs...))
	span.End(trace.WithTimestamp(end))
}

func startWebhook(ctx context.Context) (context.Context, func(int)) {
	start := time.Now()
	method := attribute.String("http.request.method", "POST")
	ctx, span := tracer.Start(ctx, "POST", trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(method))
	return ctx, func(code int) {
		attrs := []attribute.KeyValue{method}
		if code != 0 {
			status := attribute.Int("http.response.status_code", code)
			attrs = append(attrs, status)
			span.SetAttributes(status)
		}
		if code == 0 || code >= 400 {
			markFailed(span)
		}
		httpDuration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attrs...))
		span.End()
	}
}

// Extract into a fresh carrier for each record. Duplicate parents are ambiguous.
func kafkaContext(ctx context.Context, headers []kafka.Header) context.Context {
	carrier := propagation.MapCarrier{}
	for _, h := range headers {
		switch h.Key {
		case "traceparent":
			if _, exists := carrier[h.Key]; exists {
				return ctx
			}
			carrier[h.Key] = string(h.Value)
		case "tracestate":
			carrier[h.Key] = string(h.Value)
		}
	}
	return propagation.TraceContext{}.Extract(ctx, carrier)
}
