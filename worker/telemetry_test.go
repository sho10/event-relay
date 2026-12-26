package main

import (
	"context"
	"testing"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/trace"
)

func TestKafkaContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	parent := kafka.Header{Key: "traceparent", Value: []byte("00-0123456789abcdef0123456789abcdef-0123456789abcdef-01")}
	child := kafkaContext(ctx, []kafka.Header{parent,
		{Key: "tracestate", Value: []byte("vendor=opaque")},
		{Key: "baggage", Value: []byte("key=secret")},
	})
	span := trace.SpanContextFromContext(child)
	if !span.IsRemote() || !span.IsSampled() || span.TraceID().String() != "0123456789abcdef0123456789abcdef" || span.SpanID().String() != "0123456789abcdef" || span.TraceState().String() != "vendor=opaque" {
		t.Fatalf("unexpected extracted context: %v", span)
	}
	if baggage.FromContext(child).Len() != 0 || trace.SpanContextFromContext(ctx).IsValid() {
		t.Fatal("baggage or trace context leaked")
	}
	for _, headers := range [][]kafka.Header{nil, {parent, parent}, {{Key: "traceparent", Value: []byte("invalid")}}} {
		if trace.SpanContextFromContext(kafkaContext(ctx, headers)).IsValid() {
			t.Fatal("unexpected parent")
		}
	}
	cancel()
	if child.Err() != context.Canceled {
		t.Fatal("lost worker cancellation")
	}
}
