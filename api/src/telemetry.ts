import {
  context,
  propagation,
  ROOT_CONTEXT,
  SpanKind,
  SpanStatusCode,
  trace,
} from "@opentelemetry/api";
import { OTLPMetricExporter } from "@opentelemetry/exporter-metrics-otlp-http";
import { OTLPTraceExporter } from "@opentelemetry/exporter-trace-otlp-http";
import { HttpInstrumentation } from "@opentelemetry/instrumentation-http";
import { NestInstrumentation } from "@opentelemetry/instrumentation-nestjs-core";
import { PgInstrumentation } from "@opentelemetry/instrumentation-pg";
import {
  createAllowListAttributesProcessor,
  PeriodicExportingMetricReader,
} from "@opentelemetry/sdk-metrics";
import { NodeSDK } from "@opentelemetry/sdk-node";
import {
  BatchSpanProcessor,
  ParentBasedSampler,
  ReadableSpan,
  TraceIdRatioBasedSampler,
} from "@opentelemetry/sdk-trace-base";

const httpLabels = [
  "http.request.method",
  "http.response.status_code",
  "http.route",
];
const allowed = new Set([
  ...httpLabels,
  "db.system",
  "db.operation.name",
  "nestjs.type",
  "nestjs.controller",
  "nestjs.callback",
  "nestjs.module",
]);

// Framework spans can include raw URLs, SQL and exception messages.
class SafeBatchProcessor extends BatchSpanProcessor {
  override onEnd(span: ReadableSpan) {
    const attributes = Object.fromEntries(
      Object.entries(span.attributes).filter(([key]) => allowed.has(key)),
    );
    const context = span.spanContext();
    super.onEnd({
      name: span.name,
      kind: span.kind,
      spanContext: () => context,
      parentSpanContext: span.parentSpanContext,
      startTime: span.startTime,
      endTime: span.endTime,
      duration: span.duration,
      ended: span.ended,
      resource: span.resource,
      instrumentationScope: span.instrumentationScope,
      droppedAttributesCount: span.droppedAttributesCount,
      droppedEventsCount: span.droppedEventsCount,
      droppedLinksCount: span.droppedLinksCount,
      attributes,
      events: [],
      links: [],
      status: { code: span.status.code },
    });
  }
}

function startTelemetry() {
  const env = process.env;
  if (env.OTEL_ENABLED !== "true") return;
  try {
    const base = (
      env.OTEL_EXPORTER_OTLP_ENDPOINT || "http://127.0.0.1:4318"
    ).replace(/\/$/, "");
    const ratio = Number(env.OTEL_TRACES_SAMPLER_ARG || "1");
    if (!(ratio >= 0 && ratio <= 1)) throw new Error("Invalid sampling ratio");
    env.OTEL_SEMCONV_STABILITY_OPT_IN = "http";
    const sdk = new NodeSDK({
      serviceName: "eventrelay-api",
      sampler: new ParentBasedSampler({
        root: new TraceIdRatioBasedSampler(ratio),
      }),
      logRecordProcessors: [],
      spanProcessors: [
        new SafeBatchProcessor(
          new OTLPTraceExporter({
            url: env.OTEL_EXPORTER_OTLP_TRACES_ENDPOINT || base + "/v1/traces",
            timeoutMillis: 2000,
          }),
        ),
      ],
      metricReaders: [
        new PeriodicExportingMetricReader({
          exporter: new OTLPMetricExporter({
            url:
              env.OTEL_EXPORTER_OTLP_METRICS_ENDPOINT || base + "/v1/metrics",
            timeoutMillis: 2000,
          }),
          exportIntervalMillis: 5000,
        }),
      ],
      views: [
        {
          instrumentName: "http.server.request.duration",
          attributesProcessors: [
            createAllowListAttributesProcessor(httpLabels),
          ],
        },
      ],
      instrumentations: [
        new HttpInstrumentation({
          disableOutgoingRequestInstrumentation: true,
        }),
        new NestInstrumentation(),
        new PgInstrumentation({
          requireParentSpan: true,
          enhancedDatabaseReporting: false,
        }),
      ],
    });
    sdk.start();
    return sdk;
  } catch {
    console.warn(
      "Could not initialize API telemetry. Continuing without export.",
    );
  }
}

export const telemetry = startTelemetry();

// Serialize the current local span, never the caller's raw request headers.
export function outboxTraceContext(): [string | null, string | null] {
  if (!telemetry) return [null, null];
  const carrier: Record<string, string> = {};
  propagation.inject(propagation.deleteBaggage(context.active()), carrier);
  if (!carrier.traceparent) return [null, null];
  return [carrier.traceparent, carrier.tracestate || null];
}

type OutboxRow = {
  delivery_id: string;
  traceparent: string | null;
  tracestate: string | null;
};

export async function publishDelivery(
  row: OutboxRow,
  send: (headers?: Record<string, string>) => Promise<unknown>,
) {
  if (!telemetry) return send();

  // A relay batch can contain unrelated requests. Never inherit the loop's context.
  const parent = propagation.extract(ROOT_CONTEXT, {
    traceparent: row.traceparent ?? undefined,
    tracestate: row.tracestate ?? undefined,
  });
  return trace.getTracer("eventrelay-api").startActiveSpan(
    "deliveries send",
    {
      kind: SpanKind.PRODUCER,
      attributes: {
        "messaging.system": "kafka",
        "messaging.destination.name": "deliveries",
        "messaging.operation.type": "send",
      },
    },
    parent,
    async (span) => {
      try {
        const [traceparent, tracestate] = outboxTraceContext();
        return await send(
          traceparent
            ? { traceparent, ...(tracestate && { tracestate }) }
            : undefined,
        );
      } catch (error) {
        span.setStatus({ code: SpanStatusCode.ERROR });
        throw error;
      } finally {
        span.end();
      }
    },
  );
}
