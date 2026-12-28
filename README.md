# EventRelay — Event-Driven Webhook Delivery Platform

EventRelay is an event-driven webhook delivery platform designed to demonstrate
reliable asynchronous processing, distributed system resilience and webhook
lifecycle management.

Built with Next.js, NestJS, Go, Apache Kafka, PostgreSQL and Redis, the platform
provides event ingestion, transactional outbox processing, concurrent webhook
delivery, automated retries, idempotency, HMAC signing and a web-based
management dashboard.

## Key Features

- Event-driven architecture using Apache Kafka.
- Transactional outbox pattern with PostgreSQL.
- Concurrent webhook processing using Go worker pools.
- Automated retries with exponential backoff and jitter.
- Idempotent event ingestion and delivery identifiers.
- HMAC-SHA256 webhook signing.
- Redis-based per-subscription rate limiting.
- Failed delivery inspection and manual replay.
- Next.js dashboard for monitoring and managing webhook deliveries.
- Docker Compose-based local development environment.
- Automated unit and integration tests.

## Technology Stack

| Component       | Technology                               |
| --------------- | ---------------------------------------- |
| Frontend        | Next.js, React, TypeScript, Tailwind CSS |
| Backend API     | NestJS, TypeScript                       |
| Delivery Worker | Go                                       |
| Message Broker  | Apache Kafka (KRaft)                     |
| Database        | PostgreSQL                               |
| Rate Limiting   | Redis                                    |
| Infrastructure  | Docker Compose                           |

## Run

**Existing databases** need migration 001 for trace context and 002 for
outbox age metrics. New PostgreSQL volumes already include both changes
in `db/schema.sql`. For an existing Compose volume, run

```sh
docker compose up -d --wait db
docker compose exec -T db psql -U relay -d relay -v ON_ERROR_STOP=1 < db/migrations/001_outbox_trace_context.sql
docker compose exec -T db psql -U relay -d relay -v ON_ERROR_STOP=1 < db/migrations/002_outbox_age.sql
```

Both scripts can run repeatedly. Run 002 outside a transaction for the
concurrent partial index build. It adds `outbox.created_at`, defaulting to
the insert statement time. Existing rows have no historical timestamp, so
their measured age starts when 002 runs. Older publishers remain compatible.

Install Docker with Compose v2. `docker compose up --build` starts the
single-node Apache Kafka 3.9.0 broker in KRaft mode, waits for its health check,
creates the `deliveries` topic if needed, then starts the API and worker. Kafka
data is stored in the `kafka-data` named volume; PostgreSQL data remains in the
existing `pg` volume. No paid Kafka service or account is required. API listens
on localhost:3000. Demo credentials are local only.

```sh
curl -X POST localhost:3000/subscriptions -H 'x-api-key: local-demo-key' -H 'Content-Type: application/json' -d '{"url":"http://receiver:8080/ok","eventType":"order.created"}'
curl -X POST localhost:3000/events -H 'x-api-key: local-demo-key' -H 'Content-Type: application/json' -d '{"eventId":"12345678-1234-4234-8234-123456789abc","eventType":"order.created","data":{"orderId":42}}'
curl localhost:3000/deliveries -H 'x-api-key: local-demo-key'
docker compose logs receiver
```

Register `/fail` instead of `/ok` to simulate 503 and observe retries. Publish a
fresh event ID. Replay terminal failures with `POST /deliveries/<id>/replay` and
the API key. The receiver deduplicates in memory only.

## Dashboard

The Next.js, React, TypeScript and Tailwind CSS dashboard runs on
[127.0.0.1:3001](http://127.0.0.1:3001). Use Node.js 22 and npm. The dashboard
connects to an existing NestJS API on port 3000.

From the repository root, set up the frontend once:

```sh
cd dashboard
npm ci
cp .env.example .env.local
```

Set `EVENTRELAY_API_KEY` in `dashboard/.env.local` to the API service's
`API_KEY` from your running environment. For the local demo, see the API
environment in `compose.yaml`. Set `EVENTRELAY_API_URL` if the API is somewhere
other than `http://127.0.0.1:3000`. Keep both variables server-side. Restart
Next.js after changing them.

Run `npm run dev` from `dashboard/`. For a production build, run `npm run build`
followed by `npm start` instead. Both startup commands bind to loopback. Anyone
with access to the dashboard can act through its server-side API key. Add user
authentication before exposing it to a network.

- **Overview and Deliveries** use the newest 100 rows at most. The API has no
  pagination or aggregate statistics. Success rate is delivered rows divided by
  all returned rows. Activity groups those rows by local creation date and
  current status. Older days can be incomplete. Use Refresh to fetch current
  data. Replay queues a failed delivery and refreshes the list.
- **Subscriptions** registers a webhook. The API has no subscription listing
  endpoint. The dashboard keeps the signing secret out of the browser. Use the
  direct API example above when you need to capture the secret for receiver
  verification.
- **Publish event** accepts a matching event type and any valid JSON payload.
  Acceptance confirms ingestion. Check Deliveries for the webhook outcome.

## Local observability

The optional `observability` profile leaves the default startup unchanged.
Start just the monitoring services from the repository root with Docker Compose v2.

```sh
docker compose --profile observability up -d --build --wait otel-collector jaeger prometheus grafana
docker compose --profile observability ps
```

Omit the four service names to start EventRelay alongside them.

| Service | Local address | Usage |
| --- | --- | --- |
| Grafana | [127.0.0.1:3002](http://127.0.0.1:3002) | Sign in with `admin` / `admin` on first use. Open Explore and select Prometheus or Jaeger. |
| Prometheus | [127.0.0.1:9090](http://127.0.0.1:9090) | Check [targets](http://127.0.0.1:9090/targets) or query `up{job="otel-collector"}` for a value of 1. |
| Jaeger | [127.0.0.1:16686](http://127.0.0.1:16686) | Search traces by service or trace ID. |
| Collector OTLP/gRPC | `127.0.0.1:4317` | Plaintext traces and metrics |
| Collector OTLP/HTTP | `http://127.0.0.1:4318` | POST to `/v1/traces` or `/v1/metrics` |

The Collector forwards traces to Jaeger over OTLP/gRPC. Prometheus scrapes
received metrics at `otel-collector:8889/metrics` every five seconds on the
Compose network. Both services have telemetry disabled by default.

Prometheus and Grafana use named volumes. Jaeger keeps up to 10,000 traces
in memory and clears them on restart. To stop only these services, run

```sh
docker compose --profile observability stop grafana prometheus otel-collector jaeger
```

### Grafana dashboards

Grafana loads four dashboards from `observability/dashboards/` into
**Dashboards → EventRelay** on startup. To include the API and worker
metrics, first check the [existing database instructions](#run), then run

```sh
OTEL_ENABLED=true WORKER_OTEL_ENABLED=true docker compose --profile observability up -d --build
```

Open [Grafana](http://127.0.0.1:3002) and use `admin` / `admin` for the
first sign-in. Use the EventRelay menu to switch dashboards without losing
the selected time range. **Explore traces** opens the existing Jaeger data
source in Grafana Explore for that interval. Select `eventrelay-api` or
`eventrelay-worker` to investigate a slow request or delivery.

| Dashboard | What to look for |
| --- | --- |
| [System overview](http://127.0.0.1:3002/d/eventrelay-overview/system-overview) | Compare ingestion, attempts and successful deliveries. Check terminal failures, scheduled retries and current backlog by status. |
| [Delivery performance](http://127.0.0.1:3002/d/eventrelay-delivery/delivery-performance) | Compare p50, p95 and p99 end-to-end, processing and webhook times. Check HTTP response codes and Redis decisions. |
| [API and database performance](http://127.0.0.1:3002/d/eventrelay-api/api-and-database-performance) | Inspect request rate, 4xx/5xx percentage, response percentiles, PostgreSQL p95 and operation rates by calling service. |
| [Transactional outbox](http://127.0.0.1:3002/d/eventrelay-outbox/transactional-outbox) | Compare unpublished rows and oldest age with Kafka send successes and failures per second. |

The default view shows one hour and refreshes every 15 seconds. Generate
traffic using the [Run](#run) examples. Publish several distinct events
spaced at least one scrape apart. A new counter needs two samples before
Prometheus can calculate a rate. All rates and percentiles use a rolling
five-minute window. Rates are calculated per series before summation to
handle counter resets. Gauges use the maximum across reporting replicas.

Delivery success is the share of terminal outcomes that were delivered.
Retries are excluded. Observed availability is the share of API responses
without a 5xx status. An unreachable API can produce no responses, so
this cannot measure stack uptime. **Collector scrape** shows whether
Prometheus could scrape the Collector, its only configured target.
Idle counters can show zero, while missing series, empty histograms and
percentages without traffic show gaps or **No data**. A status or Redis
decision appears only after it has been recorded.

For example, these are the queries for delivery success and PostgreSQL p95.
The JSON files contain every panel query. See [Application metrics](#application-metrics)
for the counter and gauge definitions.

```promql
100 * (sum(rate(eventrelay_delivery_outcomes_total{status="delivered"}[5m])) or vector(0))
  / (sum(rate(eventrelay_delivery_outcomes_total{status=~"delivered|failed"}[5m])) > 0)

histogram_quantile(0.95, sum by (le, exported_job) (
  rate(db_client_operation_duration_seconds_bucket{exported_job=~"eventrelay-api|eventrelay-worker"}[5m])
))
```

The provider in `observability/dashboards.yaml` checks the read-only dashboard
directory every 30 seconds. Edit the version-controlled JSON files to make
persistent changes. Grafana keeps its existing named volume across restarts.

### NestJS API telemetry

Use Node.js 22 and `npm ci` in `api/` for local builds. To enable telemetry
for the API and start its dependencies and the monitoring services, run
these commands from the repository root.

```sh
OTEL_ENABLED=true docker compose --profile observability up -d --build api otel-collector prometheus grafana
curl http://127.0.0.1:3000/health
curl -H 'x-api-key: local-demo-key' http://127.0.0.1:3000/deliveries
curl -i http://127.0.0.1:3000/deliveries
```

The last call should return 401. Allow about 15 seconds for batching and
scraping. Search Jaeger for `eventrelay-api` and open the `API.list` trace
with a PostgreSQL SELECT span. In Prometheus, the Collector is the scrape
job and `exported_job` identifies the application.

| Variable | Default and meaning |
| --- | --- |
| `OTEL_ENABLED` | `false`. Set to `true` to enable telemetry for both services in Compose. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | OTLP/HTTP base URL. Compose uses `http://otel-collector:4318`, local Node uses `http://127.0.0.1:4318`. |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | Optional full URL overriding the base plus `/v1/traces`. |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | Optional full URL overriding the base plus `/v1/metrics`. |
| `OTEL_TRACES_SAMPLER_ARG` | Root trace sampling probability from 0 to 1, default 1. Incoming parent sampling decisions are respected. Metrics are independent of trace sampling. |

Set variables in the shell or root `.env` for Compose. Recreate the API with
`OTEL_ENABLED=false docker compose up -d --no-deps api` to disable export.
The API has no Collector startup dependency. Failed exports can lose data.
SIGINT and SIGTERM trigger a final SDK flush through Nest shutdown hooks.

Use these PromQL queries for request counts by status, p95 duration in seconds,
and the percentage of responses with 4xx or 5xx status. Rates require multiple
scrapes and traffic during the window.

```promql
sum by (http_response_status_code) (http_server_request_duration_seconds_count{exported_job="eventrelay-api"})

histogram_quantile(0.95, sum by (le) (rate(http_server_request_duration_seconds_bucket{exported_job="eventrelay-api"}[5m])))

100 * (sum(rate(http_server_request_duration_seconds_count{exported_job="eventrelay-api",http_response_status_code=~"[45].."}[5m])) or vector(0))
  / sum(rate(http_server_request_duration_seconds_count{exported_job="eventrelay-api"}[5m]))
```

The API instruments incoming HTTP, NestJS and PostgreSQL. PostgreSQL spans
require an active parent, excluding the background outbox polling loop.
Exported spans omit headers, raw URLs, bodies, SQL, parameter values and
exception details.

### Go worker telemetry

To enable the worker alone, run the following from the repository root.
The API and local receiver are included to generate a real delivery.

```sh
WORKER_OTEL_ENABLED=true docker compose --profile observability up -d --build api worker receiver otel-collector prometheus grafana
```

Use the subscription and event requests in [Run](#run) with a fresh event ID.
After about 15 seconds, select `eventrelay-worker` in Jaeger and open
`delivery.process`. Each claimed attempt has its own processing span with
`delivery.claim`, a `POST` client span when a webhook is sent, and
`delivery.update_status`. Both database operations have PostgreSQL client
spans. Empty claims are excluded from traces and metrics. Kafka-driven claims
inherit the producer context. Polling starts independent traces, including
when a poller claims a delivery before the Kafka consumer.

The worker uses the same `OTEL_ENABLED`, OTLP/HTTP endpoint variables and
`OTEL_TRACES_SAMPLER_ARG` as the API. In Compose, `WORKER_OTEL_ENABLED`
overrides `OTEL_ENABLED` for the worker only. For a native worker, set
`OTEL_ENABLED=true` and `OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318`.
The ratio applies to root traces. A valid Kafka parent controls sampling
for its descendants, even when the local root sampling ratio is zero.

The standard client duration histograms use seconds. These PromQL queries
count HTTP requests by response status and PostgreSQL operations by name.

```promql
sum by (http_response_status_code) (http_client_request_duration_seconds_count{exported_job="eventrelay-worker"})

sum by (db_operation_name) (db_client_operation_duration_seconds_count{exported_job="eventrelay-worker"})
```

The worker records operation names and HTTP status codes. It excludes
webhook URLs, headers, secrets, payloads, SQL, parameters and raw errors.
Export runs in the background with no Collector startup dependency. Data
can be lost during outages. On SIGINT or SIGTERM, the worker allows up to
five seconds for the SDK to flush after its processing goroutines exit.

### Application metrics

Enable the API and worker with `OTEL_ENABLED=true docker compose --profile observability up -d --build`.
Metrics are independent of trace sampling. After traffic, allow about 15 seconds
for export and scraping. Query these names in [Prometheus](http://127.0.0.1:9090).
Counters use cumulative counts. Histogram families expose `_bucket`, `_sum`
and `_count` series. Series may first appear when an operation occurs.

| Prometheus name | Type and unit | Definition |
| --- | --- | --- |
| `eventrelay_events_total` | Counter, submissions | `result="ingested"` for new events or `"duplicate"` for identical resubmissions after commit. Conflicting payloads and rollbacks are excluded. |
| `eventrelay_kafka_publications_total` | Counter, sends | `result="success"` or `"failure"` for each resolved or rejected Kafka producer send. A database rollback after broker acknowledgement can cause another send. |
| `eventrelay_outbox_unpublished` | Gauge, rows | Rows awaiting publication, including replays. |
| `eventrelay_outbox_oldest_age_seconds` | Gauge, seconds | Age of the oldest unpublished outbox row, zero when empty. |
| `eventrelay_deliveries` | Gauge, rows | Current global backlog by `status` (`pending`, `processing`, `retrying`), including jobs not yet due. |
| `eventrelay_webhook_attempts_total` | Counter, requests | HTTP calls made, including transport failures, with a committed status update. Redis deferrals are excluded. |
| `eventrelay_delivery_outcomes_total` | Counter, transitions | `status="delivered"` for successes, `"retrying"` for scheduled retries including Redis deferrals, or `"failed"` for terminal failures. |
| `eventrelay_delivery_processing_duration_seconds` | Histogram, seconds | Time from claim start through the status update, by resulting `status`. |
| `eventrelay_delivery_latency_seconds` | Histogram, seconds | Original event creation to committed `delivered` or `failed` outcome, including queue time and retries. Replay retains the original event time. |
| `eventrelay_redis_rate_limit_checks_total` | Counter, checks | Redis decision by `result` (`allowed`, `limited`, `error`). Errors defer delivery without sending HTTP. |

Worker business metrics require a successful lease-fenced update of one row.
Empty polls, duplicate messages that cannot claim work, and stale workers
contribute nothing. A webhook sent before a crash or a lost lease can still
appear in the HTTP client histogram. Counters reset on restart and are
best-effort during outages. Metrics contain no per-event identifiers.

Only the API collects global gauges. Every five seconds it reads delivery
and outbox counts independently on a dedicated single-connection pool with
a two-second statement timeout. Successful reads report all three delivery
states, including zeros. Failed reads skip the affected observations.
If `outbox.created_at` is missing, the API still reports the unpublished
count and delivery states. Apply [migration 002](#run) to restore the age
gauge. The API retries the age query once a minute until it succeeds.
Recreating an API container does not migrate an existing PostgreSQL volume.

Use `max` across replicas for
these gauges. Use `sum` of rates across workers for counters. The worker
uses its hostname as the instance identifier by default. Set a distinct
`OTEL_SERVICE_INSTANCE_ID` for each native worker sharing a host.

Example queries show ingestion and duplicate rates, Kafka failures over
ten minutes, the oldest unpublished age, backlog by status, delivery rates,
p95 successful delivery latency, and rate-limit deferrals per second.

```promql
sum by (result) (rate(eventrelay_events_total[5m]))

sum(increase(eventrelay_kafka_publications_total{result="failure"}[10m]))

max(eventrelay_outbox_oldest_age_seconds)

max by (status) (eventrelay_deliveries)

sum by (status) (rate(eventrelay_delivery_outcomes_total[5m]))

histogram_quantile(0.95, sum by (le) (rate(eventrelay_delivery_latency_seconds_bucket{status="delivered"}[5m])))

sum(rate(eventrelay_redis_rate_limit_checks_total{result="limited"}[5m]))
```

## Design

### Outbox trace context

The API stores the active span's W3C `traceparent` and optional `tracestate`
on every new outbox row in the event transaction. Duplicate events leave
existing rows unchanged. Manual replay uses the replay request's context
and inserts a new row in the same SQL statement that resets the delivery.
Missing context or disabled API telemetry leaves both columns NULL.
Only the two tracing fields are stored. Baggage, authentication headers and
other request metadata are excluded. Keep credentials out of vendor trace
state. The relay extracts each row independently and starts a Kafka producer
span named `deliveries send`. Its W3C `traceparent` and optional `tracestate`
are the only propagated headers. The key and payload remain the delivery ID.
A missing or invalid parent starts a fresh trace at the producer or worker
when tracing is enabled. With API telemetry disabled the relay sends no trace
headers. The worker does not forward trace context to webhook destinations.

### Inspect an end-to-end Kafka trace

Use a database with the [outbox migration](#run) installed. Start the stack
and temporarily run only the Kafka consumer to prevent polling from claiming
the test delivery. Use a local development environment where pausing retries
and lease recovery during this check is acceptable.

```sh
export OTEL_ENABLED=true WORKER_OTEL_ENABLED=true OTEL_TRACES_SAMPLER_ARG=1
docker compose --profile observability up -d --build --wait api receiver redis otel-collector
docker compose stop worker
docker compose build worker
docker compose run -d --rm --no-deps --name eventrelay-trace-check -e POLL_INTERVAL=0s worker
```

Once `curl -fsS localhost:3000/health` succeeds, use the subscription and
event commands in [Run](#run). Omit `eventId` to generate a fresh ID.
After about 15 seconds, open [Jaeger](http://127.0.0.1:16686), select
`eventrelay-api`, choose `deliveries send`, and click **Find Traces**.
Open the trace with both services. Look for the following spans under the
NestJS event handler, alongside its database calls.

```text
deliveries send                 eventrelay-api
└── delivery.process            eventrelay-worker
    ├── delivery.claim
    │   └── UPDATE deliveries
    ├── POST
    └── delivery.update_status
        └── UPDATE deliveries
```

A manual replay starts from the replay request's span. Restore normal
polling after inspection with the following commands.

```sh
docker stop eventrelay-trace-check
docker compose up -d --no-deps worker
```

### Delivery processing

Event, delivery rows and outbox commit atomically. The publisher sends Kafka
notifications then marks outbox rows published; duplicates are possible. Kafka
messages identify deliveries for direct worker processing, while periodic
PostgreSQL polling independently recovers missed notifications and expired
leases. Workers claim jobs with SKIP LOCKED and lease fencing. HTTP delivery is
at least once; receivers must persist idempotency keys. Retryable HTTP errors
use exponential backoff with jitter; terminal failures remain in PostgreSQL as a
logical dead-letter store. HMAC signs timestamp plus exact body. Redis throttles
each subscription to 20 attempts per fixed second. Redirects are disabled.

The Kafka consumer processes the delivery ID in each message and synchronously
commits its offset only after the database delivery update succeeds. The
separate PostgreSQL polling workers remain enabled as recovery for missed or
duplicate notifications. The topic is initialized with one partition for this
local single-broker setup.

## Verification

`cd worker && go mod tidy && go test ./...`;
`cd api && npm ci && npm run build`. These require network access for
dependencies. Integration smoke test: run the curl examples, check delivered
status, repeat the same event ID and verify no extra delivery; register failing
receiver, check retrying then failed; restart worker during delivery and verify
eventual recovery. No measured benchmarks yet.

To verify Kafka delivery without the polling fallback, keep the other services
running, stop the normal worker, then start a temporary worker with
`POLL_INTERVAL=0s` using
`docker compose run --rm --no-deps -e POLL_INTERVAL=0s worker`. Publish a fresh
event from another terminal and check that its delivery completes. Inspect
consumed offsets and assignment with
`docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group relay-workers`.
Stop the temporary worker with Ctrl+C. Do not use `docker compose down -v` when
preserving local PostgreSQL data.

## Limitations / next steps

Local single-tenant API key, static host allowlist and plaintext demo secrets;
not suitable for public deployment. Production requires tenant-scoped
authorization, secret encryption, HTTPS, DNS/IP egress controls, durable
receiver deduplication, Retry-After support, per-attempt audit history,
retention, outbox cleanup, circuit breakers, monitoring, load tests and CI. This
local setup uses a single-node Apache Kafka broker; no separate dead-letter
topic. Database polling limits throughput; benchmark before changing it. Lease
recovery can repeat an HTTP call. No ordering guarantee. Run `npm test` from the repository root for the Docker integration suite.
