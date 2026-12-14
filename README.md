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

## Design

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
`cd api && npm install && npm run build`. These require network access for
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
recovery can repeat an HTTP call. No ordering guarantee. Dependencies are not
locked yet. Docker integration has not been executed in the generation
environment.
