# EventRelay — local backend MVP
A webhook delivery portfolio project. NestJS ingestion, PostgreSQL transactional outbox and durable job state, Kafka-compatible Redpanda notifications, Go worker pool, Redis per-subscription fixed-window throttling.

## Run
Install Docker with Compose v2. `docker compose up --build`. API listens on localhost:3000. Demo credentials are local only.

```sh
curl -X POST localhost:3000/subscriptions -H 'x-api-key: local-demo-key' -H 'Content-Type: application/json' -d '{"url":"http://receiver:8080/ok","eventType":"order.created"}'
curl -X POST localhost:3000/events -H 'x-api-key: local-demo-key' -H 'Content-Type: application/json' -d '{"eventId":"12345678-1234-4234-8234-123456789abc","eventType":"order.created","data":{"orderId":42}}'
curl localhost:3000/deliveries -H 'x-api-key: local-demo-key'
docker compose logs receiver
```
Register `/fail` instead of `/ok` to simulate 503 and observe retries. Publish a fresh event ID. Replay terminal failures with `POST /deliveries/<id>/replay` and the API key. The receiver deduplicates in memory only.

## Design
Event, delivery rows and outbox commit atomically. The publisher sends Kafka notifications then marks outbox rows published; duplicates are possible. Workers use Kafka as a wake-up signal, not the authoritative queue: periodic PostgreSQL polling recovers missed notifications and expired leases. This deliberately favors correctness and simplicity over Kafka-only throughput. Workers claim jobs with SKIP LOCKED, lease fencing and bounded concurrency. HTTP delivery is at least once; receivers must persist idempotency keys. Retryable HTTP errors use exponential backoff with jitter; terminal failures remain in PostgreSQL as a logical dead-letter store. HMAC signs timestamp plus exact body. Redis throttles each subscription to 20 attempts per fixed second. Redirects are disabled.

## Verification
`cd worker && go mod tidy && go test ./...`; `cd api && npm install && npm run build`. These require network access for dependencies. Integration smoke test: run the curl examples, check delivered status, repeat the same event ID and verify no extra delivery; register failing receiver, check retrying then failed; restart worker during delivery and verify eventual recovery. No measured benchmarks yet.

## Limitations / next steps
Local single-tenant API key, static host allowlist and plaintext demo secrets; not suitable for public deployment. Production requires tenant-scoped authorization, secret encryption, HTTPS, DNS/IP egress controls, durable receiver deduplication, Retry-After support, per-attempt audit history, retention, outbox cleanup, circuit breakers, monitoring, React dashboard, load tests and CI. Kafka is Redpanda-compatible rather than Apache Kafka itself. No separate dead-letter topic. Database polling limits throughput; benchmark before changing it. Lease recovery can repeat an HTTP call. No ordering guarantee. Dependencies are not locked yet. Docker integration has not been executed in the generation environment.
