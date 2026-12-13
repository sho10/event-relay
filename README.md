# EventRelay — local backend MVP
A webhook delivery portfolio project. NestJS ingestion, PostgreSQL transactional outbox and durable job state, Apache Kafka notifications, Go worker pool, Redis per-subscription fixed-window throttling.

## Run
Install Docker with Compose v2. `docker compose up --build` starts the single-node Apache Kafka 3.9.0 broker in KRaft mode, waits for its health check, creates the `deliveries` topic if needed, then starts the API and worker. Kafka data is stored in the `kafka-data` named volume; PostgreSQL data remains in the existing `pg` volume. No paid Kafka service or account is required. API listens on localhost:3000. Demo credentials are local only.

```sh
curl -X POST localhost:3000/subscriptions -H 'x-api-key: local-demo-key' -H 'Content-Type: application/json' -d '{"url":"http://receiver:8080/ok","eventType":"order.created"}'
curl -X POST localhost:3000/events -H 'x-api-key: local-demo-key' -H 'Content-Type: application/json' -d '{"eventId":"12345678-1234-4234-8234-123456789abc","eventType":"order.created","data":{"orderId":42}}'
curl localhost:3000/deliveries -H 'x-api-key: local-demo-key'
docker compose logs receiver
```
Register `/fail` instead of `/ok` to simulate 503 and observe retries. Publish a fresh event ID. Replay terminal failures with `POST /deliveries/<id>/replay` and the API key. The receiver deduplicates in memory only.

## Design
Event, delivery rows and outbox commit atomically. The publisher sends Kafka notifications then marks outbox rows published; duplicates are possible. Kafka messages identify deliveries for direct worker processing, while periodic PostgreSQL polling independently recovers missed notifications and expired leases. Workers claim jobs with SKIP LOCKED and lease fencing. HTTP delivery is at least once; receivers must persist idempotency keys. Retryable HTTP errors use exponential backoff with jitter; terminal failures remain in PostgreSQL as a logical dead-letter store. HMAC signs timestamp plus exact body. Redis throttles each subscription to 20 attempts per fixed second. Redirects are disabled.

The Kafka consumer processes the delivery ID in each message and synchronously commits its offset only after the database delivery update succeeds. The separate PostgreSQL polling workers remain enabled as recovery for missed or duplicate notifications. The topic is initialized with one partition for this local single-broker setup.

## Verification
`cd worker && go mod tidy && go test ./...`; `cd api && npm install && npm run build`. These require network access for dependencies. Integration smoke test: run the curl examples, check delivered status, repeat the same event ID and verify no extra delivery; register failing receiver, check retrying then failed; restart worker during delivery and verify eventual recovery. No measured benchmarks yet.

To verify Kafka delivery without the polling fallback, keep the other services running, stop the normal worker, then start a temporary worker with `POLL_INTERVAL=0s` using `docker compose run --rm --no-deps -e POLL_INTERVAL=0s worker`. Publish a fresh event from another terminal and check that its delivery completes. Inspect consumed offsets and assignment with `docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group relay-workers`. Stop the temporary worker with Ctrl+C. Do not use `docker compose down -v` when preserving local PostgreSQL data.

## Limitations / next steps
Local single-tenant API key, static host allowlist and plaintext demo secrets; not suitable for public deployment. Production requires tenant-scoped authorization, secret encryption, HTTPS, DNS/IP egress controls, durable receiver deduplication, Retry-After support, per-attempt audit history, retention, outbox cleanup, circuit breakers, monitoring, React dashboard, load tests and CI. This local setup uses a single-node Apache Kafka broker; no separate dead-letter topic. Database polling limits throughput; benchmark before changing it. Lease recovery can repeat an HTTP call. No ordering guarantee. Dependencies are not locked yet. Docker integration has not been executed in the generation environment.
