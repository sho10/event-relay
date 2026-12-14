# Review findings

## Blocking defect observed in Docker

The Kafka-only delivery timed out. The worker repeatedly logged `expected 1 arguments, got 0`. In `worker/main.go`, `processDelivery` uses `$1` in the claim query but calls `db.QueryRow` with only the context and SQL. Both the Kafka consumer and polling workers use this code. The consumer retries the same message without committing, so subsequent messages on the partition cannot advance.

**Proposed fix for review** — Pass `deliveryID` as the query argument. The polling caller already supplies the empty string to match any due delivery. Re-run the suite before drawing conclusions about downstream behavior. No production change has been applied.

## Design observations

- **Recovery depends on polling.** A retry schedules a database deadline without publishing a new notification. A redelivered Kafka record can also be committed while a crashed worker's lease is still active because the claim returns no rows. Keep polling enabled for normal operation and monitor overdue rows. If Kafka-only recovery becomes a requirement, consider a scheduler that republishes due retries and expired leases through the outbox.
- **HTTP effects can repeat.** A crash after sending a request but before recording success leaves an ambiguous outcome. The demo receiver keeps keys in memory. Persist the idempotency key atomically with the receiver's business change and define retention around replay requirements.
- **Verification belongs to the receiver.** The worker signs the timestamp and body. The demo receiver accepts unsigned requests. The suite independently checks the raw request signature. For a receiver that handles real data, verify the MAC in constant time before processing and enforce a timestamp freshness window.
- **Concurrency has two paths.** One Kafka partition allows one active consumer per group at a time. Parallel polling can still handle multiple deliveries. Consider more partitions if measured Kafka throughput requires them.
- **Outbox publishing is at least once.** A broker acknowledgement followed by a database rollback can republish earlier records in the batch. Retain delivery ID deduplication. The broker stop/start test covers temporary unavailability. A separate fault injection test could target the exact acknowledgement-to-commit window.
