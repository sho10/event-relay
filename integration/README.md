# EventRelay integration tests

Run `npm test` from the repository root with Node.js 16.15+ and Docker Compose v2. The runner builds the API and worker, creates a random Compose project with private volumes and no host ports, and removes the project and volumes on exit. It uses the API image's Node.js, pg and KafkaJS dependencies to run a recording receiver. The host controls Docker without exposing its socket to the containers. Run the existing Go tests separately as described in the root README.

The suite runs sequentially and reports independent assertion failures before exiting nonzero. The first worker runs with `POLL_INTERVAL=0s`. The signed delivery, duplicate records and broker outage checks finish before any polling worker starts. A due control row without an outbox entry detects accidental polling. A separate Kafka consumer verifies publication even if the worker is blocked. The duplicate check waits for the consumer group's committed offset on the single partition. The outage starts after a successful publish and tests an already running API.

The crash check holds a webhook open while the host kills the worker. The test starts recovery polling and advances the lease expiry in PostgreSQL to avoid a minute-long wait. The concurrency check holds requests until two distinct container addresses have contacted the receiver. The retry check observes the first actual wait and inspects all five scheduled delays, advancing later deadlines in PostgreSQL. Replay uses a separately seeded failed row and checks both delivery and publication of a second outbox record with polling enabled.

See [review findings](findings.md) for limitations and potential changes.
