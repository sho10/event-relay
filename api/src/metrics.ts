import { metrics } from "@opentelemetry/api";
import { Pool } from "pg";

const meter = metrics.getMeter("eventrelay-api");
export const submissions = meter.createCounter("eventrelay.events", {
  description: "Committed event submissions by result",
});
export const publications = meter.createCounter(
  "eventrelay.kafka.publications",
  {
    description: "Kafka send attempts by broker result",
  },
);

// One snapshot for all global gauges per export. Never borrow connections
// from the delivery path or start a query for every worker or HTTP request.
export function observeBacklogs() {
  const db = new Pool({
    connectionString: process.env.DATABASE_URL,
    max: 1,
    connectionTimeoutMillis: 1000,
    statement_timeout: 2000,
    allowExitOnIdle: true,
  });
  db.on("error", () => console.warn("Backlog metrics connection lost"));
  const outbox = meter.createObservableGauge("eventrelay.outbox.unpublished");
  const age = meter.createObservableGauge("eventrelay.outbox.oldest.age", {
    unit: "s",
  });
  const deliveries = meter.createObservableGauge("eventrelay.deliveries");
  meter.addBatchObservableCallback(
    async (result) => {
      try {
        const {
          rows: [row],
        } = await db.query(`
        SELECT * FROM (
          SELECT count(*) AS unpublished,
                 greatest(0, extract(epoch FROM statement_timestamp() - min(created_at))) AS age
          FROM outbox WHERE published_at IS NULL
        ) backlog CROSS JOIN (
          SELECT count(*) FILTER (WHERE status='pending') AS pending,
                 count(*) FILTER (WHERE status='processing') AS processing,
                 count(*) FILTER (WHERE status='retrying') AS retrying
          FROM deliveries WHERE status IN ('pending','processing','retrying')
        ) active`);
        result.observe(outbox, Number(row.unpublished));
        result.observe(age, Number(row.age));
        for (const status of ["pending", "processing", "retrying"]) {
          result.observe(deliveries, Number(row[status]), { status });
        }
      } catch {
        // A failed read is not an empty queue.
        console.warn("Backlog metrics snapshot unavailable");
      }
    },
    [outbox, age, deliveries],
  );
  return db;
}
