import { metrics } from "@opentelemetry/api";
import { DatabaseError, Pool } from "pg";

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

// Keep outbox schema errors isolated from the delivery counts. Older volumes
// can still report unpublished rows until migration 002 supplies created_at.
function outboxReader(db: Pool) {
  let retryAgeAt = 0;
  return async () => {
    if (Date.now() >= retryAgeAt) {
      try {
        const { rows } = await db.query(`
          SELECT count(*) AS unpublished,
                 greatest(0, extract(epoch FROM statement_timestamp() - min(created_at))) AS age
          FROM outbox WHERE published_at IS NULL`);
        return rows[0];
      } catch (error) {
        if (!(error instanceof DatabaseError && error.code === "42703"))
          throw error;
        console.warn(
          "Outbox age unavailable: apply db/migrations/002_outbox_age.sql",
        );
        retryAgeAt = Date.now() + 60_000;
      }
    }
    const { rows } = await db.query(
      "SELECT count(*) AS unpublished FROM outbox WHERE published_at IS NULL",
    );
    return rows[0];
  };
}

// Use the same dedicated connection for both aggregates on each export.
export function observeBacklogs(connectionString = process.env.DATABASE_URL) {
  const db = new Pool({
    connectionString,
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
  const readOutbox = outboxReader(db);
  meter.addBatchObservableCallback(
    async (result) => {
      try {
        const {
          rows: [row],
        } = await db.query(`
          SELECT count(*) FILTER (WHERE status='pending') AS pending,
                 count(*) FILTER (WHERE status='processing') AS processing,
                 count(*) FILTER (WHERE status='retrying') AS retrying
          FROM deliveries WHERE status IN ('pending','processing','retrying')
        `);
        for (const status of ["pending", "processing", "retrying"]) {
          result.observe(deliveries, Number(row[status]), { status });
        }
      } catch {
        // A failed read is not an empty queue.
        console.warn("Delivery backlog metrics unavailable");
      }

      try {
        const row = await readOutbox();
        result.observe(outbox, Number(row.unpublished));
        if (row.age != null) result.observe(age, Number(row.age));
      } catch {
        console.warn("Outbox backlog metrics unavailable");
      }
    },
    [outbox, age, deliveries],
  );
  return db;
}
