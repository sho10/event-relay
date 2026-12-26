const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { readFileSync } = require("node:fs");
const { setTimeout: sleep } = require("node:timers/promises");
const { test, before, after } = require("node:test");
const { Client } = require("pg");
const db = new Client({ connectionString: process.env.DATABASE_URL });
const eventType = "context-" + randomUUID();
const body = () => ({ eventId: randomUUID(), eventType, data: {} });

async function post(host, path, data, traceId, expected = 201) {
  const response = await fetch("http://" + host + ":3000/" + path, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      "x-api-key": process.env.API_KEY,
      baggage: "secret=private",
      traceparent: "00-" + traceId + "-123456789abcdef0-01",
      tracestate: "vendor=opaque",
    },
    body: JSON.stringify(data),
    signal: AbortSignal.timeout(5000),
  });
  assert.equal(response.status, expected);
  return response.json();
}

async function entries(eventId) {
  return (
    await db.query(
      "SELECT delivery_id,traceparent,tracestate FROM outbox o JOIN deliveries d ON d.id=o.delivery_id WHERE d.event_id=$1 ORDER BY o.id",
      [eventId],
    )
  ).rows;
}

const traceId = () => randomUUID().replaceAll("-", "");
function verify(row, id) {
  assert.match(row.traceparent, new RegExp("^00-" + id + "-[0-9a-f]{16}-01$"));
  assert.notEqual(row.traceparent.split("-")[2], "123456789abcdef0");
  assert.equal(row.tracestate, "vendor=opaque");
}

before(async () => {
  await db.connect();
  for (let i = 0; i < 60; i++) {
    if (
      await fetch("http://traced:3000/health")
        .then((r) => r.ok)
        .catch(() => false)
    )
      break;
    await sleep(500);
  }
  await post(
    "api",
    "subscriptions",
    { eventType, url: "http://receiver:8080/ok" },
    traceId(),
  );
});
after(() => db.end());

test("migration preserves legacy rows and can run twice", async () => {
  const sql = readFileSync("migration.sql", "utf8");
  await db.query("BEGIN");
  try {
    await db.query(
      "CREATE TEMP TABLE outbox(id bigserial PRIMARY KEY, delivery_id uuid, published_at timestamptz)",
    );
    await db.query("INSERT INTO outbox DEFAULT VALUES");
    await db.query(sql);
    await db.query(sql);
    assert.deepEqual(
      (await db.query("SELECT traceparent,tracestate FROM outbox")).rows,
      [{ traceparent: null, tracestate: null }],
    );
  } finally {
    await db.query("ROLLBACK");
  }
});

for (const host of ["api", "traced"]) {
  test(host + " publication, duplicate and manual replay", async () => {
    const event = body();
    const original = traceId(),
      replay = traceId();
    await post(host, "events", event, original);
    const [first] = await entries(event.eventId);
    const duplicate = await post(host, "events", event, traceId());
    assert.equal(duplicate.duplicate, true);
    assert.deepEqual(await entries(event.eventId), [first]);
    await db.query("UPDATE deliveries SET status='failed' WHERE id=$1", [
      first.delivery_id,
    ]);
    await post(host, "deliveries/" + first.delivery_id + "/replay", {}, replay);
    const rows = await entries(event.eventId);
    assert.equal(rows.length, 2);
    assert.deepEqual(rows[0], first);
    if (host === "traced") {
      verify(rows[0], original);
      verify(rows[1], replay);
    } else {
      for (const row of rows) {
        assert.equal(row.traceparent, null);
        assert.equal(row.tracestate, null);
      }
    }
  });
}

test("rejected outbox inserts roll back event creation and replay", async () => {
  const existing = body(),
    rejected = body();
  await post("api", "events", existing, traceId());
  const [first] = await entries(existing.eventId);
  await db.query(
    "UPDATE deliveries SET status='failed', attempts=6 WHERE id=$1",
    [first.delivery_id],
  );
  // Reject only this trace, leaving existing rows and relay updates valid.
  const id = traceId();
  await db.query(
    "ALTER TABLE outbox ADD CONSTRAINT reject_probe CHECK (split_part(traceparent,'-',2) <> '" +
      id +
      "') NOT VALID",
  );
  try {
    await post("traced", "events", rejected, id, 500);
    for (const sql of [
      "SELECT id FROM events WHERE id=$1",
      "SELECT id FROM deliveries WHERE event_id=$1",
    ]) {
      assert.equal((await db.query(sql, [rejected.eventId])).rowCount, 0);
    }
    await post(
      "traced",
      "deliveries/" + first.delivery_id + "/replay",
      {},
      id,
      500,
    );
    assert.deepEqual(
      (
        await db.query("SELECT status,attempts FROM deliveries WHERE id=$1", [
          first.delivery_id,
        ])
      ).rows,
      [{ status: "failed", attempts: 6 }],
    );
    assert.deepEqual(await entries(existing.eventId), [first]);
  } finally {
    await db.query("ALTER TABLE outbox DROP CONSTRAINT reject_probe");
  }
});
