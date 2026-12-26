const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { createServer } = require("node:http");
const { once } = require("node:events");
const { setTimeout: sleep } = require("node:timers/promises");
const { test, before, after } = require("node:test");
const { Client } = require("pg");
const { Kafka, logLevel } = require("kafkajs");
const db = new Client({ connectionString: process.env.DATABASE_URL });
const eventType = "metrics-" + randomUUID();

async function until(label, check, timeout = 60000) {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    const result = await check();
    if (result) return result;
    await sleep(500);
  }
  throw Error("Timed out waiting for " + label);
}

async function post(path, body) {
  const response = await fetch("http://traced:3000/" + path, {
    method: "POST",
    headers: {
      "x-api-key": process.env.API_KEY,
      "content-type": "application/json",
      // Explicitly unsampled: the metrics must still be exported.
      traceparent:
        "00-" + randomUUID().replaceAll("-", "") + "-123456789abcdef0-00",
    },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(5000),
  });
  assert.equal(response.status, 201);
  return response.json();
}

async function publish(eventId = randomUUID()) {
  return post("events", { eventId, eventType, data: {} });
}
function state(eventId, status) {
  return until(
    status,
    async () =>
      (
        await db.query(
          "SELECT id FROM deliveries WHERE event_id=$1 AND status=$2",
          [eventId, status],
        )
      ).rows[0]?.id,
  );
}

async function snapshot() {
  const query = encodeURIComponent('{__name__=~"eventrelay_.*"}');
  const response = await fetch(
    "http://prometheus:9090/api/v1/query?query=" + query,
  );
  const { data } = await response.json();
  const values = {};
  for (const { metric, value } of data.result) {
    const name = metric.__name__.replace(/^eventrelay_/, "");
    if (name.endsWith("_bucket")) continue;
    const key = [name, metric.result || metric.status]
      .filter(Boolean)
      .join("/");
    assert.equal(values[key], undefined, "duplicate series for " + key);
    values[key] = Number(value[1]);
  }
  return values;
}
async function verify(expected) {
  let actual;
  try {
    await until(
      "Prometheus",
      async () => {
        actual = await snapshot();
        return Object.entries(expected).every(([k, v]) =>
          typeof v === "function" ? v(actual[k]) : actual[k] === v,
        );
      },
      90000,
    );
  } finally {
    console.log("Prometheus snapshot", actual);
  }
}

before(async () => {
  await db.connect();
  await until("API", () =>
    fetch("http://traced:3000/health")
      .then((r) => r.ok)
      .catch(() => false),
  );
  await post("subscriptions", {
    eventType,
    url: "http://receiver:8080/metrics",
  });
});
after(() => db.end());

if (process.env.BROKER_OFFLINE) {
  test("Kafka failures leave visible outbox and delivery backlogs", async () => {
    await publish();
    await verify({
      "kafka_publications_total/failure": (v) => v >= 1,
      outbox_unpublished: (v) => v >= 1,
      outbox_oldest_age_seconds: (v) => v > 0,
      "deliveries/pending": (v) => v >= 1,
    });
  });
} else {
  test("unsampled committed attempts, terminal outcomes, retry and duplicate suppression", async (t) => {
    const kafka = new Kafka({
      brokers: [process.env.KAFKA_BROKER],
      logLevel: logLevel.ERROR,
    });
    const producer = kafka.producer();
    await producer.connect();
    t.after(() => producer.disconnect());
    const responses = [503, 204, 400, 204];
    const receiver = createServer((req, res) => {
      req.resume();
      res.writeHead(responses.shift() ?? 500).end();
    });
    receiver.listen(8080);
    await once(receiver, "listening");
    t.after(() => receiver.close());

    const { eventId } = await publish();
    assert.equal((await publish(eventId)).duplicate, true);
    const id = await state(eventId, "retrying");
    await verify({
      "deliveries/retrying": (v) => v >= 1,
      "delivery_outcomes_total/retrying": 1,
    });
    await until(
      "retry due",
      async () =>
        (
          await db.query(
            "SELECT next_at<=now() AS due FROM deliveries WHERE id=$1",
            [id],
          )
        ).rows[0].due,
    );
    // Polling is disabled. Redeliver a due record twice, then use later
    // messages in the same partition as a barrier for the duplicate.
    const record = { key: id, value: id };
    await producer.send({ topic: "deliveries", messages: [record, record] });
    await state(eventId, "delivered");
    await state((await publish()).eventId, "failed");
    await state((await publish()).eventId, "delivered");
    assert.equal(responses.length, 0);
    await verify({
      "events_total/ingested": 3,
      "events_total/duplicate": 1,
      "kafka_publications_total/success": 3,
      outbox_unpublished: 0,
      outbox_oldest_age_seconds: 0,
      webhook_attempts_total: 4,
      "redis_rate_limit_checks_total/allowed": 4,
      "delivery_outcomes_total/delivered": 2,
      "delivery_outcomes_total/failed": 1,
      "delivery_outcomes_total/retrying": 1,
      "delivery_processing_duration_seconds_count/delivered": 2,
      "delivery_processing_duration_seconds_count/failed": 1,
      "delivery_processing_duration_seconds_count/retrying": 1,
      "delivery_latency_seconds_count/delivered": 2,
      "delivery_latency_seconds_count/failed": 1,
      "delivery_latency_seconds_sum/delivered": (v) => v >= 2,
    });
  });
}
