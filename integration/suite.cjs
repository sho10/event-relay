const assert = require("node:assert/strict");
const { createHmac, randomUUID } = require("node:crypto");
const { createServer } = require("node:http");
const { once } = require("node:events");
const { setTimeout: sleep } = require("node:timers/promises");
const { Pool } = require("pg");
const { Kafka, logLevel } = require("kafkajs");
const db = new Pool({ connectionString: process.env.DATABASE_URL });
const kafka = new Kafka({
  brokers: [process.env.KAFKA_BROKER],
  logLevel: logLevel.ERROR,
});
const topic = "deliveries";
const calls = [];
let code = 204;
const server = createServer(async (req, res) => {
  const chunks = [];
  for await (const chunk of req) chunks.push(chunk);
  const body = Buffer.concat(chunks);
  calls.push({
    body,
    headers: req.headers,
    peer: req.socket.remoteAddress,
    res,
    time: Date.now(),
    event: JSON.parse(body),
  });
  if (code) res.writeHead(code).end();
});
async function control(action) {
  console.log("compose " + action);
  await once(process.stdin, "data");
}
async function until(label, check, timeout = 15000) {
  const end = Date.now() + timeout;
  do {
    const value = await check();
    if (value) return value;
    await sleep(100);
  } while (Date.now() < end);
  throw Error("Timed out waiting for " + label);
}
async function api(
  path,
  body,
  status = body ? 201 : 200,
  key = process.env.API_KEY,
) {
  const r = await fetch("http://api:3000/" + path, {
    method: body ? "POST" : "GET",
    headers: {
      "content-type": "application/json",
      ...(key ? { "x-api-key": key } : {}),
    },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(5000),
  });
  const result = await r.json();
  assert.equal(r.status, status, path + " " + JSON.stringify(result));
  return result;
}
const data = { order: 42, text: "café & <tea>" };
const subscribe = (eventType) =>
  api("subscriptions", { eventType, url: "http://receiver:8080/hook" });
async function publish(eventType) {
  const { eventId, duplicate } = await api("events", { eventType, data });
  assert.equal(duplicate, false);
  return eventId;
}
async function row(id) {
  const { rows } = await db.query(
    "SELECT * FROM deliveries WHERE event_id=$1",
    [id],
  );
  assert.equal(rows.length, 1);
  return rows[0];
}
function state(id, status, attempts) {
  return until(id + " " + status + " " + attempts, async () => {
    const d = await row(id);
    return d.status === status && d.attempts === attempts && d;
  });
}
const received = (id) => calls.filter((c) => c.event.eventId === id);
let failures = 0;
async function check(name, run) {
  try {
    await run();
    console.log("PASS " + name);
  } catch (error) {
    failures++;
    console.error("FAIL " + name, error);
  } finally {
    code = 204;
  }
}
async function main() {
  server.listen(8080);
  await until("API", () => api("health").catch(() => false));
  await check("authentication and destination validation", async () => {
    for (const key of [null, "wrong-demo-key"]) {
      for (const path of [
        "subscriptions",
        "events",
        "deliveries",
        "deliveries/" + randomUUID() + "/replay",
      ])
        await api(path, path === "deliveries" ? undefined : {}, 401, key);
    }
    for (const url of [
      "invalid",
      "ftp://receiver",
      "http://user:pw@receiver",
      "http://receiver.example",
      "http://127.0.0.1",
    ])
      await api("subscriptions", { url, eventType: "bad" }, 400);
    assert.equal((await db.query("select * from subscriptions")).rowCount, 0);
  });

  const { secret } = await subscribe("signed");
  // A due row without an outbox record would be picked up by any active poller.
  const sentinel = randomUUID();
  await db.query(
    "INSERT INTO events(id,event_type,payload) VALUES($1,'signed','{}')",
    [sentinel],
  );
  await db.query(
    "INSERT INTO deliveries(id,event_id,subscription_id) SELECT $1,$2,id FROM subscriptions WHERE event_type='signed'",
    [randomUUID(), sentinel],
  );
  const id = await publish("signed");
  const d = await row(id);
  await check("Kafka-only delivery and HMAC", async () => {
    await state(id, "delivered", 1);
    const [{ body, headers, event }] = received(id);
    assert.deepEqual(event, { eventId: id, eventType: "signed", data });
    assert.equal(headers["idempotency-key"], d.id);
    const stamp = headers["x-event-timestamp"];
    assert.match(stamp, /^\d{10}$/);
    const mac = (bytes) =>
      createHmac("sha256", secret)
        .update(stamp + ".")
        .update(bytes)
        .digest("hex");
    assert.equal(headers["x-event-signature"], mac(body));
    assert.notEqual(
      headers["x-event-signature"],
      mac(Buffer.concat([body, Buffer.from(" ")])),
    );
  });
  await check("duplicate Kafka records", async () => {
    const producer = kafka.producer(),
      admin = kafka.admin();
    try {
      await producer.connect();
      await admin.connect();
      const [sent] = await producer.send({
        topic,
        messages: [
          { key: d.id, value: d.id },
          { key: d.id, value: d.id },
        ],
      });
      await until("duplicate offsets committed", async () => {
        const [group] = await admin.fetchOffsets({
          groupId: "relay-workers",
          topics: [topic],
        });
        return (
          Number(group.partitions[0].offset) >= Number(sent.baseOffset) + 2
        );
      });
      assert.equal(received(id).length, 1);
      assert.equal((await row(id)).attempts, 1);
    } finally {
      await producer.disconnect();
      await admin.disconnect();
    }
  });

  await control("offline");
  const outage = await publish("signed");
  const pending = await state(outage, "pending", 0);
  const outbox = async (delivery) =>
    (
      await db.query("SELECT published_at FROM outbox WHERE delivery_id=$1", [
        delivery,
      ])
    ).rows;
  await check("durable outbox while offline", async () => {
    await sleep(1800);
    assert.deepEqual(await outbox(pending.id), [{ published_at: null }]);
    assert.equal(received(outage).length, 0);
  });
  await control("online");
  await check("outbox recovery and Kafka publication", async () => {
    await until(
      "outbox published",
      async () => (await outbox(pending.id))[0].published_at,
      60000,
    );
    // Inspect real broker records independently of worker progress.
    const observer = kafka.consumer({ groupId: "audit-" + randomUUID() });
    const records = [];
    await observer.connect();
    try {
      await observer.subscribe({ topic, fromBeginning: true });
      await observer.run({
        eachMessage: async ({ message }) => {
          records.push(message.value.toString());
        },
      });
      await until(
        "initial and recovered records",
        () => records.includes(d.id) && records.includes(pending.id),
      );
    } finally {
      await observer.disconnect();
    }
  });
  await check("delivery after broker restart", async () => {
    await state(outage, "delivered", 1);
    assert.equal(received(outage).length, 1);
  });
  await check("polling disabled", async () => {
    assert.equal((await row(sentinel)).status, "pending");
    assert.equal(received(sentinel).length, 0);
    await db.query("DELETE FROM deliveries WHERE event_id=$1", [sentinel]);
  });
  await check("crash and expired lease recovery", async () => {
    code = 0;
    const crashed = await publish("signed");
    await until("in-flight request", () => received(crashed).length);
    const claimed = await state(crashed, "processing", 0);
    assert.ok(claimed.lease_until > Date.now());
    await control("crash");
    assert.equal(
      (await row(crashed)).status,
      "processing",
      "worker must die before HTTP timeout",
    );
    code = 204;
    await control("restart");
    await control("recover");
    assert.equal(received(crashed).length, 1);
    await db.query(
      "UPDATE deliveries SET lease_until=now()-interval '1 second' WHERE id=$1",
      [claimed.id],
    );
    await state(crashed, "delivered", 1);
    assert.deepEqual(
      received(crashed).map((c) => c.headers["idempotency-key"]),
      [claimed.id, claimed.id],
    );
  });
  await check("concurrent workers", async () => {
    await control("parallel");
    code = 0;
    const batch = await Promise.all(
      Array.from({ length: 12 }, () => publish("signed")),
    );
    const requests = () => calls.filter((c) => batch.includes(c.event.eventId));
    await until(
      "two workers holding requests",
      () => new Set(requests().map((c) => c.peer)).size >= 2,
      9000,
    );
    code = 204;
    for (const c of requests()) c.res.writeHead(204).end();
    await Promise.all(batch.map((id) => state(id, "delivered", 1)));
    assert.equal(requests().length, batch.length);
  });
  await check("backoff and six-attempt limit", async () => {
    await subscribe("retry");
    code = 503;
    const failed = await publish("retry");
    for (let i = 1; i <= 5; i++) {
      const retry = await state(failed, "retrying", i);
      assert.equal(retry.last_error, "HTTP 503");
      const elapsed = retry.next_at - received(failed)[i - 1].time;
      assert.ok(
        elapsed >= 2 ** i * 1000 - 100 && elapsed <= 2 ** i * 1000 + 3000,
        "scheduled delay " + elapsed,
      );
      // Observe the first retry in real time, then advance later deadlines.
      if (i > 1)
        await db.query("UPDATE deliveries SET next_at=now() WHERE id=$1", [
          retry.id,
        ]);
    }
    const terminal = await state(failed, "failed", 6);
    assert.ok(received(failed)[1].time - received(failed)[0].time >= 1900);
    await db.query("UPDATE deliveries SET next_at=now() WHERE id=$1", [
      terminal.id,
    ]);
    await sleep(600);
    assert.equal(received(failed).length, 6);
    assert.equal(terminal.last_error, "HTTP 503");
  });
  // Seed an independent failed delivery so replay can run even if retries fail.
  const failed = randomUUID();
  const terminal = { id: randomUUID() };
  await db.query(
    "INSERT INTO events(id,event_type,payload) VALUES($1,'signed','{}')",
    [failed],
  );
  await db.query(
    "INSERT INTO deliveries(id,event_id,subscription_id,status,attempts,last_error) SELECT $1,$2,id,'failed',6,'HTTP 503' FROM subscriptions WHERE event_type='signed'",
    [terminal.id, failed],
  );
  await db.query(
    "INSERT INTO outbox(delivery_id,published_at) VALUES($1,now())",
    [terminal.id],
  );
  await check("replay API and outbox", async () => {
    code = 204;
    const path = "deliveries/" + terminal.id + "/replay";
    assert.deepEqual(await api(path, {}), { id: terminal.id });

    await until("published replay", async () => {
      const rows = await outbox(terminal.id);
      return rows.length === 2 && rows.every((r) => r.published_at);
    });

    await api(path, {}, 404);
  });
  await check("replayed webhook", async () => {
    await state(failed, "delivered", 1);
    assert.equal(received(failed).length, 1);
    assert.equal(received(failed)[0].headers["idempotency-key"], terminal.id);
  });
}
main().then(
  () => process.exit(failures ? 1 : 0),
  (err) => {
    console.error(err);
    process.exit(1);
  },
);
