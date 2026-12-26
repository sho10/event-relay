const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { createServer } = require("node:http");
const { once } = require("node:events");
const { setTimeout: sleep } = require("node:timers/promises");
const { test, before, after } = require("node:test");
const { Client } = require("pg");
const { Kafka, logLevel } = require("kafkajs");

const db = new Client({ connectionString: process.env.DATABASE_URL });
const kafka = new Kafka({
  brokers: [process.env.KAFKA_BROKER],
  logLevel: logLevel.ERROR,
});
const observer = kafka.consumer({ groupId: "trace-check-" + randomUUID() });
const producer = kafka.producer();
const topic = "deliveries";
const records = [];
const calls = [];
let status = 400;
const receiver = createServer((req, res) => {
  req.resume();
  calls.push(req.headers);
  res.writeHead(status).end();
});
const eventType = "trace-" + randomUUID();
const marker = randomUUID();
let subscription;

async function until(label, check) {
  const deadline = Date.now() + 45000;
  while (Date.now() < deadline) {
    const result = await check();
    if (result) return result;
    await sleep(250);
  }
  throw Error("Timed out waiting for " + label);
}

async function post(path, body, id = randomUUID().replaceAll("-", "")) {
  const res = await fetch("http://traced:3000/" + path, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      "x-api-key": process.env.API_KEY,
      traceparent: "00-" + id + "-123456789abcdef0-01",
      tracestate: "vendor=opaque",
      baggage: "secret=" + marker,
    },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(5000),
  });
  assert.equal(res.status, 201);
  return res.json();
}

before(async () => {
  receiver.listen(8080);
  await once(receiver, "listening");
  await db.connect();
  await observer.connect();
  await producer.connect();
  await observer.subscribe({ topic, fromBeginning: true });
  await observer.run({
    eachMessage: async ({ message }) => {
      records.push(message);
    },
  });
  await until("traced API", () =>
    fetch("http://traced:3000/health")
      .then((r) => r.ok)
      .catch(() => false),
  );
  subscription = await post("subscriptions", {
    eventType,
    url: "http://receiver:8080/ok",
  });
});
after(async () => {
  await observer.disconnect();
  await producer.disconnect();
  await db.end();
  receiver.close();
});

async function delivery(eventId, expected) {
  return until(
    expected,
    async () =>
      (
        await db.query(
          "SELECT id FROM deliveries WHERE event_id=$1 AND status=$2",
          [eventId, expected],
        )
      ).rows[0]?.id,
  );
}

async function verifyTrace(id, deliveryId, index) {
  const message = await until(
    "Kafka record",
    () => records.filter((m) => m.value.toString() === deliveryId)[index],
  );
  assert.equal(message.key.toString(), deliveryId);
  assert.deepEqual(Object.keys(message.headers).sort(), [
    "traceparent",
    "tracestate",
  ]);
  assert.equal(message.headers.tracestate.toString(), "vendor=opaque");
  const row = (
    await db.query(
      "SELECT traceparent FROM outbox WHERE delivery_id=$1 ORDER BY id",
      [deliveryId],
    )
  ).rows[index];
  const trace = await until("Jaeger trace " + id, async () => {
    const res = await fetch("http://jaeger:16686/api/traces/" + id);
    if (res.status === 404) return;
    assert.ok(res.ok);
    const t = (await res.json()).data?.[0];
    if (
      t?.spans.some((s) => s.operationName === "delivery.process") &&
      t.spans.some((s) => s.operationName === "deliveries send")
    )
      return t;
  });
  const spans = trace.spans;
  const find = (name, parent) => {
    const span = spans.find(
      (s) =>
        s.operationName === name &&
        (!parent ||
          s.references.some(
            (r) => r.spanID === parent.spanID && r.refType === "CHILD_OF",
          )),
    );
    assert.ok(span, "missing " + name + " under " + parent?.operationName);
    return span;
  };
  const active = spans.find((s) => s.spanID === row.traceparent.split("-")[2]);
  assert.ok(active);
  const send = find("deliveries send", active);
  assert.equal(trace.processes[send.processID].serviceName, "eventrelay-api");
  assert.equal(
    message.headers.traceparent.toString(),
    "00-" + id + "-" + send.spanID + "-01",
  );
  const processSpan = find("delivery.process", send);
  assert.equal(
    trace.processes[processSpan.processID].serviceName,
    "eventrelay-worker",
  );
  find("POST", processSpan);
  for (const name of ["delivery.claim", "delivery.update_status"])
    find("UPDATE deliveries", find(name, processSpan));
  for (const secret of [marker, subscription.secret, process.env.API_KEY])
    assert.ok(!JSON.stringify(trace).includes(secret));
  console.log("Jaeger", id, spans.map((s) => s.operationName).join(", "));
}

test("Kafka connects publication and manual replay to their respective API spans", async () => {
  const initial = randomUUID().replaceAll("-", "");
  const replay = randomUUID().replaceAll("-", "");
  const { eventId } = await post(
    "events",
    { eventType, data: { marker } },
    initial,
  );
  const id = await delivery(eventId, "failed");
  status = 204;
  await post("deliveries/" + id + "/replay", {}, replay);
  await delivery(eventId, "delivered");
  await Promise.all([verifyTrace(initial, id, 0), verifyTrace(replay, id, 1)]);
  const requests = calls.filter((h) => h["idempotency-key"] === id);
  assert.equal(requests.length, 2);
  for (const headers of requests) {
    for (const name of [
      "baggage",
      "authorization",
      "x-api-key",
      "traceparent",
      "tracestate",
    ])
      assert.equal(headers[name], undefined);
  }
});

test("Kafka deliveries tolerate missing and malformed trace headers", async () => {
  status = 204;
  for (const headers of [
    undefined,
    { traceparent: "invalid", tracestate: "bad" },
  ]) {
    const eventId = randomUUID(),
      id = randomUUID();
    await db.query(
      "INSERT INTO events(id,event_type,payload) VALUES($1,$2,'{}')",
      [eventId, eventType],
    );
    await db.query(
      "INSERT INTO deliveries(id,event_id,subscription_id) VALUES($1,$2,$3)",
      [id, eventId, subscription.id],
    );
    await producer.send({ topic, messages: [{ key: id, value: id, headers }] });
    assert.equal(await delivery(eventId, "delivered"), id);
  }
});
