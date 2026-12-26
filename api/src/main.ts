import { outboxTraceContext, publishDelivery, telemetry } from "./telemetry";
import "reflect-metadata";
import { observeBacklogs, publications, submissions } from "./metrics";
import {
  Module,
  Controller,
  Get,
  Post,
  Body,
  Param,
  Headers,
  UnauthorizedException,
  BadRequestException,
  NotFoundException,
} from "@nestjs/common";
import { NestFactory } from "@nestjs/core";
import { Pool } from "pg";
import { Kafka } from "kafkajs";
import { randomUUID, randomBytes, timingSafeEqual } from "node:crypto";
const db = new Pool({ connectionString: process.env.DATABASE_URL });
const backlogPool = telemetry ? observeBacklogs() : undefined;
function auth(key: string) {
  const expected = Buffer.from(process.env.API_KEY || "");
  const actual = Buffer.from(key || "");
  if (
    !expected.length ||
    actual.length !== expected.length ||
    !timingSafeEqual(actual, expected)
  ) {
    throw new UnauthorizedException();
  }
}
function uuid(id: string) {
  if (
    !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(id)
  ) {
    throw new BadRequestException("Invalid UUID");
  }
}
@Controller()
class API {
  @Get("health") health() {
    return { ok: true };
  }
  @Post("subscriptions") async subscribe(
    @Headers("x-api-key") key: string,
    @Body() b: any,
  ) {
    auth(key);
    let url: URL;
    try {
      url = new URL(b.url);
    } catch {
      throw new BadRequestException("Invalid URL");
    }
    if (
      !["http:", "https:"].includes(url.protocol) ||
      url.username ||
      url.password ||
      !(process.env.ALLOWED_HOSTS || "").split(",").includes(url.hostname)
    )
      throw new BadRequestException("Destination not allowed");
    if (typeof b.eventType !== "string" || !b.eventType)
      throw new BadRequestException("eventType required");
    const id = randomUUID(),
      secret = randomBytes(32).toString("hex");
    await db.query("INSERT INTO subscriptions VALUES($1,$2,$3,$4)", [
      id,
      url.href,
      b.eventType,
      secret,
    ]);
    return { id, secret };
  }
  @Post("events") async publish(
    @Headers("x-api-key") key: string,
    @Body() b: any,
  ) {
    auth(key);
    if (typeof b.eventType !== "string" || !b.eventType || b.data === undefined)
      throw new BadRequestException("eventType and data required");
    const id = b.eventId || randomUUID();
    uuid(id);
    const c = await db.connect();
    try {
      await c.query("BEGIN");
      const r = await c.query(
        "INSERT INTO events(id,event_type,payload) VALUES($1,$2,$3) ON CONFLICT DO NOTHING RETURNING id",
        [id, b.eventType, JSON.stringify(b.data)],
      );
      if (r.rowCount) {
        const subs = await c.query(
          "SELECT id FROM subscriptions WHERE event_type=$1",
          [b.eventType],
        );
        const traceContext = outboxTraceContext();
        for (const s of subs.rows) {
          const d = randomUUID();
          await c.query(
            "INSERT INTO deliveries(id,event_id,subscription_id) VALUES($1,$2,$3)",
            [d, id, s.id],
          );
          await c.query(
            "INSERT INTO outbox(delivery_id, traceparent, tracestate) VALUES($1,$2,$3)",
            [d, ...traceContext],
          );
        }
      } else {
        const old = await c.query(
          "SELECT id FROM events WHERE id=$1 AND event_type=$2 AND payload=$3::jsonb",
          [id, b.eventType, JSON.stringify(b.data)],
        );
        if (!old.rowCount)
          throw new BadRequestException(
            "eventId already used with different data",
          );
      }
      await c.query("COMMIT");
      submissions.add(1, { result: r.rowCount ? "ingested" : "duplicate" });
      return { eventId: id, duplicate: !r.rowCount };
    } catch (e) {
      await c.query("ROLLBACK");
      throw e;
    } finally {
      c.release();
    }
  }
  @Get("deliveries") async list(@Headers("x-api-key") key: string) {
    auth(key);
    return (
      await db.query(
        "SELECT * FROM deliveries ORDER BY created_at DESC LIMIT 100",
      )
    ).rows;
  }
  @Post("deliveries/:id/replay") async replay(
    @Headers("x-api-key") key: string,
    @Param("id") id: string,
  ) {
    auth(key);
    uuid(id);
    const r = await db.query(
      "WITH d AS (UPDATE deliveries SET status='pending',attempts=0,next_at=now(),lease_until=NULL,last_error=NULL WHERE id=$1 AND status='failed' RETURNING id) INSERT INTO outbox(delivery_id, traceparent, tracestate) SELECT id,$2,$3 FROM d RETURNING delivery_id",
      [id, ...outboxTraceContext()],
    );
    if (!r.rowCount) throw new NotFoundException("Failed delivery not found");
    return { id };
  }
}
@Module({ controllers: [API] })
class App {
  async onApplicationShutdown() {
    await telemetry
      ?.shutdown()
      .catch(() => console.warn("Telemetry flush failed"));
    await backlogPool?.end();
  }
}
async function relay() {
  const kafka = new Kafka({
    brokers: [process.env.KAFKA_BROKER || "kafka:9092"],
  });
  const p = kafka.producer();
  await p.connect();
  while (true) {
    const c = await db.connect();
    try {
      await c.query("BEGIN");
      const r = await c.query(
        "SELECT id, delivery_id, traceparent, tracestate FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT 50 FOR UPDATE SKIP LOCKED",
      );
      for (const row of r.rows) {
        await publishDelivery(row, async (headers) => {
          try {
            await p.send({
              topic: "deliveries",
              messages: [
                { key: row.delivery_id, value: row.delivery_id, headers },
              ],
            });
          } catch (error) {
            publications.add(1, { result: "failure" });
            throw error;
          }
          publications.add(1, { result: "success" });
        });
        await c.query("UPDATE outbox SET published_at=now() WHERE id=$1", [
          row.id,
        ]);
      }
      await c.query("COMMIT");
    } catch (e) {
      await c.query("ROLLBACK");
      console.error(e);
    } finally {
      c.release();
    }
    await new Promise((r) => setTimeout(r, 500));
  }
}
async function main() {
  const app = await NestFactory.create(App);
  if (telemetry) app.enableShutdownHooks(["SIGINT", "SIGTERM"]);
  await app.listen(3000, "0.0.0.0");
  while (true) {
    try {
      await relay();
    } catch (e) {
      console.error(e);
      await new Promise((r) => setTimeout(r, 3000));
    }
  }
}
void main();
