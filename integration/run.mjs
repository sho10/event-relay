import { execFileSync, spawn } from "node:child_process";
import { createInterface } from "node:readline";
import { mkdtempSync, writeFileSync, unlinkSync, rmdirSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { randomUUID } from "node:crypto";

const project = "relaytest" + randomUUID().replaceAll("-", "");
const base = ["compose", "-p", project];
const config = JSON.parse(
  execFileSync("docker", [
    ...base,
    "-f",
    "compose.yaml",
    "--profile",
    "observability",
    "config",
    "--format",
    "json",
  ]),
);
// Keep the observability stack private to this test project.
for (const name of ["jaeger", "otel-collector", "prometheus", "grafana"]) {
  delete config.services[name].profiles;
  delete config.services[name].ports;
}
// Compose 2.15 emits null defaults that its own parser rejects.
for (const service of Object.values(config.services)) {
  for (const key of ["command", "entrypoint"])
    if (service[key] === null) delete service[key];
}
const { api, worker } = config.services;
delete api.ports;
api.image = "relay-integration-api";
api.environment.OTEL_ENABLED = "false";
const tracing = {
  OTEL_ENABLED: "true",
  OTEL_TRACES_SAMPLER_ARG: "1",
  OTEL_EXPORTER_OTLP_ENDPOINT: "http://otel-collector:4318",
  OTEL_EXPORTER_OTLP_TRACES_ENDPOINT: "",
  OTEL_EXPORTER_OTLP_METRICS_ENDPOINT: "",
};
config.services.traced = {
  image: api.image,
  environment: { ...api.environment, ...tracing },
};
worker.image = "relay-integration-worker";
worker.environment.POLL_INTERVAL = "0s";
worker.environment.OTEL_ENABLED = "false";
config.services["traced-worker"] = {
  image: worker.image,
  environment: { ...worker.environment, ...tracing },
};
config.services.poller = {
  image: worker.image,
  environment: { ...worker.environment, POLL_INTERVAL: "100ms" },
};
config.services.receiver = {
  image: api.image,
  environment: api.environment,
  command: ["sleep", "infinity"],
  volumes: [
    resolve("integration/suite.cjs") + ":/app/suite.cjs:ro",
    resolve("integration/dashboards.cjs") + ":/app/dashboards.cjs:ro",
    resolve("integration/metrics.cjs") + ":/app/metrics.cjs:ro",
    resolve("integration/kafka-trace.cjs") + ":/app/kafka-trace.cjs:ro",
    resolve("integration/outbox.cjs") + ":/app/outbox.cjs:ro",
    resolve("db/migrations/001_outbox_trace_context.sql") +
      ":/app/migration.sql:ro",
  ],
};
const dir = mkdtempSync(join(tmpdir(), "relay-"));
const file = join(dir, "compose.json");
writeFileSync(file, JSON.stringify(config));
base.push("-f", file);
function compose(...args) {
  execFileSync("docker", [...base, ...args], {
    stdio: "inherit",
    timeout: 900000,
  });
}
const actions = {
  offline: ["stop", "kafka"],
  online: ["start", "kafka"],
  crash: ["kill", "-s", "SIGKILL", "worker"],
  restart: ["start", "worker"],
  recover: ["up", "-d", "--no-deps", "poller"],
  parallel: ["up", "-d", "--no-deps", "--scale", "poller=2", "poller"],
};
try {
  compose("build", "api", "worker");
  compose("up", "-d", "api", "worker", "receiver");
  const child = spawn(
    "docker",
    [...base, "exec", "-T", "receiver", "node", "suite.cjs"],
    { stdio: ["pipe", "pipe", "inherit"], timeout: 420000 },
  );
  const done = new Promise((resolve) => child.on("exit", resolve));
  for await (const line of createInterface({ input: child.stdout })) {
    console.log(line);
    if (line.startsWith("compose ")) {
      compose(...actions[line.slice(8)]);
      child.stdin.write("ok\n");
    }
  }
  if ((await done) !== 0) {
    process.exitCode = 1;
    compose("logs", "--tail", "3", "worker", "poller");
  }
  // Only one relay and one Kafka consumer may compete for the trace fixtures.
  compose("stop", "api", "worker", "poller");
  compose(
    "up",
    "-d",
    "--wait",
    "prometheus",
    "grafana",
    "otel-collector",
    "traced",
    "traced-worker",
  );
  compose("exec", "-T", "receiver", "node", "--test", "metrics.cjs");
  compose("exec", "-T", "receiver", "node", "--test", "kafka-trace.cjs");
  // Keep delivery state stable while checking replay and forced rollbacks.
  compose("stop", "traced-worker");
  compose("up", "-d", "--no-deps", "api");
  compose("exec", "-T", "receiver", "node", "--test", "outbox.cjs");
  compose("stop", "api", "kafka");
  compose(
    "exec",
    "-T",
    "-e",
    "BROKER_OFFLINE=true",
    "receiver",
    "node",
    "--test",
    "metrics.cjs",
  );
  compose("exec", "-T", "receiver", "node", "--test", "dashboards.cjs");
} finally {
  compose("down", "-v", "--remove-orphans");
  unlinkSync(file);
  rmdirSync(dir);
}
