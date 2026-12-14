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
    "config",
    "--format",
    "json",
  ]),
);
// Compose 2.15 emits null defaults that its own parser rejects.
for (const service of Object.values(config.services)) {
  for (const key of ["command", "entrypoint"])
    if (service[key] === null) delete service[key];
}
const { api, worker } = config.services;
delete api.ports;
api.image = "relay-integration-api";
worker.image = "relay-integration-worker";
worker.environment.POLL_INTERVAL = "0s";
config.services.poller = {
  image: worker.image,
  environment: { ...worker.environment, POLL_INTERVAL: "100ms" },
};
config.services.receiver = {
  image: api.image,
  environment: api.environment,
  command: ["sleep", "infinity"],
  volumes: [resolve("integration/suite.cjs") + ":/app/suite.cjs:ro"],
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
} finally {
  compose("down", "-v", "--remove-orphans");
  unlinkSync(file);
  rmdirSync(dir);
}
