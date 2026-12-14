/**
 * LEVEL 6 - MONITORING WITH THE MANAGEMENT HTTP API
 *
 * Prints queue depth, unacked count and consumer count, and raises simple
 * alerts. Real deployments feed the same numbers to Prometheus/Grafana
 * (RabbitMQ has a built-in prometheus plugin on port 15692) and page someone.
 *
 * Run once:    node monitor.js
 * Keep running: node monitor.js --watch
 *
 * Needs a user with the "monitoring" (or "management") tag.
 */

require("dotenv").config();

const BASE = process.env.RABBITMQ_MGMT_URL || "http://localhost:15672";
const USER = process.env.RABBITMQ_MGMT_USER || "guest";
const PASS = process.env.RABBITMQ_MGMT_PASS || "guest";
const VHOST = encodeURIComponent(process.env.RABBITMQ_VHOST || "/");
const PREFIX = "prod.";
const BACKLOG_ALERT = 100; // ready messages considered "too many"
const WATCH_MS = 3000;

async function api(path) {
  const res = await fetch(`${BASE}/api${path}`, {
    headers: {
      Authorization: "Basic " + Buffer.from(`${USER}:${PASS}`).toString("base64"),
    },
  });
  if (!res.ok) throw new Error(`${res.status} ${res.statusText} for ${path}`);
  return res.json();
}

async function snapshot() {
  const overview = await api("/overview");
  const all = await api(`/queues/${VHOST}`);
  const queues = all.filter((q) => q.name.startsWith(PREFIX));

  // Cluster alarms: memory or disk watermark reached = RabbitMQ blocks publishers
  let alarms = "ok";
  try {
    await api("/health/checks/alarms");
  } catch (err) {
    alarms = `ALARM (${err.message})`;
  }

  const totals = overview.object_totals || {};
  console.log(
    `\n${new Date().toISOString()} | RabbitMQ ${overview.rabbitmq_version} | ` +
      `connections ${totals.connections} | consumers ${totals.consumers} | alarms: ${alarms}`
  );

  console.table(
    queues.map((q) => ({
      queue: q.name,
      type: q.type,
      state: q.state,
      ready: q.messages_ready,
      unacked: q.messages_unacknowledged,
      consumers: q.consumers,
    }))
  );

  for (const q of queues) {
    if (q.name.endsWith(".dead") && q.messages_ready > 0) {
      console.log(`  ALERT: ${q.messages_ready} message(s) in the dead letter queue ${q.name}`);
    } else if (q.consumers === 0 && q.messages_ready > 0) {
      console.log(`  ALERT: ${q.name} has ${q.messages_ready} waiting message(s) but NO consumers`);
    } else if (q.messages_ready > BACKLOG_ALERT) {
      console.log(`  ALERT: ${q.name} backlog is ${q.messages_ready} (> ${BACKLOG_ALERT})`);
    }
  }
}

async function main() {
  await snapshot();
  if (process.argv.includes("--watch")) {
    setInterval(() => snapshot().catch((e) => console.error("Monitor error:", e.message)), WATCH_MS);
  }
}

main().catch((err) => {
  console.error("Monitor error:", err.message);
  process.exit(1);
});