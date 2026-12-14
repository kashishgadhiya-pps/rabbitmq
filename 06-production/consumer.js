/**
 * LEVEL 6 - PRODUCTION CONSUMER
 *
 *   - resilient connection: after a reconnect it re-declares the topology
 *     and SUBSCRIBES AGAIN (a new connection has no consumers)
 *   - quorum queue with a delivery limit (see topology.js)
 *   - prefetch tuned (more than 1 for throughput)
 *   - graceful shutdown: stop taking new messages, finish the ones in
 *     progress, then close. This is what Kubernetes/Docker/PM2 trigger with
 *     SIGTERM on every deploy.
 *   - handles ack/nack on a channel that died mid-processing
 *
 * Run: node consumer.js
 */

require("dotenv").config();
const { RabbitClient, sleep } = require("./rabbit-client");
const { setupTopology, QUEUE } = require("./topology");

const PREFETCH = 5;               // unacked messages allowed at once (10-50 is typical)
const SHUTDOWN_TIMEOUT_MS = 10000; // max time to wait for in-flight work

const client = new RabbitClient({ name: "prod-consumer" });

let activeChannel = null;
let consumerTag = null;
let inFlight = 0;
let shuttingDown = false;

// ack/nack throw if the channel died while we were working. That is not a
// bug: the broker already requeued the message and will redeliver it.
// (This is exactly why handlers must be idempotent, see Level 4.)
function safely(action, label, seq) {
  try {
    action();
  } catch (err) {
    console.warn(`[consumer] could not ${label} job ${seq} (${err.message}); it will be redelivered`);
  }
}

async function doWork(job) {
  await sleep(300); // pretend to work
  if (job.poison) throw new Error(`job ${job.seq} is poison`);
}

async function onMessage(channel, message) {
  // null = the broker cancelled this consumer (queue deleted, node failover)
  if (!message) {
    console.warn("[consumer] consumer cancelled by broker -> reconnecting");
    client.forceReconnect();
    return;
  }

  inFlight++;
  try {
    // x-delivery-count is added by quorum queues after the first return
    const returned = Number((message.properties.headers || {})["x-delivery-count"] || 0);
    const attempt = returned + 1;

    let job;
    try {
      job = JSON.parse(message.content.toString());
    } catch (err) {
      // Permanent failure: retrying can never fix bad JSON -> dead letter now
      console.error(`[consumer] malformed message -> dead letter (${err.message})`);
      safely(() => channel.nack(message, false, false), "nack", "?");
      return;
    }

    try {
      await doWork(job);
      console.log(`[consumer] done job ${job.seq} (attempt ${attempt})`);
      safely(() => channel.ack(message), "ack", job.seq);
    } catch (err) {
      // Transient-looking failure: requeue. The quorum queue counts returns
      // and dead-letters the message once DELIVERY_LIMIT is exceeded.
      console.error(`[consumer] job ${job.seq} failed on attempt ${attempt}: ${err.message}`);
      safely(() => channel.nack(message, false, true), "nack", job.seq);
    }
  } finally {
    inFlight--;
  }
}

// Runs after the first connect AND after every reconnect.
client.onReady(async (channel) => {
  await setupTopology(channel);
  await channel.prefetch(PREFETCH);

  const { consumerTag: tag } = await channel.consume(QUEUE, (message) =>
    onMessage(channel, message)
  );

  activeChannel = channel;
  consumerTag = tag;
  console.log(`[consumer] consuming "${QUEUE}" (prefetch ${PREFETCH})`);
});

async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  console.log(`\n[consumer] ${signal}: no new messages, finishing ${inFlight} in progress...`);

  // 1. Stop receiving new messages (in-flight ones keep running)
  try {
    if (activeChannel && consumerTag) await activeChannel.cancel(consumerTag);
  } catch (err) {
    console.warn(`[consumer] cancel failed: ${err.message}`);
  }

  // 2. Wait for in-progress work, but not forever
  const deadline = Date.now() + SHUTDOWN_TIMEOUT_MS;
  while (inFlight > 0 && Date.now() < deadline) await sleep(100);
  if (inFlight > 0) {
    console.warn(`[consumer] timeout: ${inFlight} unacked message(s) will be redelivered`);
  }

  // 3. Close channel + connection
  await client.stop();
  console.log("[consumer] stopped cleanly");
  process.exit(0);
}

process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("unhandledRejection", (err) => console.error("Unhandled rejection:", err));

client.start().catch((err) => {
  console.error("Consumer error:", err.message);
  process.exit(1);
});