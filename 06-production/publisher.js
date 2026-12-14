/**
 * LEVEL 6 - LONG-RUNNING PUBLISHER
 *
 * Sends one job per second, forever, using the resilient client:
 *   - one connection + confirm channel for the whole process lifetime
 *   - every publish waits for the broker's confirm (Level 4)
 *   - survives a broker restart (reconnects by itself)
 *   - graceful shutdown on Ctrl+C / SIGTERM
 *
 * Every 7th job is "poison" (the consumer always fails it) so you can watch
 * the delivery limit and the dead letter queue work.
 *
 * Run: node publisher.js
 *
 * WHILE THE BROKER IS DOWN, publishes fail fast ("not connected") and are
 * NOT retried here. If you can't afford to lose them, store them first in
 * your database (the "outbox pattern") and publish from there.
 */

require("dotenv").config();
const crypto = require("crypto");
const { RabbitClient, sleep } = require("./rabbit-client");
const { setupTopology, EXCHANGE, ROUTING_KEY } = require("./topology");

const INTERVAL_MS = 1000;

async function main() {
  const client = new RabbitClient({ name: "prod-publisher", confirm: true });

  client.onReady(async (channel) => {
    await setupTopology(channel);
  });

  await client.start();

  let seq = 0;
  const pending = new Set();

  const timer = setInterval(() => {
    seq++;
    const job = {
      seq,
      poison: seq % 7 === 0,
      sentAt: new Date().toISOString(),
    };

    const promise = client
      .publish(EXCHANGE, ROUTING_KEY, Buffer.from(JSON.stringify(job)), {
        messageId: crypto.randomUUID(),
        contentType: "application/json",
      })
      .then(() =>
        console.log(`[publisher] confirmed job ${job.seq}${job.poison ? " (poison)" : ""}`)
      )
      .catch((err) =>
        console.error(`[publisher] job ${job.seq} NOT delivered: ${err.message}`)
      )
      .finally(() => pending.delete(promise));

    pending.add(promise);
  }, INTERVAL_MS);

  let stopping = false;
  async function shutdown(signal) {
    if (stopping) return;
    stopping = true;
    console.log(`\n[publisher] ${signal}: stop sending, waiting for ${pending.size} confirm(s)...`);
    clearInterval(timer);
    await Promise.race([Promise.allSettled([...pending]), sleep(5000)]);
    await client.stop();
    console.log("[publisher] stopped cleanly");
    process.exit(0);
  }

  process.on("SIGINT", () => shutdown("SIGINT"));
  process.on("SIGTERM", () => shutdown("SIGTERM"));
}

process.on("unhandledRejection", (err) => console.error("Unhandled rejection:", err));

main().catch((err) => {
  console.error("Publisher error:", err.message);
  process.exit(1);
});