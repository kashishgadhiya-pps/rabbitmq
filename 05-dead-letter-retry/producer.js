/**
 * LEVEL 5 - PRODUCER
 *
 * Sends 4 jobs. The "failTimes" field is only a TEST switch: the worker
 * makes that job fail that many times before it succeeds.
 *
 *   Job 1  failTimes 0   -> always succeeds
 *   Job 2  failTimes 2   -> fails twice, succeeds on the 3rd attempt (retry works)
 *   Job 3  failTimes 0   -> always succeeds
 *   Job 4  failTimes 99  -> never succeeds (poison) -> ends in jobs.dead
 *
 * Run: node producer.js
 */

require("dotenv").config();
const amqp = require("amqplib");
const crypto = require("crypto");
const { setupTopology, EXCHANGES, ROUTING_KEY } = require("./topology");

async function main() {
  const connection = await amqp.connect(process.env.RABBITMQ_URL);
  const channel = await connection.createConfirmChannel(); // Level 4

  connection.on("error", (err) => console.error("Connection error:", err.message));
  channel.on("error", (err) => console.error("Channel error:", err.message));

  await setupTopology(channel);

  const jobs = [
    { title: "Job 1", failTimes: 0 },
    { title: "Job 2", failTimes: 2 },
    { title: "Job 3", failTimes: 0 },
    { title: "Job 4", failTimes: 99 },
  ];

  for (const job of jobs) {
    channel.publish(
      EXCHANGES.work,
      ROUTING_KEY,
      Buffer.from(JSON.stringify(job)),
      {
        persistent: true,
        mandatory: true,
        messageId: crypto.randomUUID(),
        contentType: "application/json",
      }
    );
    console.log(`Producer: sent ${job.title} (failTimes ${job.failTimes})`);
  }

  await channel.waitForConfirms();
  console.log("Producer: all jobs confirmed");

  await channel.close();
  await connection.close();
}

main().catch((err) => {
  console.error("Producer error:", err.message);
  process.exit(1);
});