/**
 * LEVEL 5 - DEAD LETTER QUEUE REPLAY
 *
 * Moves every message from jobs.dead back to the work exchange so the
 * worker tries them again. Run this AFTER fixing whatever made them fail.
 *
 * Run: node dlq-replay.js
 *
 * Uses channel.get() = pull ONE message on demand (as opposed to
 * consume(), which is a continuous push subscription). Good for scripts
 * that run once and exit. It returns false when the queue is empty.
 *
 * The replayed message is a NEW publish, so its retry count starts at 0.
 */

require("dotenv").config();
const amqp = require("amqplib");
const { setupTopology, EXCHANGES, QUEUES, ROUTING_KEY } = require("./topology");

async function main() {
  const connection = await amqp.connect(process.env.RABBITMQ_URL);
  const channel = await connection.createChannel();

  connection.on("error", (err) => console.error("Connection error:", err.message));
  channel.on("error", (err) => console.error("Channel error:", err.message));

  await setupTopology(channel);

  let moved = 0;
  while (true) {
    const message = await channel.get(QUEUES.dead, { noAck: false });
    if (!message) break; // queue is empty

    channel.publish(EXCHANGES.work, ROUTING_KEY, message.content, {
      persistent: true,
      messageId: message.properties.messageId, // keep the id (idempotency)
    });
    channel.ack(message); // remove from the dead queue only after re-publishing
    moved++;
  }

  console.log(`Replayed ${moved} message(s) from ${QUEUES.dead}`);
  await channel.close();
  await connection.close();
}

main().catch((err) => {
  console.error("Replay error:", err.message);
  process.exit(1);
});