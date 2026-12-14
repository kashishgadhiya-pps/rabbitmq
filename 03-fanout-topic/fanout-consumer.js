/**
 * LEVEL 3A - FANOUT EXCHANGE: CONSUMER
 *
 * Usage: node fanout-consumer.js <queueName>
 *
 * Start several, each with a DIFFERENT queue name, then broadcast:
 *   node fanout-consumer.js email_sub
 *   node fanout-consumer.js sms_sub
 *   node fanout-consumer.js audit_sub
 *
 * Each subscriber has its own queue, so each receives its own copy.
 * (Two workers on the SAME queue name would share messages instead,
 * exactly like Level 1.)
 */

require("dotenv").config();
const amqp = require("amqplib");

const EXCHANGE = "broadcast";

async function main() {
  const queue = process.argv[2];
  if (!queue) {
    console.error("usage: node fanout-consumer.js <queueName>");
    process.exit(1);
  }

  const connection = await amqp.connect(process.env.RABBITMQ_URL);
  const channel = await connection.createChannel();

  connection.on("error", (err) => console.error("Connection error:", err.message));
  channel.on("error", (err) => console.error("Channel error:", err.message));

  await channel.assertExchange(EXCHANGE, "fanout", { durable: true });
  await channel.assertQueue(queue, { durable: true });

  // Binding key is "" because fanout ignores keys, but bindQueue still
  // needs the argument. The binding itself is what subscribes this queue.
  await channel.bindQueue(queue, EXCHANGE, "");

  // ALTERNATIVE for "only while I'm listening" subscribers:
  //   const { queue: tempQueue } = await channel.assertQueue("", { exclusive: true });
  //   An empty name makes RabbitMQ generate a random queue name.
  //   exclusive: true = only this connection can use it, and it is DELETED
  //   when the connection closes. No leftover queues, but messages sent
  //   while the consumer was offline are not kept.

  channel.prefetch(1);
  console.log(`[${queue}] subscribed to "${EXCHANGE}"`);

  await channel.consume(queue, (message) => {
    if (!message) return;
    console.log(`[${queue}] got: ${message.content.toString()}`);
    channel.ack(message);
  });

  process.on("SIGINT", async () => {
    await channel.close();
    await connection.close();
    process.exit(0);
  });
}

main().catch((err) => {
  console.error("Consumer error:", err.message);
  process.exit(1);
});

/**
 * FLOW OF THIS FILE
 *
 *   connect -> channel -> assertExchange(fanout) -> assertQueue(mine)
 *          -> bindQueue(mine, exchange, "")   <- "I want everything"
 *          -> prefetch(1) -> consume -> ack
 *
 * EXPERIMENTS
 *   1. Start email_sub, sms_sub, audit_sub. Run the producer once.
 *      All three print the same message.
 *   2. Stop sms_sub (Ctrl+C), broadcast again. email_sub and audit_sub get it.
 *      sms_sub's durable queue is still bound, so the message WAITS there.
 *      Start sms_sub again and it receives what it missed.
 *   3. Start a second `node fanout-consumer.js email_sub`. Broadcast several
 *      messages: the two email_sub workers share them (competing consumers).
 *   4. Delete all queues in the UI, broadcast. Nothing is stored anywhere:
 *      no bound queue = message dropped.
 *
 * DIRECT vs FANOUT
 *   direct : queue gets a message only if the keys match exactly.
 *   fanout : every bound queue gets every message.
 */