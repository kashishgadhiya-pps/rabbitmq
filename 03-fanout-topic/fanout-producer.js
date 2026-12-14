/**
 * LEVEL 3A - FANOUT EXCHANGE: PRODUCER
 *
 * FANOUT = broadcast. The exchange sends a copy of every message to EVERY
 * queue bound to it. The routing key is completely ignored.
 *
 * Run:  node fanout-producer.js "Server maintenance at 10pm"
 *
 * Use cases: announcements, cache invalidation, "something happened, anyone
 * who cares can react" (each subscriber has its own queue).
 */

require("dotenv").config();
const amqp = require("amqplib");

const EXCHANGE = "broadcast";

async function main() {
  const text = process.argv.slice(2).join(" ") || "Hello everyone";

  const connection = await amqp.connect(process.env.RABBITMQ_URL);
  const channel = await connection.createChannel();

  connection.on("error", (err) => console.error("Connection error:", err.message));
  channel.on("error", (err) => console.error("Channel error:", err.message));

  // Only the TYPE changes compared to Level 2: "fanout" instead of "direct".
  await channel.assertExchange(EXCHANGE, "fanout", { durable: true });

  // The routing key is "" (empty) because a fanout exchange ignores it.
  // Any value would behave the same.
  channel.publish(EXCHANGE, "", Buffer.from(text), { persistent: true });

  console.log(`Producer: broadcast "${text}"`);

  await channel.close();
  await connection.close();
}

main().catch((err) => {
  console.error("Producer error:", err.message);
  process.exit(1);
});

/**
 * FLOW OF THIS FILE
 *
 *   node fanout-producer.js "hello"
 *          |
 *          v
 *   connect() -> createChannel() -> assertExchange("broadcast", "fanout")
 *                                          |
 *                                          v
 *                         publish("broadcast", "", Buffer)
 *                                          |
 *                                          v
 *   +----------+      +--------------------------+
 *   | producer | ---> | exchange "broadcast"     |
 *   +----------+      | (fanout: ignores key)    |
 *                     +--------------------------+
 *                        |         |          |
 *                        v         v          v
 *                  email_sub   sms_sub     audit_sub      <- every bound queue
 *                                                            gets a copy
 *
 * KEY POINTS
 *   - No routing key logic: bound queue = receives everything.
 *   - If NO queue is bound, the message is dropped (same silent drop as direct).
 */