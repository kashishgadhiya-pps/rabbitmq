/**
 * LEVEL 2 - DIRECT EXCHANGE: PRODUCER
 *
 * Until now the producer sent straight to a queue (sendToQueue).
 * Now it publishes to an EXCHANGE with a ROUTING KEY, and the exchange
 * decides which queue(s) get the message.
 *
 * Run:  node producer.js email "Welcome aboard"
 *       node producer.js sms "Your OTP is 4821"
 *       node producer.js push "Nobody is listening to this key"
 *
 * Usage: node producer.js <routingKey> <message...>
 *
 * Setup (once per project):
 *   npm i amqplib dotenv
 *   .env -> RABBITMQ_URL=amqp://guest:guest@localhost:5672
 */

require("dotenv").config();
const amqp = require("amqplib");

// The exchange name. Producer and consumers must use the same name and type.
const EXCHANGE = "notifications";

async function main() {
  const routingKey = process.argv[2] || "email";
  const text =
    process.argv.slice(3).join(" ") || `Hello from producer (${routingKey})`;

  const connection = await amqp.connect(process.env.RABBITMQ_URL);
  const channel = await connection.createChannel();

  connection.on("error", (err) => console.error("Connection error:", err.message));
  channel.on("error", (err) => console.error("Channel error:", err.message));

  // NEW 1: assertExchange(name, type, options)
  // Creates the exchange if missing (same "assert" idea as assertQueue).
  //   type "direct" -> a message goes to every queue whose BINDING KEY is
  //                    exactly equal to the message's ROUTING KEY.
  //   durable: true -> the exchange survives a RabbitMQ restart.
  // Same rule as queues: settings must match the existing exchange, or 406.
  await channel.assertExchange(EXCHANGE, "direct", { durable: true });

  // NEW 2: publish(exchange, routingKey, content, options)
  // Replaces sendToQueue. The producer no longer names a queue at all.
  // It only says "send this to the exchange, labelled with this key".
  channel.publish(EXCHANGE, routingKey, Buffer.from(text), {
    persistent: true, // write to disk (queues must be durable too)
  });

  console.log(`Producer: sent [${routingKey}] ${text}`);

  // IMPORTANT: if no queue is bound with this key, RabbitMQ DROPS the message
  // silently. No error, nothing in any queue. Try key "push" to see it.
  // (Level 4 shows how to detect this with the mandatory flag.)

  await channel.close();
  await connection.close();
}

main().catch((err) => {
  console.error("Producer error:", err.message);
  process.exit(1);
});

/**
 * FLOW OF THIS FILE (producer.js)
 *
 *   node producer.js email "Welcome"
 *          |
 *          v
 *   connect() -> createChannel() -> assertExchange("notifications", "direct")
 *                                                |
 *                                                v
 *                      publish("notifications", "email", Buffer)
 *                                                |
 *                                                v
 *   +----------+       +------------------------------------+
 *   | producer | ----> | exchange "notifications" (direct)  |
 *   +----------+       | looks at routing key: "email"      |
 *                      +------------------------------------+
 *                          |                |
 *                  binding "email"    binding "sms"
 *                          |                |
 *                          v                v
 *                    email_queue        sms_queue
 *               (only if a queue is bound with that exact key)
 *
 * KEY POINTS
 *   - The producer knows the EXCHANGE and the KEY, never the queues.
 *     You can add or remove queues later without touching this file.
 *   - Direct exchange = exact match only. "email" does not match "email.urgent".
 *   - No matching binding -> message silently dropped.
 *   - Whoever creates the exchange first wins. The consumer also asserts it,
 *     so start order doesn't matter, but the bindings must exist BEFORE you
 *     publish, otherwise the message has nowhere to go.
 */