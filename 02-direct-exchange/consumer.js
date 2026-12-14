/**
 * LEVEL 2 - DIRECT EXCHANGE: CONSUMER
 *
 * Usage: node consumer.js <queueName> <bindingKey> [bindingKey...]
 *
 * Run each in its own terminal, BEFORE publishing:
 *   node consumer.js email_queue email
 *   node consumer.js sms_queue sms
 *   node consumer.js audit_queue email sms     (one queue, two keys)
 *
 * New concept here: the BINDING.
 *   A binding is the rule "send messages with key X from exchange E to
 *   queue Q". The consumer owns it, because the consumer knows what it
 *   wants to receive.
 * producer --(routing key)--> exchange --(matches binding key)--> queue --> consumer
 */

require("dotenv").config();
const amqp = require("amqplib");

const EXCHANGE = "notifications";

async function main() {
  const queue = process.argv[2];
  const bindingKeys = process.argv.slice(3);

  if (!queue || bindingKeys.length === 0) {
    console.error("usage: node consumer.js <queueName> <bindingKey> [bindingKey...]");
    process.exit(1);
  }

  const connection = await amqp.connect(process.env.RABBITMQ_URL);
  const channel = await connection.createChannel();

  connection.on("error", (err) => console.error("Connection error:", err.message));
  channel.on("error", (err) => console.error("Channel error:", err.message));

  // Declare the exchange here too (identical to the producer's).
  // Whoever starts first creates it; the other one just confirms it matches.
  await channel.assertExchange(EXCHANGE, "direct", { durable: true });

  // Same as before: a durable queue.
  await channel.assertQueue(queue, { durable: true });

  // NEW: bindQueue(queue, exchange, bindingKey)
  // Connects the queue to the exchange for ONE key.
  // Call it once per key to listen to several keys on the same queue.
  // Bindings are stored by RabbitMQ and survive restarts (queue + exchange
  // are durable). Calling bindQueue again with the same values is harmless.
  for (const key of bindingKeys) {
    await channel.bindQueue(queue, EXCHANGE, key);
  }

  channel.prefetch(1);

  console.log(`[${queue}] waiting. bound keys: ${bindingKeys.join(", ")}`);

  await channel.consume(queue, (message) => {
    if (!message) return;

    try {
      // message.fields.routingKey is the key the producer used.
      // Useful when one queue is bound to several keys.
      const key = message.fields.routingKey;
      const text = message.content.toString();

      console.log(`[${queue}] got [${key}] ${text}`);

      // ... do the real work for this kind of message here ...

      channel.ack(message);
    } catch (err) {
      console.error(`[${queue}] error: ${err.message}`);
      // Discard for now. Level 5 sends failures to a dead-letter queue.
      channel.nack(message, false, false);
    }
  });

  process.on("SIGINT", async () => {
    console.log(`\n[${queue}] shutting down...`);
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
 * FLOW OF THIS FILE (consumer.js)
 *
 *   node consumer.js audit_queue email sms
 *          |
 *          v
 *   connect() -> createChannel()
 *          |
 *          v
 *   assertExchange("notifications", "direct")   <- same as producer
 *          |
 *          v
 *   assertQueue("audit_queue", durable)         <- my own queue
 *          |
 *          v
 *   bindQueue(audit_queue, notifications, "email")
 *   bindQueue(audit_queue, notifications, "sms")   <- the new part
 *          |
 *          v
 *   prefetch(1) -> consume() -> message -> ack
 *
 * WHO GETS WHAT (three consumers running as in the header)
 *
 *   publish key "email" ---> email_queue   (bound: email)        GETS IT
 *                       ---> audit_queue   (bound: email, sms)   GETS IT (a copy)
 *                       ---> sms_queue     (bound: sms)          no
 *
 *   publish key "sms"   ---> sms_queue                           GETS IT
 *                       ---> audit_queue                         GETS IT (a copy)
 *                       ---> email_queue                         no
 *
 *   publish key "push"  ---> nobody is bound -> DROPPED silently
 *
 * RULES TO REMEMBER
 *   - Same key bound to TWO different queues -> each queue gets its own copy.
 *   - Two workers on the SAME queue -> they share its messages (round-robin),
 *     like Level 1. Each message still goes to only one of them.
 *   - Queue = who is reading. Binding = which keys flow into it.
 *   - Messages published BEFORE a queue is bound are not delivered to it.
 *     A binding only affects messages published after it exists.
 *
 * EXPERIMENTS (watch http://localhost:15672 -> Exchanges -> notifications ->
 * Bindings, to see the routing table)
 *
 *   1. Routing:   start email_queue + sms_queue, publish email then sms.
 *                 Each message appears in only the matching terminal.
 *   2. Wrong key: publish "push". Nothing prints anywhere, no error.
 *   3. Fan-out by key: also start audit_queue (email + sms). Publish "email":
 *                 BOTH email_queue and audit_queue print it.
 *   4. Competing: start a second `node consumer.js email_queue email`.
 *                 Publish several "email" messages: they alternate between
 *                 the two workers.
 *   5. Restart:   stop all consumers, publish "email", check the UI:
 *                 email_queue holds the message (queue + binding persist),
 *                 start the consumer and it receives it.
 */
