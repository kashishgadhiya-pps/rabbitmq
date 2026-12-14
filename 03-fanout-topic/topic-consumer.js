/**
 * LEVEL 3B - TOPIC EXCHANGE: CONSUMER
 *
 * Usage: node topic-consumer.js <queueName> <pattern> [pattern...]
 *
 * !! QUOTE THE PATTERNS in the terminal !!
 *    * is a shell wildcard and # starts a shell comment, so unquoted
 *    patterns get expanded or cut off before Node ever sees them.
 *
 *   node topic-consumer.js errors_queue   "*.error"
 *   node topic-consumer.js auth_queue     "auth.*"
 *   node topic-consumer.js everything_q   "#"
 *   node topic-consumer.js payments_q     "payment.#" "auth.error"
 */

require("dotenv").config();
const amqp = require("amqplib");

const EXCHANGE = "logs_topic";

async function main() {
  const queue = process.argv[2];
  const patterns = process.argv.slice(3);

  if (!queue || patterns.length === 0) {
    console.error('usage: node topic-consumer.js <queueName> "<pattern>" ["<pattern>"...]');
    process.exit(1);
  }

  const connection = await amqp.connect(process.env.RABBITMQ_URL);
  const channel = await connection.createChannel();

  connection.on("error", (err) => console.error("Connection error:", err.message));
  channel.on("error", (err) => console.error("Channel error:", err.message));

  await channel.assertExchange(EXCHANGE, "topic", { durable: true });
  await channel.assertQueue(queue, { durable: true });

  // Same bindQueue as direct, but the binding key is now a PATTERN.
  // One queue can have several patterns. A message matching ANY of them
  // is delivered ONCE (not once per matching pattern).
  for (const pattern of patterns) {
    await channel.bindQueue(queue, EXCHANGE, pattern);
  }

  channel.prefetch(1);
  console.log(`[${queue}] waiting. patterns: ${patterns.join(" | ")}`);

  await channel.consume(queue, (message) => {
    if (!message) return;
    console.log(
      `[${queue}] got [${message.fields.routingKey}] ${message.content.toString()}`
    );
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
 *   connect -> channel -> assertExchange(topic) -> assertQueue(mine)
 *          -> bindQueue(mine, exchange, "*.error")
 *          -> bindQueue(mine, exchange, "auth.*")     <- one per pattern
 *          -> prefetch(1) -> consume -> ack
 *
 * WHO GETS WHAT (consumers started as below)
 *   errors_queue    "*.error"
 *   auth_queue      "auth.*"
 *   everything_q    "#"
 *
 *   key auth.error     -> errors_queue, auth_queue, everything_q
 *   key auth.info      -> auth_queue, everything_q
 *   key payment.error  -> errors_queue, everything_q
 *   key payment.info   -> everything_q
 *
 * EXPERIMENTS
 *   1. Start the three consumers above, then send the four keys above
 *      and compare with the table.
 *   2. Send "payment.info.slow": "*.error" and "auth.*" don't match
 *      (*  is exactly one word), only "#" does.
 *   3. Start dup_q with BOTH "auth.*" and "auth.error", then send
 *      auth.error. Both patterns match, but dup_q receives the message
 *      only ONCE. A queue never gets duplicates from one publish.
 *   4. Run a consumer WITHOUT quotes: node topic-consumer.js q #
 *      and see that the pattern is lost (shell treats # as a comment).
 *
 * WHEN TO USE WHICH EXCHANGE
 *   direct : exact keys, small fixed set (email, sms)
 *   topic  : hierarchical keys, subscribers choose slices (order.*.created)
 *   fanout : broadcast to all, no filtering
 */