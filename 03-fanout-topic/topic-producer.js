/**
 * LEVEL 3B - TOPIC EXCHANGE: PRODUCER
 *
 * TOPIC = pattern matching on the routing key. Between "direct" (exact match)
 * and "fanout" (match everything).
 *
 * Routing key format: words separated by dots, e.g.  auth.error
 *                                                    payment.info
 *                                                    payment.info.slow
 *
 * Usage: node topic-producer.js <routingKey> <message...>
 *   node topic-producer.js auth.error "Login failed 5 times"
 *   node topic-producer.js payment.info "Payment received"
 *   node topic-producer.js payment.error "Card declined"
 *
 * Max routing key length is 255 bytes.
 */

require("dotenv").config();
const amqp = require("amqplib");

const EXCHANGE = "logs_topic";

async function main() {
  const routingKey = process.argv[2] || "auth.info";
  const text =
    process.argv.slice(3).join(" ") || `Log message (${routingKey})`;

  const connection = await amqp.connect(process.env.RABBITMQ_URL);
  const channel = await connection.createChannel();

  connection.on("error", (err) => console.error("Connection error:", err.message));
  channel.on("error", (err) => console.error("Channel error:", err.message));

  await channel.assertExchange(EXCHANGE, "topic", { durable: true });

  // The producer always publishes a CONCRETE key (no wildcards here).
  // Wildcards are used only in the consumers' binding patterns.
  channel.publish(EXCHANGE, routingKey, Buffer.from(text), { persistent: true });

  console.log(`Producer: sent [${routingKey}] ${text}`);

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
 *   node topic-producer.js auth.error "Login failed"
 *          |
 *          v
 *   connect -> channel -> assertExchange("logs_topic", "topic")
 *          |
 *          v
 *   publish("logs_topic", "auth.error", Buffer)
 *          |
 *          v
 *   +----------+      +------------------------------------+
 *   | producer | ---> | exchange "logs_topic" (topic)      |
 *   +----------+      | tests "auth.error" against every   |
 *                     | binding PATTERN                    |
 *                     +------------------------------------+
 *                         |            |             |
 *                     "*.error"    "auth.*"         "#"
 *                         |            |             |
 *                         v            v             v
 *                    errors_queue  auth_queue   everything_queue
 *
 * WILDCARDS (used in consumer binding patterns)
 *   *  = exactly ONE word
 *   #  = ZERO or MORE words
 *
 * DOES THE KEY MATCH THE PATTERN?
 *   key                 *.error   auth.*   payment.#   #
 *   auth.error            yes      yes        no       yes
 *   auth.info             no       yes        no       yes
 *   payment.error         yes      no         yes      yes
 *   payment.info.slow     no       no         yes      yes
 *   error                 no       no         no       yes
 *
 * SPECIAL CASES
 *   - pattern "#"            behaves like FANOUT (matches everything)
 *   - pattern with no * or # behaves like DIRECT (exact match)
 */