/**
 * LEVEL 4 - RELIABLE DELIVERY: CONSUMER (IDEMPOTENT)
 *
 * Problem: RabbitMQ guarantees AT-LEAST-ONCE delivery. A message can arrive
 * TWICE, for example when a worker finishes the work but dies just before
 * sending the ack. The broker then redelivers it.
 *
 * Fix: make the handler IDEMPOTENT = running it twice has the same effect
 * as running it once. Common approach: remember the messageId of every
 * message already processed, and skip duplicates.
 *
 * Usage: node consumer.js <queueName> <bindingKey> [bindingKey...]
 *   node consumer.js email_queue email
 *
 * Env flags for the experiments:
 *   CRASH_BEFORE_ACK=1  do the work, record it, then DIE before ack
 *   NO_DEDUPE=1         disable the duplicate check (to see the bug)
 *
 * Processed ids are stored in ./processed-ids.json for this demo.
 * In real systems use a database with a UNIQUE constraint on messageId,
 * written in the SAME transaction as the side effect.
 */

require("dotenv").config();
const fs = require("fs");
const amqp = require("amqplib");

const EXCHANGE = "notifications";
const PROCESSED_FILE = "./processed-ids.json";
const CRASH_BEFORE_ACK = process.env.CRASH_BEFORE_ACK === "1";
const NO_DEDUPE = process.env.NO_DEDUPE === "1";

function loadProcessed() {
  try {
    return new Set(JSON.parse(fs.readFileSync(PROCESSED_FILE, "utf8")));
  } catch {
    return new Set(); // file missing on first run
  }
}

function saveProcessed(set) {
  fs.writeFileSync(PROCESSED_FILE, JSON.stringify([...set]));
}

async function main() {
  const queue = process.argv[2];
  const bindingKeys = process.argv.slice(3);

  if (!queue || bindingKeys.length === 0) {
    console.error("usage: node consumer.js <queueName> <bindingKey> [bindingKey...]");
    process.exit(1);
  }

  const processed = loadProcessed();

  const connection = await amqp.connect(process.env.RABBITMQ_URL);
  const channel = await connection.createChannel();

  connection.on("error", (err) => console.error("Connection error:", err.message));
  channel.on("error", (err) => console.error("Channel error:", err.message));

  await channel.assertExchange(EXCHANGE, "direct", { durable: true });
  await channel.assertQueue(queue, { durable: true });
  for (const key of bindingKeys) {
    await channel.bindQueue(queue, EXCHANGE, key);
  }

  channel.prefetch(1);
  console.log(
    `[${queue}] waiting. keys: ${bindingKeys.join(", ")}` +
      (CRASH_BEFORE_ACK ? " | CRASH_BEFORE_ACK on" : "") +
      (NO_DEDUPE ? " | NO_DEDUPE on" : "")
  );

  await channel.consume(queue, (message) => {
    if (!message) return;

    const id = message.properties.messageId; // set by the producer
    const short = String(id).slice(0, 8);
    const key = message.fields.routingKey;
    const text = message.content.toString();

    // IDEMPOTENCY CHECK: have we already done this exact message?
    if (!NO_DEDUPE && processed.has(id)) {
      console.log(`[${queue}] DUPLICATE ${short} [${key}] -> skipping work, just ack`);
      channel.ack(message); // ack so the broker stops redelivering it
      return;
    }

    console.log(
      `[${queue}] PROCESSING ${short} [${key}] ${text}` +
        (message.fields.redelivered ? " [REDELIVERED]" : "")
    );

    // ... the real side effect goes here (charge a card, send an email) ...

    // Record "done" right after the side effect.
    processed.add(id);
    saveProcessed(processed);

    if (CRASH_BEFORE_ACK) {
      // The dangerous window: work is DONE, but the broker never gets the ack.
      console.log(`[${queue}] simulating a crash BEFORE ack...`);
      process.exit(1);
    }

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
 *   message arrives
 *        |
 *        v
 *   id = message.properties.messageId
 *        |
 *        v
 *   already in processed set?
 *     YES -> log DUPLICATE -> ack -> done (no work repeated)
 *     NO  -> do the work -> add id to processed set (saved to file)
 *                -> ack
 *
 *   If the process dies between "record" and "ack":
 *        broker sees the connection drop -> requeues (redelivered: true)
 *        -> next delivery hits the YES branch -> skipped safely.
 *
 * EXPERIMENTS
 *
 *   1. CONFIRMS + MANDATORY
 *      Start `node consumer.js email_queue email` and
 *      `node consumer.js sms_queue sms`. Run `node producer.js`.
 *      email/sms are CONFIRMED. push is RETURNED (NO_ROUTE) then CONFIRMED.
 *      Compare with Level 2, where push vanished with no sign at all.
 *
 *   2. THE DUPLICATE BUG (no protection)
 *      rm processed-ids.json
 *      NO_DEDUPE=1 CRASH_BEFORE_ACK=1 node consumer.js email_queue email
 *      node producer.js email          (consumer prints PROCESSING, then dies)
 *      NO_DEDUPE=1 node consumer.js email_queue email
 *      Same message prints PROCESSING again [REDELIVERED]. The work ran TWICE.
 *
 *   3. THE FIX (idempotent)
 *      rm processed-ids.json
 *      CRASH_BEFORE_ACK=1 node consumer.js email_queue email
 *      node producer.js email          (PROCESSING, then dies before ack)
 *      node consumer.js email_queue email
 *      Prints DUPLICATE ... skipping work, just ack. The work ran ONCE.
 *
 *   4. NO CONSUMER FOR A KEY
 *      Stop all consumers, run `node producer.js email`. Still CONFIRMED
 *      if email_queue exists (the queue and binding persist), RETURNED if
 *      you deleted the queue in the UI.
 *
 * WHAT EACH PIECE PROTECTS AGAINST
 *   publisher confirm  -> message lost between producer and broker
 *   mandatory + return -> message with no matching queue
 *   durable + persistent (Level 0) -> broker restart
 *   consumer ack (Level 0) -> worker crash mid-work
 *   idempotent handler -> the duplicate that at-least-once delivery causes
 */