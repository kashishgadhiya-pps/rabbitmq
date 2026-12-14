/**
 * LEVEL 4 - RELIABLE DELIVERY: PRODUCER
 *
 * Fixes two silent-loss problems from earlier levels:
 *
 *   PROBLEM 1: publish() only means "buffered locally". If the network drops
 *              or the broker dies, you never know the message was lost.
 *     FIX: PUBLISHER CONFIRMS. The broker tells you "I have taken
 *          responsibility for this message" (ack) or "I couldn't" (nack).
 *
 *   PROBLEM 2: a message with no matching binding is dropped silently
 *              (the "push" key in Level 2).
 *     FIX: the MANDATORY flag. The broker sends an unroutable message BACK
 *          to you instead of dropping it.
 *
 * Uses the same exchange as Level 2 ("notifications", direct), so you can
 * reuse the Level 2 consumers or the one in this folder.
 *
 * Usage: node producer.js [key ...]
 *   node producer.js                  (sends to email, sms, push)
 *   node producer.js email email      (two messages, both to "email")
 */

require("dotenv").config();
const amqp = require("amqplib");
const crypto = require("crypto");

const EXCHANGE = "notifications";

async function main() {
  const keys = process.argv.slice(2);
  const routingKeys = keys.length ? keys : ["email", "sms", "push"];

  const connection = await amqp.connect(process.env.RABBITMQ_URL);

  // NEW 1: createConfirmChannel() instead of createChannel().
  // Same channel, plus publisher confirms turned on. publish() now accepts
  // a callback that fires when the broker confirms (or rejects) the message.
  const channel = await connection.createConfirmChannel();

  connection.on("error", (err) => console.error("Connection error:", err.message));
  channel.on("error", (err) => console.error("Channel error:", err.message));

  // NEW 2: the "return" event. Fires when a MANDATORY message could not be
  // routed to any queue. msg.fields.replyText is the reason ("NO_ROUTE").
  // The return arrives BEFORE the confirm for that same message.
  channel.on("return", (msg) => {
    console.log(
      `  RETURNED (no queue bound): key=[${msg.fields.routingKey}] reason=${msg.fields.replyText}`
    );
  });

  await channel.assertExchange(EXCHANGE, "direct", { durable: true });

  for (const key of routingKeys) {
    // NEW 3: a unique messageId per message. The consumer uses it to detect
    // duplicates (idempotency). Generate it ONCE per logical message and keep
    // it the same if you ever re-publish that message.
    const messageId = crypto.randomUUID();
    const body = `Message for ${key}`;

    channel.publish(
      EXCHANGE,
      key,
      Buffer.from(body),
      {
        persistent: true,
        mandatory: true, // NEW 4: return it to me if nobody is bound to this key
        messageId,
      },
      // NEW 5: confirm callback.
      //   err null  -> CONFIRMED: broker accepted it (routed + stored)
      //   err set   -> NACKED: broker could not take it. Retry or alert.
      (err) => {
        if (err) {
          console.log(`  NACKED by broker: [${key}] ${messageId.slice(0, 8)}`);
        } else {
          console.log(`  CONFIRMED by broker: [${key}] ${messageId.slice(0, 8)}`);
        }
      }
    );

    console.log(`Producer: published [${key}] ${messageId.slice(0, 8)}`);
  }

  // Wait until every outstanding publish has been confirmed or nacked.
  // Rejects if any message was nacked.
  try {
    await channel.waitForConfirms();
    console.log("Producer: all messages confirmed");
  } catch (err) {
    console.error("Producer: at least one message was NACKED:", err.message);
  }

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
 *   node producer.js email sms push
 *          |
 *          v
 *   connect() -> createConfirmChannel() -> on("return") listener
 *          |
 *          v
 *   assertExchange("notifications", "direct")
 *          |
 *          v
 *   for each key:  publish(..., { persistent, mandatory, messageId }, cb)
 *          |
 *          |      broker side, per message:
 *          |      +--------------------------------------------------+
 *          |      | routed to a queue?                               |
 *          |      |   YES -> stored (persisted if persistent+durable)|
 *          |      |          -> sends CONFIRM (ack) to producer      |
 *          |      |   NO  -> sends RETURN (NO_ROUTE) to producer     |
 *          |      |          -> then still sends CONFIRM             |
 *          |      +--------------------------------------------------+
 *          v
 *   waitForConfirms() -> close
 *
 * EXPECTED OUTPUT (consumers running for email and sms, none for push)
 *
 *   Producer: published [email] 3f9a1c2e
 *   Producer: published [sms] 7b40d9aa
 *   Producer: published [push] c81e55f0
 *     CONFIRMED by broker: [email] 3f9a1c2e
 *     CONFIRMED by broker: [sms] 7b40d9aa
 *     RETURNED (no queue bound): key=[push] reason=NO_ROUTE
 *     CONFIRMED by broker: [push] c81e55f0
 *   Producer: all messages confirmed
 *
 * !! A CONFIRM DOES NOT MEAN "A CONSUMER GOT IT" !!
 *   Confirm = the broker accepted responsibility. For an unroutable
 *   message the broker still confirms (after returning it). So always use
 *   mandatory: true and watch "return" if routing matters to you.
 *   Delivery to the consumer is proven only by the consumer's ack.
 *
 * ALTERNATIVE to mandatory: an ALTERNATE EXCHANGE. Declare the main exchange
 * with { arguments: { "alternate-exchange": "unrouted" } } and unroutable
 * messages go to the "unrouted" exchange/queue (server side, no code in the
 * producer). Good for "never lose anything, inspect it later".
 *
 * BACKPRESSURE: publish() returns false when the client buffer is full.
 * When that happens, wait for the channel's "drain" event before sending
 * more. Not needed for small demos, important for bulk publishing.
 */