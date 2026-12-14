/**
 * RABBITMQ HELLO WORLD (amqplib) - reference notes
 *
 * Setup:
 *   docker run -d --name rabbit -p 5672:5672 -p 15672:15672 rabbitmq:3-management
 *   npm i amqplib dotenv
 *   .env  ->  RABBITMQ_URL=amqp://guest:guest@localhost:5672
 *   Management UI: http://localhost:15672  (guest / guest)
 *
 * Flow in this file:
 *   producer --> [default exchange ""] --> test_queue --> consumer
 *
 * The default exchange is a built-in "direct" exchange. RabbitMQ binds every
 * queue to it automatically, using the queue's own name as the routing key.
 * That is why sendToQueue("test_queue", ...) works with no exchange set up.
 */

require("dotenv").config();
const amqp = require("amqplib");

async function main() {
  let connection;

  try {
    // 1. CONNECTION
    // One TCP connection per application. Expensive to open, so open it once
    // at startup and reuse it. Never open one per message.
    connection = await amqp.connect(process.env.RABBITMQ_URL);

    // 2. CHANNEL
    // A lightweight virtual connection inside the TCP connection.
    // All real work (declare, publish, consume, ack) happens on a channel.
    const channel = await connection.createChannel();

    // Errors from the server (e.g. 406 PRECONDITION_FAILED) arrive as events,
    // NOT as exceptions, so try/catch alone will not catch them.
    // Without these listeners Node crashes with an unhandled 'error' event.
    connection.on("error", (err) => console.error("Connection error:", err.message));
    channel.on("error", (err) => console.error("Channel error:", err.message));

    const queue = "test_queue";

    // 3. ASSERT QUEUE
    // "Make sure this queue exists": creates it if missing, does nothing if it
    // already exists with the SAME settings.
    //
    // durable: true  -> the queue itself survives a RabbitMQ restart.
    //
    // RULE: queue settings can't be changed after creation. If you call
    // assertQueue with different settings than the existing queue, RabbitMQ
    // closes the channel with "406 PRECONDITION_FAILED - inequivalent arg".
    // Fix: delete the queue (UI, or `docker exec rabbit rabbitmqctl delete_queue test_queue`)
    // or use a new queue name.
    await channel.assertQueue(queue, { durable: true });

    // 4. PRODUCE (send a message)
    // Message body must be a Buffer (bytes), so convert strings (or JSON) first.
    //
    // persistent: true -> the message is written to disk.
    //
    // DURABLE vs PERSISTENT - you need BOTH for a message to survive a restart:
    //   durable queue + persistent message   -> message survives
    //   non-durable queue + persistent msg   -> queue gone, message gone
    //   durable queue + non-persistent msg   -> queue stays, message gone
    //
    // Even with both, there is a tiny crash window. Production closes it with
    // publisher confirms (createConfirmChannel) and quorum queues.
    channel.sendToQueue(queue, Buffer.from("Hello RabbitMQ!"), {
      persistent: true,
    });
    console.log("Producer: Message sent successfully");

    // 5. CONSUME (receive messages)
    // RabbitMQ PUSHES messages to this callback as they arrive (no polling).
    // Messages already waiting in the queue are delivered first.
    await channel.consume(queue, async (message) => {
      // null means the broker cancelled this consumer (queue deleted, etc.)
      if (!message) return;

      // message.content    -> Buffer body
      // message.fields     -> delivery info (routingKey, exchange, redelivered)
      // message.properties -> headers, persistent flag, etc.
      console.log(
        "Consumer received:",
        message.content.toString(),
        "| redelivered:",
        message.fields.redelivered // true = delivered before and returned to queue
      );

      // ... do the real work here (send email, save to DB, call an API) ...

      // 6. ACK
      // "I finished this successfully, delete it now."
      // Call it AFTER the work succeeds, and EXACTLY ONCE per message.
      // A second ack on the same message -> 406 "unknown delivery tag"
      // and the channel is closed.
      //
      // What happens without an ack:
      //   - message stays in "Unacked" while the consumer is connected
      //   - if the consumer crashes or disconnects, RabbitMQ puts it back in
      //     "Ready" and redelivers it (redelivered: true)
      // => at-least-once delivery: never lost, but can arrive TWICE,
      //    so real handlers must be idempotent (safe to run twice).
      //
      // {noAck: true} on consume() deletes on delivery instead: faster, but a
      // crash loses the message. Avoid it for anything important.
      channel.ack(message);
    });

    console.log("Consumer: Waiting for messages...");
    // The process stays alive because the consumer is still subscribed.
    // Press Ctrl+C to stop.
  } catch (error) {
    console.error("RabbitMQ error:", error.message);
    if (connection) await connection.close();
    process.exit(1);
  }
}

main();

/**
 * THINGS YOU TESTED (worth remembering)
 *
 * 1. Restart experiment (docker restart rabbit, wait ~20s, then ONLY look at the UI):
 *      - non-durable queue  -> gone after restart, message too
 *      - durable queue      -> still there, persistent messages still inside
 *    Don't rerun your code before checking: assertQueue would recreate the queue
 *    and hide the result.
 *
 * 2. Forgot the ack / crashed before the ack:
 *      -> message goes back to Ready, comes back with redelivered: true
 *
 * 3. Duplicate ack:
 *      -> 406 unknown delivery tag, channel closed
 *
 * 4. "Socket closed abruptly during opening handshake":
 *      -> broker was still starting after a restart, wait and retry
 *
 * NEXT LEVELS
 *   1. Separate producer/consumer files, work queues, prefetch
 *   2. Direct exchange (assertExchange, bindQueue, routing keys)
 *   3. Fanout and topic exchanges
 *   4. Reliability: nack, publisher confirms, mandatory flag, idempotency
 *   5. Dead-letter exchanges, retries with delay
 *   6. Production: reconnect logic, graceful shutdown, quorum queues, monitoring
 */