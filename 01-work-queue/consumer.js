/**
 * LEVEL 1 - WORK QUEUE: CONSUMER (WORKER)
 *
 * Run several in separate terminals and watch the tasks get shared:
 *   node consumer.js worker-A
 *   node consumer.js worker-B
 *
 * New concepts here:
 *   1. COMPETING CONSUMERS - many workers on ONE queue; each message goes to
 *      exactly one worker (round-robin). This is how you scale processing.
 *   2. PREFETCH           - how many unacked messages a worker may hold.
 *   3. NACK               - "I failed this message" (instead of crashing).
 *   4. POISON MESSAGES    - a message that always fails; don't loop forever.
 */

require("dotenv").config();
const amqp = require("amqplib");

const QUEUE = "task_queue";
const WORKER = process.argv[2] || `worker-${process.pid}`;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function main() {
  const connection = await amqp.connect(process.env.RABBITMQ_URL);
  const channel = await connection.createChannel();

  connection.on("error", (err) => console.error("Connection error:", err.message));
  channel.on("error", (err) => console.error("Channel error:", err.message));

  await channel.assertQueue(QUEUE, { durable: true });

  // PREFETCH
  // "Don't give me a new message until I've acked the one I'm holding."
  //
  // Without it, RabbitMQ pushes messages to workers blindly, up to the full
  // queue: one worker can end up with a pile of slow tasks while another
  // sits idle. With prefetch(1), a worker only gets the next task when free,
  // so fast workers naturally take more work (fair dispatch).
  //
  // Try it: comment this line out, start 2 workers, then send 20 tasks.
  // Production values are usually 10-50, depending on how fast tasks are.
  channel.prefetch(1);

  console.log(`[${WORKER}] waiting for tasks on "${QUEUE}"...`);

  await channel.consume(QUEUE, async (message) => {
    if (!message) return; // consumer cancelled by broker

    const redelivered = message.fields.redelivered;
    let task;

    try {
      // A malformed message would throw here. It will NEVER succeed,
      // so retrying makes no sense (see the catch block).
      task = JSON.parse(message.content.toString());

      console.log(
        `[${WORKER}] started ${task.title} (${task.seconds}s)` +
          (redelivered ? " [REDELIVERED]" : "")
      );

      await sleep(task.seconds * 1000); // pretend to work

      if (task.shouldFail) {
        throw new Error(`${task.title} failed while processing`);
      }

      console.log(`[${WORKER}] finished ${task.title}`);
      channel.ack(message); // success: delete the message (exactly once!)
    } catch (err) {
      console.error(`[${WORKER}] error: ${err.message}`);

      // NACK signature: channel.nack(message, allUpTo, requeue)
      //   allUpTo = false -> only this message
      //   requeue = true  -> put it back in the queue (try again)
      //   requeue = false -> discard it (or send to a dead-letter exchange)
      //
      // Strategy used here: retry ONCE, then give up.
      //   - first failure  (redelivered = false) -> requeue and try again
      //   - second failure (redelivered = true)  -> discard
      //
      // WHY: nack(requeue=true) every time creates an infinite loop on a
      // poison message: fail, requeue, fail, requeue... burning CPU and
      // blocking the queue. Always have an exit.
      //
      // In production, "discard" becomes a DEAD-LETTER QUEUE so failed
      // messages are saved for inspection instead of lost (Level 5).

      //    delivered -> Unacked (RabbitMQ keeps it)
     //    |
     //    |-- ack ---------------------> deleted
     //    |-- nack, requeue = true ----> back to Ready
    //     |-- nack, requeue = false ---> deleted (or dead-lettered)
    //     '-- worker connection lost --> back to Ready (redelivered: true)

      if (!redelivered) {
        console.log(`[${WORKER}] nack -> requeue for one retry`);
        channel.nack(message, false, true);
      } else {
        console.log(`[${WORKER}] nack -> discarding (already retried)`);
        channel.nack(message, false, false);
      }
    }
  });

  // Graceful shutdown: on Ctrl+C, close cleanly so unacked messages
  // return to the queue immediately.
  process.on("SIGINT", async () => {
    console.log(`\n[${WORKER}] shutting down...`);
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
 * EXPERIMENTS (do these one by one, watch the UI at http://localhost:15672)
 *
 * 1. ROUND-ROBIN / FAIR DISPATCH
 *    Start worker-A and worker-B, then run `node producer.js 10`.
 *    Tasks are shared between them. Because of prefetch(1), a worker that
 *    finishes quickly picks up more.
 *
 * 2. SCALING
 *    Run `node producer.js 20` with ONE worker, then start a second worker
 *    while it's busy. The second one immediately starts taking tasks.
 *
 * 3. KILL A WORKER MID-TASK
 *    Send tasks, press Ctrl+C or `kill -9` a worker while it's working.
 *    Its unacked task returns to the queue and another worker finishes it
 *    (marked [REDELIVERED]). Nothing is lost. This is why ack comes AFTER
 *    the work.
 *
 * 4. NACK / POISON MESSAGE
 *    Task 5 always fails. Watch it: fail -> requeue -> retry -> fail ->
 *    discarded. Then change the code to always nack(message, false, true)
 *    and watch it loop forever. That's the bug to avoid.
 *
 * 5. NO PREFETCH
 *    Comment out channel.prefetch(1), start 2 workers, send 20 tasks.
 *    One worker may get a pile of slow tasks while the other is idle.
 */

/**
 * FLOW OF THIS FILE (consumer.js)
 *
 *   node consumer.js worker-A
 *          |
 *          v
 *   connect() ---> createChannel() ---> assertQueue("task_queue", durable)
 *                                                |
 *                                                v
 *                                       prefetch(1)
 *                          "hold at most 1 unacked message at a time"
 *                                                |
 *                                                v
 *                                  consume("task_queue", callback)
 *                                  (stays running, waits for messages)
 *                                                |
 *                       a message arrives (one at a time)
 *                                                |
 *                                                v
 *                                   JSON.parse(message.content)
 *                                                |
 *                                                v
 *                               sleep(task.seconds)  <- "the work"
 *                                                |
 *                         +----------------------+----------------------+
 *                         |                                             |
 *                    work succeeded                              work threw an error
 *                         |                                             |
 *                         v                                             v
 *                  channel.ack(message)                     was it redelivered?
 *                  message DELETED                            |             |
 *                  worker gets next task                     NO            YES
 *                                                             |             |
 *                                                             v             v
 *                                                   nack(requeue = true)  nack(requeue = false)
 *                                                   back in the queue,    message DROPPED
 *                                                   retried once          (Level 5: dead-letter queue)
 *
 * MESSAGE STATES YOU SEE IN THE MANAGEMENT UI
 *   Ready    = in the queue, waiting for a worker
 *   Unacked  = delivered to a worker, not yet acked or nacked
 *   (gone)   = acked, or nacked with requeue = false
 *
 * IF A WORKER DIES MID-TASK (Ctrl+C, kill -9, crash)
 *   Its Unacked message returns to Ready and another worker takes it,
 *   marked redelivered: true. Nothing is lost.
 *
 * RULES TO REMEMBER
 *   - Exactly ONE ack or nack per message. A second one closes the channel
 *     with 406 "unknown delivery tag".
 *   - ack AFTER the work succeeds, never before.
 *   - Never nack(requeue = true) forever. A poison message loops endlessly.
 *   - assertQueue settings must match the producer's, or 406 PRECONDITION_FAILED.
 */