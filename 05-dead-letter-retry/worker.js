/**
 * LEVEL 5 - WORKER: RETRY WITH DELAY + DEAD LETTER QUEUE
 *
 * Run: node worker.js     (then run node producer.js)
 *
 * Fixes the limits of the Level 1 "retry once" logic:
 *   - retries now WAIT (RETRY_DELAY_MS) instead of hammering immediately
 *   - retries are COUNTED, so you can allow 3, 5, any number
 *   - a crash no longer looks like a failure (we count real rejections)
 *   - a job that always fails ends in a dead letter queue, not in the trash
 *   - a malformed message goes straight to the dead queue (retrying it
 *     can never help)
 */

require("dotenv").config();
const amqp = require("amqplib");
const {
  setupTopology,
  EXCHANGES,
  QUEUES,
  ROUTING_KEY,
  RETRY_DELAY_MS,
  MAX_RETRIES,
} = require("./topology");

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * HOW WE COUNT RETRIES: the x-death header.
 * Every time RabbitMQ dead-letters a message it adds/updates an entry in
 * message.properties.headers["x-death"], like:
 *   { queue: "jobs",       reason: "rejected", count: 2, ... }
 *   { queue: "jobs.retry", reason: "expired",  count: 2, ... }
 * The "jobs" + "rejected" entry counts how many times a worker nacked this
 * message. No entry = never failed before = 0 retries so far.
 */
function getRetryCount(message) {
  const deaths = (message.properties.headers || {})["x-death"] || [];
  const entry = deaths.find(
    (d) => d.queue === QUEUES.main && d.reason === "rejected"
  );
  return entry ? Number(entry.count) : 0;
}

// publish() with a confirm callback, as a promise (Level 4 idea).
function publishConfirmed(channel, exchange, key, content, options) {
  return new Promise((resolve, reject) => {
    channel.publish(exchange, key, content, options, (err) =>
      err ? reject(err) : resolve()
    );
  });
}

/**
 * Park a message in the dead letter queue, THEN ack the original.
 * Order matters: if we acked first and crashed, the job would be lost.
 * If the publish fails, requeue the original so we try again.
 * (A crash between publish and ack could park the job twice: acceptable,
 * and handlers should be idempotent anyway, see Level 4.)
 */
async function parkInDeadQueue(channel, message, reason) {
  try {
    await publishConfirmed(
      channel,
      EXCHANGES.dead,
      ROUTING_KEY,
      message.content,
      {
        persistent: true,
        messageId: message.properties.messageId,
        headers: {
          "failure-reason": reason,
          "retries-used": getRetryCount(message),
        },
      }
    );
    channel.ack(message);
  } catch (err) {
    console.error(`[worker] could not reach dead queue (${err.message}), requeueing`);
    channel.nack(message, false, true);
  }
}

async function main() {
  const connection = await amqp.connect(process.env.RABBITMQ_URL);
  const channel = await connection.createConfirmChannel();

  connection.on("error", (err) => console.error("Connection error:", err.message));
  channel.on("error", (err) => console.error("Channel error:", err.message));

  await setupTopology(channel);
  channel.prefetch(1);

  console.log(`[worker] waiting on "${QUEUES.main}" (max ${MAX_RETRIES} retries, ${RETRY_DELAY_MS / 1000}s delay)`);

  await channel.consume(QUEUES.main, async (message) => {
    if (!message) return;

    const retries = getRetryCount(message);
    const attempt = retries + 1;
    let job;

    // 1. Malformed message: it will NEVER succeed, so don't retry it.
    try {
      job = JSON.parse(message.content.toString());
    } catch (err) {
      console.error(`[worker] malformed message -> dead queue (${err.message})`);
      await parkInDeadQueue(channel, message, `malformed: ${err.message}`);
      return;
    }

    console.log(`[worker] started ${job.title} | attempt ${attempt}`);

    try {
      await sleep(500); // pretend to work

      // TEST SWITCH: fail while we have retried fewer times than failTimes
      if (retries < job.failTimes) {
        throw new Error(`${job.title} failed (simulated)`);
      }

      console.log(`[worker] finished ${job.title}`);
      channel.ack(message);
    } catch (err) {
      console.error(`[worker] error: ${err.message}`);

      if (retries < MAX_RETRIES) {
        // 2. Retries left: nack with requeue = FALSE.
        //    The message dies in "jobs" -> dead-lettered to retry.exchange ->
        //    waits RETRY_DELAY_MS in jobs.retry -> returns to "jobs".
        //    (requeue = true would put it back instantly with no delay.)
        console.log(
          `[worker] nack -> retry queue (retry ${retries + 1} of ${MAX_RETRIES}, back in ${RETRY_DELAY_MS / 1000}s)`
        );
        channel.nack(message, false, false);
      } else {
        // 3. Retries used up: park it for a human.
        console.log(`[worker] retries used up -> dead queue (${job.title})`);
        await parkInDeadQueue(channel, message, err.message);
      }
    }
  });

  process.on("SIGINT", async () => {
    console.log("\n[worker] shutting down...");
    await channel.close();
    await connection.close();
    process.exit(0);
  });
}

main().catch((err) => {
  console.error("Worker error:", err.message);
  process.exit(1);
});

/**
 * FLOW FOR ONE MESSAGE
 *
 *   message arrives in "jobs"
 *        |
 *        v
 *   retries = x-death count (jobs/rejected)
 *        |
 *        v
 *   JSON.parse fails? --YES--> publish to dead queue -> ack
 *        | NO
 *        v
 *   do the work
 *        |
 *   +----+------------------------------+
 *   | success                           | failure
 *   v                                   v
 *   ack (done)                  retries < MAX_RETRIES ?
 *                                 |YES              |NO
 *                                 v                 v
 *                       nack(requeue=false)   publish to dead queue
 *                       -> jobs.retry          then ack
 *                       -> wait 5s
 *                       -> back in "jobs"
 *
 * EXPECTED OUTPUT (order is approximate: other jobs run during the 5s waits)
 *
 *   [worker] started Job 1 | attempt 1
 *   [worker] finished Job 1
 *   [worker] started Job 2 | attempt 1
 *   [worker] error: Job 2 failed (simulated)
 *   [worker] nack -> retry queue (retry 1 of 3, back in 5s)
 *   [worker] started Job 3 | attempt 1
 *   [worker] finished Job 3
 *   [worker] started Job 4 | attempt 1
 *   [worker] error: Job 4 failed (simulated)
 *   [worker] nack -> retry queue (retry 1 of 3, back in 5s)
 *        ... about 5 seconds pass ...
 *   [worker] started Job 2 | attempt 2
 *   [worker] error: Job 2 failed (simulated)
 *   [worker] nack -> retry queue (retry 2 of 3, back in 5s)
 *   [worker] started Job 4 | attempt 2
 *   ...
 *   [worker] started Job 2 | attempt 3
 *   [worker] finished Job 2                    <- the retry paid off
 *   ...
 *   [worker] started Job 4 | attempt 4
 *   [worker] error: Job 4 failed (simulated)
 *   [worker] retries used up -> dead queue (Job 4)
 *
 * WHAT THE UI SHOWS (http://localhost:15672 -> Queues)
 *   jobs.retry : Ready count rises while failed jobs wait, drops to 0 as
 *                their TTL expires
 *   jobs.dead  : ends with 1 message (Job 4)
 *
 * EXPERIMENTS
 *   1. Run the worker, then the producer. Compare with the expected output.
 *   2. Inspect the dead message: UI -> Queues -> jobs.dead -> "Get messages".
 *      Look at the headers: failure-reason, retries-used.
 *   3. Replay: node dlq-replay.js moves Job 4 back into the main queue.
 *      It fails and dies again (the cause was never fixed). Replaying only
 *      makes sense AFTER you fix the bug.
 *   4. Malformed message: UI -> Exchanges -> work.exchange -> Publish
 *      message, routing key "job", payload  hello . The worker sends it
 *      straight to jobs.dead with no retries.
 *   5. Kill the worker (Ctrl+C) while Job 2 is waiting in jobs.retry, then
 *      start it again. The message is still in RabbitMQ (durable queue +
 *      persistent message) and comes back when its TTL expires.
 */