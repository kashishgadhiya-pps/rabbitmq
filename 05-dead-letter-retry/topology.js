/**
 * LEVEL 5 - TOPOLOGY (shared by producer.js, worker.js, dlq-replay.js)
 *
 * "Topology" = the exchanges, queues and bindings. Defining it in ONE file
 * means every program declares it identically (queue settings can never
 * drift apart, which would cause 406 PRECONDITION_FAILED).
 *
 * THE RETRY LOOP, BUILT ONLY FROM DEAD-LETTERING
 *
 *   DEAD-LETTERING: when a queue has a "dead letter exchange" (DLX), a
 *   message that dies in that queue is re-published to the DLX instead of
 *   vanishing. A message DIES when:
 *     1. a consumer rejects it:  nack/reject with requeue = false
 *     2. it sits in the queue longer than its TTL (time to live)
 *     3. the queue is over its max length
 *
 *   producer
 *      |  publish key "job"
 *      v
 *   work.exchange --> [ jobs ] ---------> worker
 *        ^               |  nack (requeue=false)
 *        |               |  = message dies -> goes to jobs' DLX
 *        |               v
 *        |          retry.exchange --> [ jobs.retry ]   (NO consumers)
 *        |                                  |
 *        |   TTL expires after 5s           |
 *        |   = message dies -> goes to jobs.retry's DLX
 *        +----------------------------------+
 *
 *   After MAX_RETRIES the worker stops retrying and publishes the message
 *   to dead.exchange -> [ jobs.dead ] (the "dead letter queue", DLQ), where
 *   a human can inspect it and replay it. Nothing is ever lost.
 *
 * RULE: queue arguments (TTL, DLX, ...) can't be changed after creation.
 * To change RETRY_DELAY_MS, delete the jobs.retry queue first (UI or
 * `docker exec rabbit rabbitmqctl delete_queue jobs.retry`).
 */

const EXCHANGES = {
  work: "work.exchange",
  retry: "retry.exchange",
  dead: "dead.exchange",
};

const QUEUES = {
  main: "jobs",
  retry: "jobs.retry",
  dead: "jobs.dead",
};

const ROUTING_KEY = "job";
const RETRY_DELAY_MS = 5000; // how long a failed job waits before retrying
const MAX_RETRIES = 3;       // retries after the first attempt (4 attempts total)

async function setupTopology(channel) {
  // Three direct exchanges, all durable.
  for (const name of Object.values(EXCHANGES)) {
    await channel.assertExchange(name, "direct", { durable: true });
  }

  // MAIN queue. deadLetterExchange = where rejected messages go.
  // No deadLetterRoutingKey is set, so dead-lettered messages keep their
  // ORIGINAL routing key ("job").
  await channel.assertQueue(QUEUES.main, {
    durable: true,
    deadLetterExchange: EXCHANGES.retry,
  });

  // RETRY queue = the waiting room. Nobody consumes from it.
  //   messageTtl: every message dies after RETRY_DELAY_MS...
  //   deadLetterExchange: ...and is sent back to the work exchange,
  //                       which routes it into the main queue again.
  await channel.assertQueue(QUEUES.retry, {
    durable: true,
    messageTtl: RETRY_DELAY_MS,
    deadLetterExchange: EXCHANGES.work,
  });

  // DEAD queue = parking lot for jobs that exhausted their retries.
  await channel.assertQueue(QUEUES.dead, { durable: true });

  await channel.bindQueue(QUEUES.main, EXCHANGES.work, ROUTING_KEY);
  await channel.bindQueue(QUEUES.retry, EXCHANGES.retry, ROUTING_KEY);
  await channel.bindQueue(QUEUES.dead, EXCHANGES.dead, ROUTING_KEY);
}

module.exports = {
  EXCHANGES,
  QUEUES,
  ROUTING_KEY,
  RETRY_DELAY_MS,
  MAX_RETRIES,
  setupTopology,
};