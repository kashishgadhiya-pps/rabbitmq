/**
 * LEVEL 6 - TOPOLOGY WITH QUORUM QUEUES
 *
 * QUORUM QUEUES are the production queue type. Compared to classic queues:
 *   - replicated across several RabbitMQ nodes (Raft consensus): losing one
 *     server doesn't lose messages or availability
 *   - always durable, messages are always written to disk
 *   - built-in poison message protection: x-delivery-limit
 *   - need an odd-sized cluster (3 nodes) to get the real benefit. On your
 *     single Docker node they work, but with just one replica.
 *
 * Choose the type when the queue is CREATED, with the "x-queue-type"
 * argument. You cannot convert a queue later: delete it and create a new one.
 *
 * DELIVERY LIMIT: each time a message is returned to the queue (nack with
 * requeue = true, or a consumer dying) the broker counts it in the
 * "x-delivery-count" header. Once it is returned more than
 * DELIVERY_LIMIT times, the broker dead-letters it (to our DLX) instead of
 * redelivering forever. It is the safety net against poison messages.
 * (For DELAYED retries use the Level 5 retry-queue pattern instead; the
 * delivery limit redelivers immediately.)
 *
 *   publisher --> [prod.exchange] --job--> (prod.jobs)  quorum, limit 5
 *                                              |
 *                                              | over the limit, or nack(requeue = false)
 *                                              v
 *                                   [prod.dead.exchange] --job--> (prod.jobs.dead)
 */

const EXCHANGE = "prod.exchange";
const DEAD_EXCHANGE = "prod.dead.exchange";
const QUEUE = "prod.jobs";
const DEAD_QUEUE = "prod.jobs.dead";
const ROUTING_KEY = "job";
const DELIVERY_LIMIT = 5;

async function setupTopology(channel) {
  await channel.assertExchange(EXCHANGE, "direct", { durable: true });
  await channel.assertExchange(DEAD_EXCHANGE, "direct", { durable: true });

  await channel.assertQueue(QUEUE, {
    durable: true, // required for quorum queues
    deadLetterExchange: DEAD_EXCHANGE,
    arguments: {
      "x-queue-type": "quorum",
      "x-delivery-limit": DELIVERY_LIMIT,
    },
  });

  await channel.assertQueue(DEAD_QUEUE, {
    durable: true,
    arguments: { "x-queue-type": "quorum" },
  });

  await channel.bindQueue(QUEUE, EXCHANGE, ROUTING_KEY);
  await channel.bindQueue(DEAD_QUEUE, DEAD_EXCHANGE, ROUTING_KEY);
}

module.exports = {
  EXCHANGE,
  DEAD_EXCHANGE,
  QUEUE,
  DEAD_QUEUE,
  ROUTING_KEY,
  DELIVERY_LIMIT,
  setupTopology,
};