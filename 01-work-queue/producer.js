/**
 * LEVEL 1 - WORK QUEUE: PRODUCER
 *
 * Sends several "tasks" to one queue. Many consumers (workers) can read from
 * that queue, and RabbitMQ shares the tasks between them.
 *
 * Run:  node producer.js          (sends 8 tasks)
 *       node producer.js 20       (sends 20 tasks)
 *
 * Setup (once per project):
 *   npm i amqplib dotenv
 *   .env -> RABBITMQ_URL=amqp://guest:guest@localhost:5672
 *
 * The producer exits after sending. It does NOT wait for workers.
 * That's the point of a queue: producer and consumers are decoupled in time.
 */

require("dotenv").config();
const amqp = require("amqplib");

const QUEUE = "task_queue";

async function main() {
  const count = Number(process.argv[2]) || 8;

  const connection = await amqp.connect(process.env.RABBITMQ_URL);
  const channel = await connection.createChannel();

  connection.on("error", (err) => console.error("Connection error:", err.message));
  channel.on("error", (err) => console.error("Channel error:", err.message));

  // Same settings must be used by the consumer, or RabbitMQ throws 406.
  await channel.assertQueue(QUEUE, { durable: true });

  for (let i = 1; i <= count; i++) {
    // Real messages are usually JSON: structured, easy to extend.
    const task = {
      id: i,
      title: `Task ${i}`,
      seconds: Math.ceil(Math.random() * 4), // pretend the work takes 1-4 sec
      shouldFail: i === 5,                   // task 5 always fails (to test nack)
    };

    channel.sendToQueue(QUEUE, Buffer.from(JSON.stringify(task)), {
      persistent: true,            // survive a broker restart (queue is durable too)
      contentType: "application/json",
    });

    console.log(`Producer: sent ${task.title} (${task.seconds}s)`);
  }

  // close() flushes buffered publishes before closing.
  await channel.close();
  await connection.close();
}

main().catch((err) => {
  console.error("Producer error:", err.message);
  process.exit(1);
});

/**
 * FLOW OF THIS FILE (producer.js)
 *
 *   node producer.js 8
 *          |
 *          v
 *   connect() ---> createChannel() ---> assertQueue("task_queue", durable)
 *                                                |
 *                                                v
 *                                  loop i = 1..8 (one message each)
 *                                  { id, title, seconds, shouldFail }
 *                                                |
 *                       JSON.stringify -> Buffer -> sendToQueue (persistent)
 *                                                |
 *                                                v
 *   +-----------+        +-----------------------------------------+
 *   | producer  | -----> | default exchange ("") -> task_queue     |
 *   +-----------+        | messages wait here as "Ready"           |
 *                        +-----------------------------------------+
 *                                                |
 *                                                v
 *                        channel.close() -> connection.close() -> exit
 *
 * KEY POINTS
 *   - The producer never talks to a worker. It only talks to the queue.
 *   - It exits right after sending. Messages stay in the queue until a
 *     worker takes them (that is the decoupling a queue gives you).
 *   - Task 5 has shouldFail: true, so the consumer's nack logic gets tested.
 *
 * WHOLE SYSTEM (producer.js + consumer.js)
 *
 *   producer.js                 RabbitMQ                    consumer.js
 *  +-----------+      +-----------------------+      +--------------------+
 *  | send 8    | ---> |      task_queue       | ---> | worker-A (1 task)  |
 *  | tasks     |      |  Ready: waiting       |      +--------------------+
 *  +-----------+      |  Unacked: being worked| ---> | worker-B (1 task)  |
 *                     +-----------------------+      +--------------------+
 *                                ^                            |
 *                                |   nack(requeue) on 1st     |
 *                                +----------------------------+
 *                                    failure; ack = deleted
 */