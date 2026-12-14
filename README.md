# RabbitMQ + amqplib (Node.js) Cheat Sheet

Everything from Levels 0 to 6 in one place: concepts, every function with its
arguments, copy-paste code, rules, errors and commands.

## Contents

1. [Repo map](#1-repo-map)
2. [Setup](#2-setup)
3. [Core concepts](#3-core-concepts)
4. [Message anatomy](#4-message-anatomy)
5. [amqplib API reference](#5-amqplib-api-reference)
6. [Exchange types](#6-exchange-types)
7. [Reliability](#7-reliability)
8. [Code templates](#8-code-templates)
9. [Retry + dead letter pattern](#9-retry--dead-letter-pattern)
10. [Production pieces](#10-production-pieces)
11. [Rules to remember](#11-rules-to-remember)
12. [Errors and fixes](#12-errors-and-fixes)
13. [Commands](#13-commands)
14. [Choosing what to use](#14-choosing-what-to-use)
15. [Not covered](#15-not-covered)

---

## 1. Repo map

| Level | Folder / file | What it taught |
|---|---|---|
| 0 | `rabbitmq-hello-world.js` | connection, channel, `assertQueue`, `durable`, `sendToQueue`, `persistent`, `consume`, `ack`, `redelivered` |
| 1 | `01-work-queue/` | separate producer/consumer, competing consumers, `prefetch`, `nack`, graceful `SIGINT` |
| 2 | `02-direct-exchange/` | `assertExchange`, `bindQueue`, `publish`, routing keys, direct exchange |
| 3 | `03-fanout-topic/` | fanout (broadcast), topic (`*` and `#` patterns) |
| 4 | `04-reliable-delivery/` | publisher confirms, `mandatory` + `return`, `messageId`, idempotent consumer |
| 5 | `05-dead-letter-retry/` | dead letter exchange, TTL, retry with delay, `x-death`, DLQ replay |
| 6 | `06-production/` | auto-reconnect, quorum queues, delivery limit, graceful shutdown, monitoring |

---

## 2. Setup

```bash
# broker (5672 = AMQP, 15672 = management UI)
docker run -d --name rabbit -p 5672:5672 -p 15672:15672 rabbitmq:3-management

# project
npm i amqplib dotenv
```

`.env` (must be in the folder you run `node` from, or you see `injected env (0)`):

```
RABBITMQ_URL=amqp://guest:guest@localhost:5672?heartbeat=30
```

UI: http://localhost:15672 (login `guest` / `guest`).
After `docker restart rabbit` wait 10 to 20 seconds before connecting.

---

## 3. Core concepts

```
Producer --(routing key)--> Exchange --(binding)--> Queue --> Consumer
```

| Term | Meaning |
|---|---|
| **Broker** | The whole RabbitMQ server (what runs in Docker). Contains exchanges, queues, bindings, users, vhosts |
| **Connection** | One TCP connection to the broker. Expensive: open once per app |
| **Channel** | Lightweight virtual connection inside a connection. All work happens on a channel |
| **Exchange** | A router inside the broker. Stores nothing. Decides which queue(s) get a message |
| **Queue** | Buffer that actually stores messages until a consumer takes them |
| **Binding** | Rule linking an exchange to a queue, with a binding key or pattern |
| **Routing key** | Label on a message, set by the producer |
| **Consumer** | Reads from a queue and acks each message |
| **Virtual host (vhost)** | Isolated namespace: own exchanges, queues, permissions. Default is `/` |
| **DLX / DLQ** | Dead letter exchange / queue: where messages go when they "die" |

### Broker vs exchange

```
 BROKER (the RabbitMQ server, what you run in Docker)
 +-----------------------------------------------------------+
 |  virtual host "/"                                         |
 |                                                           |
 |   exchange        bindings         queues                 |
 |  +-------------+                 +-------------+          |
 |  |notifications|--- "email" ---> | email_queue |          |
 |  |  (direct)   |--- "sms"   ---> | sms_queue   |          |
 |  +-------------+                 +-------------+          |
 +-----------------------------------------------------------+
      ^                                          |
      | publish                                  v consume
   producer                                  consumer
```

| | Broker | Exchange |
|---|---|---|
| What | The RabbitMQ server process | A router inside the broker |
| Stores messages | Yes, in its queues | No, only routes |
| How many | One per server (or per cluster node) | Many, you create them |
| Created by | You start it (`docker run`) | Your code (`assertExchange`) |
| In code | `amqp.connect(url)` | `assertExchange(name, type)` |

A **publisher confirm** means "the broker accepted responsibility", not "a consumer got it".

### The default exchange (your hello world)

Built in, name is `""`, type direct. RabbitMQ binds every queue to it using the
queue's own name as the key.

```js
channel.sendToQueue("task_queue", buf)  ===  channel.publish("", "task_queue", buf)
```

---

## 4. Message anatomy

```
message
 |- content      Buffer (the body). JSON.parse(message.content.toString())
 |- fields       set by RabbitMQ
 |     redelivered   true = delivered before and returned to the queue
 |     routingKey    the key the producer used
 |     exchange      exchange it came through
 |     deliveryTag   id used by ack/nack
 '- properties   set by the producer (publish options)
       persistent / deliveryMode, contentType, messageId, correlationId,
       replyTo, expiration, timestamp, headers
```

Your own data (`task.title`, `task.shouldFail`) lives **inside** `content`.
RabbitMQ never reads it.

```js
// send: object -> string -> bytes
Buffer.from(JSON.stringify(task))
// receive: bytes -> string -> object
JSON.parse(message.content.toString())
```

---

## 5. amqplib API reference

### Connection and channel

```js
const amqp = require("amqplib");

const connection = await amqp.connect(url, socketOptions);
const channel = await connection.createChannel();
const confirmChannel = await connection.createConfirmChannel(); // publishers
await channel.close();
await connection.close();
```

| Call | Notes |
|---|---|
| `amqp.connect(url, opts)` | `heartbeat` goes in the URL (`?heartbeat=30`). `opts.clientProperties.connection_name` names it in the UI |
| `connection.createChannel()` | normal channel |
| `connection.createConfirmChannel()` | adds publisher confirms |
| `close()` | flushes pending publishes, returns unacked messages to the queue |

### Events (always attach them)

```js
connection.on("error", (err) => ...);   // server-side errors arrive as EVENTS, not exceptions
connection.on("close", () => ...);      // reconnect here
channel.on("error", (err) => ...);      // e.g. 406 closes only the channel
channel.on("close", () => ...);
channel.on("return", (msg) => ...);     // mandatory message was unroutable
channel.on("drain", () => ...);         // buffer free again after publish() returned false
```

Without an `error` listener Node crashes with an unhandled `error` event.

### Exchanges

```js
await channel.assertExchange(name, type, options);   // type: "direct" | "fanout" | "topic" | "headers"
await channel.deleteExchange(name);
```

| Option | Meaning |
|---|---|
| `durable` | survives broker restart (amqplib default is `true`, write it anyway) |
| `autoDelete` | removed when the last queue unbinds |
| `internal` | only other exchanges can publish to it |
| `alternateExchange` | catch-all for unroutable messages |

### Queues

```js
const { queue, messageCount, consumerCount } = await channel.assertQueue(name, options);
await channel.checkQueue(name);           // throws (and closes the channel) if missing
await channel.deleteQueue(name, { ifUnused, ifEmpty });
await channel.purgeQueue(name);           // remove all Ready messages
```

| `assertQueue` option | Meaning |
|---|---|
| `durable` | queue survives broker restart |
| `exclusive` | only this connection can use it, deleted when it closes |
| `autoDelete` | deleted after the last consumer leaves |
| `messageTtl` | ms a message may wait before it dies |
| `expires` | ms of disuse before the queue itself is deleted |
| `maxLength` | max messages, overflow dies |
| `maxPriority` | enable priority queue (1 to 255) |
| `deadLetterExchange` | where dying messages go |
| `deadLetterRoutingKey` | key to use when dead-lettering (default: original key) |
| `arguments` | raw extras, e.g. `{ "x-queue-type": "quorum", "x-delivery-limit": 5 }` |

Name `""` makes RabbitMQ generate a unique queue name (use with `exclusive: true`).
**Settings can't change after creation** (see errors).

### Bindings

```js
await channel.bindQueue(queue, exchange, bindingKeyOrPattern);
await channel.unbindQueue(queue, exchange, bindingKeyOrPattern);
```

Call once per key. A queue can have many bindings, a key can feed many queues.

### Publishing

```js
channel.sendToQueue(queue, buffer, options);                      // via default exchange
channel.publish(exchange, routingKey, buffer, options);           // returns boolean
confirmChannel.publish(exchange, key, buffer, options, (err) => {});  // confirm callback
await confirmChannel.waitForConfirms();                           // all outstanding confirmed
```

| Publish option | Meaning |
|---|---|
| `persistent: true` | write to disk (queue must be durable too) |
| `mandatory: true` | return the message via `"return"` if no queue matches |
| `messageId` | unique id, for idempotency |
| `correlationId`, `replyTo` | request/reply pattern |
| `contentType` | label, e.g. `"application/json"` |
| `headers` | your own key/value metadata |
| `expiration` | per-message TTL in ms, as a string |
| `priority` | for priority queues |
| `timestamp`, `type`, `appId`, `userId` | metadata |

`publish()` returns `false` when the client buffer is full: wait for `"drain"`.
`sendToQueue("test_queue", ...)` with no exchange is the default exchange.

### Consuming

```js
const { consumerTag } = await channel.consume(queue, (message) => {
  if (!message) return;            // null = broker cancelled this consumer
  // ...work...
  channel.ack(message);
}, { noAck: false });

await channel.cancel(consumerTag); // stop receiving new messages
const msg = await channel.get(queue, { noAck: false }); // ONE message on demand, false if empty
```

| | `consume` | `get` |
|---|---|---|
| Style | subscription, broker pushes | you pull one message |
| Use | long-running workers | one-off scripts, DLQ replay |

`consume` options: `noAck` (auto-delete on delivery, can lose messages), `exclusive`, `consumerTag`, `priority`.

### Ack, nack, reject, prefetch

```js
channel.ack(message);                       // done, delete it
channel.nack(message, allUpTo, requeue);    // failed
channel.reject(message, requeue);           // like nack for a single message
channel.prefetch(count);                    // max unacked messages per consumer
```

| Call | Result |
|---|---|
| `ack(msg)` | message deleted |
| `nack(msg, false, true)` | back in the queue **now** (no delay) |
| `nack(msg, false, false)` | dies: dead-lettered if the queue has a DLX, otherwise deleted |
| `nack(msg, true, ...)` | `allUpTo = true` affects all earlier unacked messages too |

Exactly **one** ack or nack per message.

---

## 6. Exchange types

All use the same three calls. Only the type string and the keys change:

```js
channel.assertExchange(name, type, { durable: true });
channel.bindQueue(queue, exchange, bindingKey);
channel.publish(exchange, routingKey, buffer, options);
```

| Type | Binding key | Publish key | Delivered when |
|---|---|---|---|
| **default** `""` | queue name (automatic) | queue name | exact |
| **direct** | `"email"` | `"email"` | `routingKey === bindingKey` |
| **fanout** | `""` (ignored) | `""` (ignored) | always, to EVERY bound queue |
| **topic** | pattern `"auth.*"`, `"#"` | real key `"auth.error"` | key matches pattern |
| **headers** | header match rules | ignored | headers match (rarely used) |

```js
// direct
await ch.assertExchange("notifications", "direct", { durable: true });
await ch.bindQueue("email_queue", "notifications", "email");
ch.publish("notifications", "email", Buffer.from("hi"));

// fanout
await ch.assertExchange("broadcast", "fanout", { durable: true });
await ch.bindQueue("email_sub", "broadcast", "");
ch.publish("broadcast", "", Buffer.from("hi"));

// topic
await ch.assertExchange("logs_topic", "topic", { durable: true });
await ch.bindQueue("errors_queue", "logs_topic", "*.error");
ch.publish("logs_topic", "auth.error", Buffer.from("Login failed"));
```

### Topic wildcards (only in the binding pattern, never when publishing)

| Wildcard | Means |
|---|---|
| `*` | exactly ONE word |
| `#` | ZERO or more words |

Keys are words separated by dots, max 255 bytes.

| key | `*.error` | `auth.*` | `payment.#` | `#` |
|---|---|---|---|---|
| `auth.error` | yes | yes | no | yes |
| `auth.info` | no | yes | no | yes |
| `payment.error` | yes | no | yes | yes |
| `payment.info.slow` | no | no | yes | yes |
| `error` | no | no | no | yes |

Pattern `#` behaves like fanout. A pattern with no wildcard behaves like direct.
**Quote patterns in the shell:** `node c.js q "*.error"` and `"#"` (`#` starts a comment).

### Delivery behaviour

| Situation | Result |
|---|---|
| One queue matches | that queue gets it |
| Several queues match | each gets its own copy |
| One queue matches via two patterns | delivered **once** |
| No queue matches | **dropped silently** (use `mandatory`) |
| Two consumers on the SAME queue | share messages (round-robin) |
| Two consumers on DIFFERENT queues | each gets every message |
| Message published before a binding exists | not delivered to that queue |

---

## 7. Reliability

### Durable vs persistent: you need BOTH

| Queue | Message | After broker restart |
|---|---|---|
| durable | persistent | queue + message survive |
| not durable | persistent | queue gone, message gone |
| durable | not persistent | queue stays, message lost |
| not durable | not persistent | everything gone |

Durable exchange + durable queue + `persistent: true`. Persistence still has a tiny crash window: close it with publisher confirms and quorum queues.

### Message states (management UI)

```
 producer --> Ready (in queue) --> Unacked (delivered, being worked) --> gone
                  ^                        |
                  '---- returned: consumer died, nack requeue=true ----'
```

| State | Meaning |
|---|---|
| Ready | waiting in the queue |
| Unacked | delivered to a consumer, no ack/nack yet |
| gone | acked, or nacked without requeue (and no DLX) |

What RabbitMQ does with an unacked message:

| Event | Result |
|---|---|
| `ack` | deleted |
| `nack` requeue=true | back to Ready now, `redelivered: true` |
| `nack` requeue=false | deleted, or dead-lettered if the queue has a DLX |
| worker's channel/connection closes (crash, Ctrl+C, network) | back to Ready, `redelivered: true` |
| worker alive but never acks | stays Unacked, blocks that prefetch slot |

Safety nets for stuck consumers: **heartbeats** (dead connections) and the
**consumer ack timeout** (default 30 minutes, then the channel is closed).

### Delivery guarantees

| Mode | How | Risk |
|---|---|---|
| At-most-once | `consume(..., { noAck: true })` | crash loses the message |
| **At-least-once** | ack AFTER the work succeeds | message may arrive **twice** |

So handlers must be **idempotent**: running twice = running once.

```js
const id = message.properties.messageId;
if (processed.has(id)) { channel.ack(message); return; }   // duplicate: skip work, still ack
await doWork();
processed.add(id);        // real systems: DB unique key, same transaction as the side effect
channel.ack(message);
```

### Publisher confirms and mandatory

```js
const ch = await connection.createConfirmChannel();
ch.on("return", (msg) => console.log("unroutable:", msg.fields.routingKey));

ch.publish(exchange, key, buf, { persistent: true, mandatory: true, messageId }, (err) => {
  // err null = broker CONFIRMED, err set = NACKED
});
await ch.waitForConfirms();
```

| Mechanism | Answers |
|---|---|
| Confirm | Did the broker accept my message? |
| `mandatory` + `return` | Did it reach at least one queue? |
| Consumer `ack` | Was it processed? |

An unroutable message is returned **and then still confirmed**. A confirm is not delivery to a consumer.

Alternative to `mandatory`: declare the exchange with `alternateExchange` so unroutable messages go to a catch-all queue server-side.

### Dead-lettering: when a message "dies"

1. consumer `nack`/`reject` with `requeue = false`
2. message TTL expires
3. queue max length exceeded
4. (quorum queues) delivery limit exceeded

A dying message is re-published to the queue's `deadLetterExchange`. RabbitMQ records
each death in the `x-death` header:

```js
message.properties.headers["x-death"] = [
  { queue: "jobs",       reason: "rejected", count: 2 },  // worker nacked it twice
  { queue: "jobs.retry", reason: "expired",  count: 2 },  // waited out the TTL twice
];
```

---

## 8. Code templates

### Minimal producer

```js
require("dotenv").config();
const amqp = require("amqplib");

const connection = await amqp.connect(process.env.RABBITMQ_URL);
const channel = await connection.createChannel();
connection.on("error", (e) => console.error(e.message));
channel.on("error", (e) => console.error(e.message));

await channel.assertExchange("notifications", "direct", { durable: true });
channel.publish("notifications", "email", Buffer.from(JSON.stringify({ to: "a@b.c" })), {
  persistent: true,
  contentType: "application/json",
});

await channel.close();
await connection.close();
```

### Minimal consumer

```js
await channel.assertExchange("notifications", "direct", { durable: true });
await channel.assertQueue("email_queue", { durable: true });
await channel.bindQueue("email_queue", "notifications", "email");
channel.prefetch(1);

await channel.consume("email_queue", (message) => {
  if (!message) return;
  try {
    const data = JSON.parse(message.content.toString());
    // ...work...
    channel.ack(message);
  } catch (err) {
    channel.nack(message, false, false);   // or true to retry
  }
});

process.on("SIGINT", async () => {
  await channel.close();
  await connection.close();
  process.exit(0);
});
```

### Hello world (default exchange, no routing)

```js
await channel.assertQueue("test_queue", { durable: true });
channel.sendToQueue("test_queue", Buffer.from("Hello"), { persistent: true });
await channel.consume("test_queue", (m) => { console.log(m.content.toString()); channel.ack(m); });
```

### Work queue (Level 1)

Many workers on the SAME queue + `channel.prefetch(1)` = fair sharing, scale by starting more workers.

```
producer --> (task_queue) --+--> worker-A (1 task at a time)
                            '--> worker-B (1 task at a time)
```

---

## 9. Retry + dead letter pattern

Retry with a delay, count the attempts, park what keeps failing (Level 5).

```
 producer --> [work.exchange] --job--> (jobs) ---------> worker
                    ^                    |  nack(requeue = false)
                    |                    v
                    |             [retry.exchange] --job--> (jobs.retry)  TTL 5s, NO consumers
                    |                                            |
                    +---------- TTL expires, dead-lettered ------+

 worker, retries used up:  publish to [dead.exchange] --job--> (jobs.dead), then ack
```

```js
await ch.assertQueue("jobs",       { durable: true, deadLetterExchange: "retry.exchange" });
await ch.assertQueue("jobs.retry", { durable: true, messageTtl: 5000, deadLetterExchange: "work.exchange" });
await ch.assertQueue("jobs.dead",  { durable: true });
```

```js
function getRetryCount(message) {
  const deaths = (message.properties.headers || {})["x-death"] || [];
  const e = deaths.find((d) => d.queue === "jobs" && d.reason === "rejected");
  return e ? Number(e.count) : 0;
}

// on failure:
if (retries < MAX_RETRIES) channel.nack(message, false, false);      // -> retry queue, wait, return
else { /* publish to dead.exchange, wait for confirm */ channel.ack(message); }
```

| Term | Meaning |
|---|---|
| `retries` | times a worker rejected the message (from `x-death`) |
| `attempt` | `retries + 1` |
| `MAX_RETRIES = 3` | 1 first try + 3 retries = **4 attempts** |

Rules: `requeue = true` retries instantly with no delay and no count. Park in the
DLQ first, ack second. Malformed JSON goes straight to the DLQ (retrying can never help).
Replay a DLQ with `channel.get` + republish **after fixing the cause**.

---

## 10. Production pieces

### Auto-reconnect (amqplib does NOT do it)

```
 start() --> CONNECTING --ok--> READY --connection closes--> wait backoff --> CONNECTING
                ^  fail (connect or setup)                          (1s, 2s, 4s ... max 30s + jitter)
                '------------- wait backoff <------------------------
```

Ideas: one connection + one channel per process; rerun setup (declare topology,
`consume`) after **every** reconnect; backoff with jitter; close the connection if
the channel dies; name the connection (`clientProperties.connection_name`).

### Quorum queues

```js
await ch.assertQueue("prod.jobs", {
  durable: true,                              // required
  deadLetterExchange: "prod.dead.exchange",
  arguments: { "x-queue-type": "quorum", "x-delivery-limit": 5 },
});
```

| | Classic | Quorum |
|---|---|---|
| Replication | none | across nodes (Raft) |
| Durability | optional | always |
| Poison protection | write it yourself | `x-delivery-limit` |
| Use for | temporary / loss acceptable | important data |

Type is fixed at creation. Real benefit needs a 3-node cluster. The delivery limit
redelivers immediately (use the Level 5 pattern for delayed retries).
`x-delivery-count` header = times returned.

### Graceful shutdown (what SIGTERM from a deploy needs)

```
SIGINT / SIGTERM --> channel.cancel(consumerTag)     stop NEW messages
                 --> wait until inFlight == 0        (with a timeout)
                 --> channel.close(); connection.close(); exit
```

### Prefetch

| Value | Effect |
|---|---|
| 1 | fair, slow |
| 10 to 50 | typical |
| unlimited | one consumer can hoard the queue |

### Security and ops

```bash
docker exec rabbit rabbitmqctl add_vhost app_vhost
docker exec rabbit rabbitmqctl add_user app_user 'StrongPassword'
docker exec rabbit rabbitmqctl set_permissions -p app_vhost app_user ".*" ".*" ".*"   # configure write read
docker exec rabbit rabbitmqctl set_user_tags app_user monitoring
```

URL: `amqps://app_user:pass@host:5671/app_vhost?heartbeat=30`

| Item | Do |
|---|---|
| Secrets | environment variables / secret manager, never git |
| TLS | `amqps://` |
| Heartbeats | `?heartbeat=30` |
| Dead letter queue | always have one, alert when not empty |
| Handlers | idempotent |
| Monitoring | ready, unacked, consumers, alarms (management API `/api/queues`, Prometheus on 15692) |

Alert on: `consumers = 0` with `ready > 0`; growing `ready`; high `unacked`; DLQ not empty; memory/disk alarm.

---

## 11. Rules to remember

1. Producers talk to **exchanges**, never to queues (`sendToQueue` just uses the default exchange).
2. A queue gets messages only through a **binding**. No binding = message dropped silently.
3. Producer and consumer must declare the **same exchange name and type**, and the **same queue settings**.
4. Queue and exchange settings **cannot be changed** after creation: delete and recreate (or use a new name).
5. Durable queue **and** persistent message, or the message does not survive a restart.
6. Ack **after** the work succeeds, and exactly **once** per message.
7. Use `prefetch` so workers get fair shares and don't hoard messages.
8. Delivery is **at-least-once**: make handlers idempotent (`messageId`).
9. A publisher confirm means "broker has it", not "consumer got it".
10. Use `mandatory` (or an alternate exchange) if an unroutable message matters.
11. `nack(requeue = true)` retries instantly and forever: always bound the retries.
12. Never retry a message that can never succeed (bad JSON): dead-letter it.
13. Attach `error` listeners on connection and channel, or Node crashes.
14. amqplib does not reconnect: rerun your setup after every reconnect.
15. Open one connection per app, not per message.
16. Anything that changed between runs but still "works" may be stale state: restart experiments by deleting the queue.

---

## 12. Errors and fixes

| Error | Cause | Fix |
|---|---|---|
| `406 PRECONDITION_FAILED inequivalent arg 'durable'` (or `x-message-ttl`, `x-queue-type`...) | Queue/exchange exists with different settings | Match the settings, or delete it (UI or `rabbitmqctl delete_queue name`), or use a new name |
| `406 PRECONDITION_FAILED unknown delivery tag` | Second `ack`/`nack` on the same message, or acking on a closed channel | Exactly one ack/nack per message |
| `404 NOT_FOUND no exchange 'x'` | Publishing to an exchange that was never declared | `assertExchange` first |
| `404 NOT_FOUND no queue 'x'` | `checkQueue`/consume on a missing queue | `assertQueue` first |
| `405 RESOURCE_LOCKED` | Exclusive queue used by another connection | Use a different queue or drop `exclusive` |
| `403 ACCESS_REFUSED` | Wrong credentials, vhost, or permissions | Check URL and `set_permissions` |
| `ECONNREFUSED` | Broker not running, wrong host/port | `docker ps`, check port 5672 |
| `Socket closed abruptly during opening handshake` | Broker still starting after a restart | Wait 10 to 20 s, retry |
| Crash: `Unhandled 'error' event` (ChannelModel) | Server error with no listener (often a 406) | Add `connection.on("error")` and `channel.on("error")` |
| `try/catch` didn't catch a 406 | Server errors arrive asynchronously as events | Use the error listeners |
| `IllegalOperationError: Channel closed` | Using a channel after it closed | Rebuild channel (reconnect logic) |
| `injected env (0)` | No `.env` in the current folder | Put `.env` where you run `node` |
| Message sent but appears nowhere | No matching binding, key typo, or wrong exchange name | Check UI: Exchanges > name > Bindings; use `mandatory` |
| Pattern `#` or `*` ignored in terminal | Shell treats `#` as a comment, `*` as a glob | Quote it: `"#"`, `"*.error"` |
| Queue vanished after restart | Not durable | `durable: true` on queue and exchange |
| Message vanished after restart | Not persistent | `persistent: true` |
| Restart experiment "didn't work" | Re-running your code recreated the queue | After `docker restart`, only look at the UI |
| Messages redelivered forever | Consumer never acks, or `nack(requeue = true)` loop | Ack on success; bound retries; DLQ |
| One worker hoards everything | No `prefetch` | `channel.prefetch(n)` |
| Channel closed after ~30 min on a long job | Consumer ack timeout | Ack earlier or raise the timeout |

---

## 13. Commands

```bash
# broker
docker run -d --name rabbit -p 5672:5672 -p 15672:15672 rabbitmq:3-management
docker restart rabbit
docker logs rabbit

# inspect
docker exec rabbit rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers
docker exec rabbit rabbitmqctl list_exchanges name type
docker exec rabbit rabbitmqctl list_bindings
docker exec rabbit rabbitmqctl list_connections
docker exec rabbit rabbitmqctl list_consumers

# clean up
docker exec rabbit rabbitmqctl delete_queue test_queue
docker exec rabbit rabbitmqctl purge_queue task_queue

# users / vhosts
docker exec rabbit rabbitmqctl add_vhost app_vhost
docker exec rabbit rabbitmqctl add_user app_user 'StrongPassword'
docker exec rabbit rabbitmqctl set_permissions -p app_vhost app_user ".*" ".*" ".*"
docker exec rabbit rabbitmqctl set_user_tags app_user monitoring

# prometheus metrics (port 15692)
docker exec rabbit rabbitmq-plugins enable rabbitmq_prometheus
```

Management UI tabs: **Overview**, **Connections**, **Channels**, **Exchanges** (click one to see Bindings and to Publish a test message), **Queues** (Get messages, Purge, Delete).

---

## 14. Choosing what to use

### Which exchange?

```
Need one fixed target per message?           -> direct   (key = target)
Everyone interested gets everything?         -> fanout   (broadcast)
Subscribers want slices of a key hierarchy?  -> topic    (order.*.created)
Just one worker pool, no routing?            -> default exchange + sendToQueue
```

### Which pattern?

| Need | Use |
|---|---|
| Spread jobs over workers | work queue: many consumers on one queue + `prefetch` |
| Notify several services | fanout or topic, one queue per service |
| Never lose a message | durable + persistent + confirms + `mandatory` |
| Survive duplicates | idempotent handler with `messageId` |
| Retry later | retry queue with TTL + DLX (Level 5) |
| Stop poison messages | retry cap + dead letter queue (or quorum `x-delivery-limit`) |
| Survive restarts of broker or network | reconnect logic + re-subscribe |
| Zero-loss deploys | graceful shutdown on SIGTERM |

### Which queue type?

| | Pick |
|---|---|
| Important data, production | quorum |
| Temporary, per-connection | classic + `exclusive` / `autoDelete` |
| Replayable log of events | streams (not covered) |

---

## 15. Not covered (look up when a project needs it)

| Topic | What it is |
|---|---|
| RPC (request/reply) | `replyTo` + `correlationId`, a reply queue per client |
| Priority queues | `maxPriority` + message `priority` |
| Per-message TTL | `expiration` publish option |
| Headers exchange | routing on message headers |
| Alternate exchange | server-side catch-all for unroutable messages |
| Streams | append-only log that consumers can replay |
| Clustering, federation, shovel | running across nodes or sites |
| Outbox pattern | save the message in your database first, publish from there (stops loss while the broker is down) |