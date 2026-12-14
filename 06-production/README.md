# Level 6: Production setup

Goal: take everything from Levels 0 to 5 and make it **survive the real
world**: broker restarts, network drops, deploys, poison messages, and
someone needing to know what is going on.

Legend:

```
[name]   = exchange        (name)   = queue        -->  = message moving
```

## Setup and run order

```bash
npm i amqplib dotenv
cp .env.example .env          # the .env file MUST be in this folder
node consumer.js              # terminal 1
node publisher.js             # terminal 2
node monitor.js --watch       # terminal 3
```

(If you see `injected env (0)` dotenv did not find a `.env` here. The code then
falls back to `amqp://guest:guest@localhost:5672` and prints a warning. In
production a missing URL should be a hard error.)

## Demo vs production

| Concern | Demo (Levels 0-5) | Production (this level) |
|---|---|---|
| Connection | opened once, dies for good if the broker restarts | auto-reconnect with backoff + jitter |
| After a reconnect | nothing resubscribes | `onReady` re-declares topology and consumes again |
| Queue type | classic | **quorum** (replicated, delivery limit) |
| Poison messages | hand-written retry counting | `x-delivery-limit` + dead letter queue |
| Shutdown | `Ctrl+C` closes channel | drain in-flight work, then close (SIGTERM-safe) |
| Dead connections | not noticed | heartbeats in the URL |
| Who can connect | `guest` | dedicated user + virtual host + permissions |
| Visibility | look at the UI | monitor script, alerts, metrics |

## The files

| File | Role |
|---|---|
| `rabbit-client.js` | Resilient connection manager (reconnect, setup hook, confirm publish, stop) |
| `topology.js` | Exchanges and **quorum** queues, with delivery limit and dead letter queue |
| `publisher.js` | Long-running publisher: one job per second, confirmed, graceful shutdown |
| `consumer.js` | Long-running consumer: prefetch, ack/nack, graceful shutdown |
| `monitor.js` | Reads the management HTTP API and raises alerts |
| `.env.example` | Settings template (copy to `.env`, never commit `.env`) |

## The big picture

```
 publisher.js                                          consumer.js
 (RabbitClient, confirm channel)                       (RabbitClient)
       |                                                   ^   |
       | publish key "job" + confirm                       |   | ack (done)
       v                                                   |   | nack requeue=true (failed)
 [prod.exchange] --job--> (prod.jobs)  quorum queue -------+   | nack requeue=false (bad JSON)
                          x-delivery-limit = 5                 |
                               |                               |
                               | returned more than 5 times    |
                               | or rejected without requeue <-+
                               v
                     [prod.dead.exchange] --job--> (prod.jobs.dead)
                                                        ^
                                                        |
                                        monitor.js alerts when it is not empty
```

---

## `rabbit-client.js`: the reconnect loop

amqplib does **not** reconnect. This class wraps it.

```
 start()
   |
   v
 +--------------+   connect OK + all onReady handlers OK   +-------+
 |  CONNECTING  | --------------------------------------> | READY |
 +--------------+                                          +-------+
   ^   |                                                       |
   |   | failed (broker down, bad credentials,                 | connection 'close'
   |   | setup threw an error)                                 | (broker restart, network drop,
   |   v                                                       |  channel error, heartbeat timeout)
 wait: backoff 1s, 2s, 4s, 8s ... max 30s (+ jitter) <---------+
```

Key ideas:

| Idea | Why |
|---|---|
| One connection + one channel per client | Opening connections is expensive; never open one per message |
| `onReady(handler)` | A new connection has **no** queues bound and **no** consumers, so setup must rerun after every reconnect |
| Exponential backoff | Don't hammer a broker that is struggling |
| Jitter (randomness) | 100 services must not all retry at the same instant |
| A channel error closes the connection too | Avoids a "zombie" connection whose channel is dead |
| `connection_name` | Shows your service name in the management UI |
| `publish()` waits for the confirm | Level 4 reliability, as a promise |
| `stop()` | Clean close; also stops the reconnect loop |

---

## `topology.js`: quorum queues

```
assertQueue("prod.jobs", {
   durable: true,                          <- required for quorum
   deadLetterExchange: "prod.dead.exchange",
   arguments: {
      "x-queue-type": "quorum",            <- the important one
      "x-delivery-limit": 5                <- poison message protection
   }
})
```

| | Classic queue | Quorum queue |
|---|---|---|
| Replication | none (one node) | across nodes (Raft), survives a node loss |
| Durability | optional | always |
| Poison message limit | write it yourself | `x-delivery-limit` |
| Best for | temporary or very high throughput, loss acceptable | important data (default choice in production) |

Rules:

- The type is chosen when the queue is **created**. To switch, delete the queue
  and create a new one (messages in it are lost unless you drain it first).
- Real benefit needs a cluster of **3 nodes**. On your single Docker node it
  works, but with one replica.
- `x-delivery-limit` counts how many times a message was **returned** to the
  queue (`nack` with requeue, or a consumer dying). Past the limit it is
  dead-lettered. It redelivers immediately, so for **delayed** retries use the
  Level 5 retry-queue pattern.

---

## `publisher.js`: flow

```
node publisher.js
      |
      v
RabbitClient (confirm: true) -> onReady: setupTopology -> start()
      |
      v
every 1s:
   job = { seq, poison: seq % 7 === 0, sentAt }
   client.publish(prod.exchange, "job", ..., { messageId })
        |-- confirmed -> log "confirmed job N"
        '-- failed    -> log "NOT delivered" (broker down / nack)
      |
Ctrl+C / SIGTERM
      |
      v
clearInterval -> wait up to 5s for pending confirms -> client.stop() -> exit
```

While the broker is down the publisher **fails fast** and does not retry. If
those messages matter, save them in your database first and publish from
there (the **outbox pattern**).

---

## `consumer.js`: flow

### Startup and reconnect

```
client.start()
      |
      v
onReady(channel):                     <- runs on first connect AND every reconnect
   setupTopology(channel)
   channel.prefetch(5)
   channel.consume("prod.jobs", handler)    <- re-subscribes after a reconnect
```

### Per message

```
message arrives
      |
      v
message == null ? --YES--> broker cancelled us -> forceReconnect()
      | NO
      v
inFlight++        attempt = x-delivery-count + 1
      |
      v
JSON.parse fails? --YES--> nack(requeue = false) -> dead letter queue (never retry bad JSON)
      | NO
      v
doWork(job)
   |-- success --> ack
   '-- throws  --> nack(requeue = true)
                        |
                        v
                 quorum queue counts the return
                 returned more than 5 times? --> dead-lettered to prod.jobs.dead
      |
      v
inFlight--       (ack/nack wrapped in safely(): if the channel died meanwhile,
                  the broker already requeued the message, just log it)
```

### Graceful shutdown (what a deploy sends as SIGTERM)

```
SIGINT / SIGTERM
      |
      v
1. channel.cancel(consumerTag)     stop receiving NEW messages
      |
      v
2. wait until inFlight == 0        (max 10s, then give up)
      |
      v
3. client.stop()                   close channel + connection
      |
      v
exit 0
```

Without this, every deploy kills messages mid-work. They are redelivered, but
the work is wasted and a non-idempotent handler can run twice.

### Prefetch (`PREFETCH = 5`)

| Value | Effect |
|---|---|
| 1 | Fair but slow (one message per consumer at a time) |
| 10-50 | Typical: good throughput, still fair |
| unlimited | One consumer can hoard the whole queue in memory |

---

## `monitor.js`: what to watch

Reads `GET /api/overview`, `/api/queues/{vhost}` and `/api/health/checks/alarms`.

| Number | Meaning | Alert when |
|---|---|---|
| `ready` | waiting for a consumer | grows and never shrinks (consumers too slow) |
| `unacked` | delivered, not yet acked | stays high (consumers stuck) |
| `consumers` | connected consumers | 0 while `ready` > 0 (nobody is working) |
| dead letter queue `ready` | failed messages | greater than 0 (a human must look) |
| alarms | memory/disk watermark hit | any alarm (RabbitMQ blocks publishers) |

For real systems, scrape the built-in Prometheus endpoint (port 15692, enable
with `rabbitmq-plugins enable rabbitmq_prometheus`) into Grafana and alert there.

---

## Production checklist

### 1. Dedicated user and virtual host

A **virtual host** is an isolated namespace (its own exchanges, queues,
permissions). Never run apps as `guest`.

```bash
docker exec rabbit rabbitmqctl add_vhost app_vhost
docker exec rabbit rabbitmqctl add_user app_user 'StrongPassword'
docker exec rabbit rabbitmqctl set_permissions -p app_vhost app_user ".*" ".*" ".*"
#                                                   configure write read (regex)
docker exec rabbit rabbitmqctl set_user_tags app_user monitoring   # lets monitor.js read the API
```

Then use `amqp://app_user:StrongPassword@localhost:5672/app_vhost?heartbeat=30`
and set `RABBITMQ_VHOST=app_vhost` for `monitor.js`. Tighten the permission
regexes per service (for example `"^prod\\..*"`) so a service can only touch
its own resources.

### 2. Everything else

| Item | What to do |
|---|---|
| Secrets | URL and passwords in environment variables or a secret manager, never in git |
| TLS | Use `amqps://` (port 5671) over any untrusted network |
| Heartbeats | `?heartbeat=30` in the URL so dead connections are noticed |
| Connection names | Set (done here) so the Connections tab is readable |
| Cluster | 3 nodes for quorum queues, clients list all nodes or use a load balancer |
| Queue type | Quorum for important data |
| Dead letter queue | Always have one, always alert on it |
| Handlers | Idempotent (Level 4): duplicates will happen |
| Prefetch | 10-50, tuned to handler latency |
| Shutdown | Handle SIGTERM (containers, Kubernetes, PM2) |
| Limits | Consider `x-max-length` or message TTL so a dead consumer cannot fill the disk |
| Monitoring | Queue depth, consumers, unacked, alarms, dead letter queue |
| Consumer ack timeout | RabbitMQ closes the channel if a message stays unacked for 30 min (default). Long jobs: ack early or raise it |

---

## Experiments

1. **Normal run.** Start consumer, publisher and `monitor.js --watch`. You see
   jobs confirmed and done. Every 7th job is poison.
2. **Poison message.** Watch job 7: it fails, is requeued, fails again with a
   higher `attempt`, and after the delivery limit it lands in `prod.jobs.dead`.
   The monitor prints the dead letter alert.
3. **Broker outage.** `docker stop rabbit`. Both programs log the lost connection
   and retry with growing delays (1s, 2s, 4s ...). Then `docker start rabbit`.
   Both reconnect **by themselves**, the consumer subscribes again, and jobs
   flow. The publisher logged "NOT delivered" for jobs sent during the outage
   (this is the gap the outbox pattern closes).
4. **Graceful shutdown.** Press `Ctrl+C` on the consumer while it is working.
   It prints how many jobs it is finishing, completes them, then stops cleanly.
5. **Hard kill.** `kill -9` the consumer. In-flight messages return to the queue
   and are redelivered to the next consumer. Look for `attempt 2`.
6. **Consumer cancelled.** Delete `prod.jobs` in the management UI while the
   consumer runs. It receives the cancel, reconnects, and recreates the queue.
7. **No consumers alert.** Stop the consumer and keep the publisher running.
   `ready` grows and the monitor prints "has waiting messages but NO consumers".

## Common errors

| Error | Cause | Fix |
|---|---|---|
| `406 PRECONDITION_FAILED ... x-queue-type` | `prod.jobs` already exists with another type or arguments | Delete the queue, run again |
| `ACCESS_REFUSED` | Wrong user, password or vhost, or missing permissions | Check the URL and `set_permissions` |
| `monitor.js` returns 401 or 403 | User lacks the `monitoring` or `management` tag | `rabbitmqctl set_user_tags` |
| `injected env (0)` | `.env` not in this folder | Copy `.env.example` to `.env` here |
| Connection dies after about a minute idle | No heartbeat through a proxy or load balancer | Add `?heartbeat=30` |