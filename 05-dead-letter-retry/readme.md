# Level 5: Retry with delay + Dead Letter Queue

Goal: when a job fails, **retry it later (with a wait), count the retries, and
after the last retry park it somewhere safe instead of losing it.**

Legend used in every diagram:

```
[name]   = exchange (a router, stores nothing)
(name)   = queue    (stores messages)
-->      = a message moving
```

## Run order

```bash
node worker.js      # terminal 1 (creates the topology, then waits)
node producer.js    # terminal 2 (sends 4 jobs)
node dlq-replay.js  # later, to move parked jobs back to the main queue
```

## The files

| File | Role | Runs |
|---|---|---|
| `topology.js` | Declares all exchanges, queues and bindings in ONE place | imported by the others, never run alone |
| `producer.js` | Sends 4 test jobs | once, then exits |
| `worker.js` | Processes jobs, retries failures, parks the hopeless ones | keeps running |
| `dlq-replay.js` | Moves messages from `jobs.dead` back to the main queue | once, then exits |

---

## The big picture

```
 producer.js                              worker.js
     |                                       ^   |
     | publish, key "job"                    |   |  success ......... ack (done)
     v                                       |   |  failure, retries left:
 [work.exchange] --job--> (jobs) ------------+   |       nack(requeue = false)
        ^                    |                   |  failure, no retries left:
        |                    | message dies      |       publish to dead.exchange, then ack
        |                    | (rejected)        |
        |                    v                   v
        |            [retry.exchange]      [dead.exchange]
        |                    |                   |
        |                    | --job-->          | --job-->
        |                    v                   v
        |             (jobs.retry)           (jobs.dead)
        |             TTL 5s, NO consumer    parking lot, humans look here
        |                    |
        +--------------------+
          TTL expires -> message dies -> dead-lettered back to work.exchange
```

Two ideas make this work:

1. **Dead-lettering**: a queue can name a *dead letter exchange* (DLX). When a
   message dies in that queue, RabbitMQ re-publishes it to the DLX instead of
   dropping it. A message dies when it is rejected (`nack`/`reject` with
   `requeue = false`), when its TTL expires, or when the queue is full.
2. **TTL as a timer**: `jobs.retry` has nobody reading it and a 5 second TTL,
   so every message waits 5 seconds and then dies, which sends it back.

---

## File 1: `topology.js`

**Job:** declare the structure once, so every program creates it identically.
(If two programs declared the same queue with different options you would get
`406 PRECONDITION_FAILED`.)

```
setupTopology(channel)
        |
        v
 1. assertExchange x3 (all "direct", durable)
        work.exchange   retry.exchange   dead.exchange
        |
        v
 2. assertQueue "jobs"
        durable
        deadLetterExchange = retry.exchange      <- where rejected jobs go
        |
        v
 3. assertQueue "jobs.retry"
        durable
        messageTtl         = 5000 ms             <- the wait
        deadLetterExchange = work.exchange       <- where they return after the wait
        |
        v
 4. assertQueue "jobs.dead"
        durable                                  <- plain parking lot
        |
        v
 5. bindQueue x3 (all with routing key "job")
        jobs        <- work.exchange
        jobs.retry  <- retry.exchange
        jobs.dead   <- dead.exchange
```

| Queue | Consumers | Special options | Purpose |
|---|---|---|---|
| `jobs` | worker | `deadLetterExchange: retry.exchange` | Normal work |
| `jobs.retry` | **none** | `messageTtl: 5000`, `deadLetterExchange: work.exchange` | Waiting room |
| `jobs.dead` | none (humans) | none | Final parking lot |

Constants exported: `RETRY_DELAY_MS = 5000`, `MAX_RETRIES = 3`.

**Remember:** queue options cannot be changed after creation. To change the
delay, delete `jobs.retry` first
(`docker exec rabbit rabbitmqctl delete_queue jobs.retry`).

---

## File 2: `producer.js`

**Job:** send 4 jobs to `work.exchange` with routing key `job`.

```
node producer.js
      |
      v
connect -> createConfirmChannel -> setupTopology()
      |
      v
for each of the 4 jobs:
      publish(work.exchange, "job", JSON, { persistent, mandatory, messageId })
      |
      v
waitForConfirms()  ("all jobs confirmed")
      |
      v
close channel + connection -> exit
```

The jobs (the `failTimes` field is only a test switch the worker reads):

| Job | failTimes | Expected result |
|---|---|---|
| Job 1 | 0 | succeeds on attempt 1 |
| Job 2 | 2 | fails twice, succeeds on attempt 3 |
| Job 3 | 0 | succeeds on attempt 1 |
| Job 4 | 99 | never succeeds, ends in `jobs.dead` |

Ideas reused from earlier levels: confirm channel and `mandatory` (Level 4),
`persistent` (Level 0), `messageId` (idempotency, Level 4).

---

## File 3: `worker.js`

**Job:** process each job; on failure decide *retry later* or *give up*.

### Helper functions

| Function | What it does |
|---|---|
| `getRetryCount(message)` | Reads the `x-death` header and returns how many times a worker has rejected this message (0 if never) |
| `publishConfirmed(...)` | `publish()` wrapped in a promise that resolves when the broker confirms |
| `parkInDeadQueue(...)` | Publishes the message to `dead.exchange`, waits for the confirm, **then** acks the original (if the publish fails it requeues the original) |

### What `x-death` is

Every time RabbitMQ dead-letters a message it records it in a header:

```
message.properties.headers["x-death"] = [
  { queue: "jobs",       reason: "rejected", count: 2 },   <- worker nacked it 2 times
  { queue: "jobs.retry", reason: "expired",  count: 2 },   <- waited out the TTL 2 times
]
```

`getRetryCount` looks for the entry with `queue: "jobs"` and
`reason: "rejected"`. No entry means the message has never failed.

### Per-message flow

```
message arrives in "jobs"
        |
        v
retries = getRetryCount(message)       attempt = retries + 1
        |
        v
JSON.parse(content) fails?
   |YES                                   |NO
   v                                      v
parkInDeadQueue("malformed")        log "started ... attempt N"
return (never retried: it can               |
never succeed)                              v
                                      do the work (sleep 500ms)
                                            |
                          +-----------------+------------------+
                          | success                            | throws an error
                          v                                    v
                    log "finished"                  retries < MAX_RETRIES ?
                    ack(message)                      |YES               |NO
                    (deleted)                         v                  v
                                         nack(message, false, false)   parkInDeadQueue(error)
                                         -> dies in "jobs"             -> publish to dead.exchange
                                         -> retry.exchange             -> then ack
                                         -> jobs.retry, waits 5s
                                         -> back in "jobs"
```

### Why `nack(message, false, false)`

```
channel.nack(message, allUpTo, requeue)
                        false    false
```

- `allUpTo = false`: only this message.
- `requeue = false`: do **not** put it straight back. It dies, which triggers
  the dead letter route (and the 5 second wait).

If `requeue` were `true` the job would return instantly, with no delay and no
`x-death` count.

### Why park first, ack second

```
parkInDeadQueue:   publish to dead queue  ->  wait for confirm  ->  ack original
```

If we acked first and crashed, the job would vanish. This order can at worst
park a job twice, never lose it.

---

## File 4: `dlq-replay.js`

**Job:** a one-off script that empties `jobs.dead` back into the main flow.
Run it **after you have fixed the bug** that made the jobs fail.

```
node dlq-replay.js
      |
      v
connect -> createChannel -> setupTopology()
      |
      v
loop:
   message = channel.get("jobs.dead")     <- pull ONE message on demand
        |
        |-- false (queue empty) --> stop
        |
        v
   publish(work.exchange, "job", same content, same messageId)
   ack(message)                           <- removed from jobs.dead
   moved++
      |
      v
log "Replayed N message(s)" -> close -> exit
```

`channel.get` vs `channel.consume`:

| | `consume` | `get` |
|---|---|---|
| Style | subscription, RabbitMQ pushes messages | you ask for one message |
| Use | long-running workers | scripts that run once |
| Empty queue | waits | returns `false` |

The replayed message is a **new publish**, so it has no `x-death` header and
its retry count starts again at 0. (Same `messageId` is kept for idempotency.)

---

## Follow one message: Job 4 (the one that never succeeds)

| Step | Where it is | `retries` (x-death count) | What happens |
|---|---|---|---|
| 1 | `jobs` | 0 | Worker starts **attempt 1**, fails, `nack(requeue=false)` |
| 2 | `jobs.retry` | 1 | Waits 5s, TTL expires |
| 3 | `jobs` | 1 | Worker starts **attempt 2**, fails, nack |
| 4 | `jobs.retry` | 2 | Waits 5s |
| 5 | `jobs` | 2 | Worker starts **attempt 3**, fails, nack |
| 6 | `jobs.retry` | 3 | Waits 5s |
| 7 | `jobs` | 3 | Worker starts **attempt 4**, fails. `3 < 3` is false, so it gives up |
| 8 | `jobs.dead` | 3 | Published to `dead.exchange`, original acked. Stays until a human acts |

## Follow Job 2 (fails twice, then works)

```
attempt 1 (retries 0): 0 < 2  -> fails -> nack -> wait 5s
attempt 2 (retries 1): 1 < 2  -> fails -> nack -> wait 5s
attempt 3 (retries 2): 2 < 2  -> false -> success -> ack -> done
```

## attempt vs retries

| Term | Meaning | Job 4 sees |
|---|---|---|
| `retries` | Times a worker has rejected the message (from `x-death`) | 0, 1, 2, 3 |
| `attempt` | `retries + 1`, which try this is | 1, 2, 3, 4 |
| `MAX_RETRIES` | Retries allowed after the first attempt | 3 |

`MAX_RETRIES = 3` means 1 first try plus 3 retries = **4 attempts**. That is why
there is never a line saying "retry 4 of 3".

---

## What is new in this level

| Item | Where | Meaning |
|---|---|---|
| `deadLetterExchange` (assertQueue option) | `topology.js` | Where messages go when they die in this queue |
| `messageTtl` (assertQueue option) | `topology.js` | How long a message may wait before it dies (ms) |
| `x-death` header | `worker.js` | RabbitMQ's record of every dead-lettering |
| `nack(msg, false, false)` as a retry trigger | `worker.js` | Dies on purpose so it takes the dead letter route |
| `channel.get(queue)` | `dlq-replay.js` | Pull one message on demand |

## Experiments

1. Run the worker, then the producer. Compare with the expected output at the
   bottom of `worker.js`.
2. UI -> Queues -> `jobs.dead` -> **Get messages**. Read the headers
   `failure-reason` and `retries-used`.
3. Watch `jobs.retry` in the UI while the worker runs: its **Ready** count rises
   and then drops to 0 as each TTL expires.
4. `node dlq-replay.js`: Job 4 returns, goes through all 4 attempts again, and
   ends in `jobs.dead` again (the cause was never fixed).
5. UI -> Exchanges -> `work.exchange` -> **Publish message**, routing key `job`,
   payload `hello`. The worker parks it in `jobs.dead` immediately, with no
   retries, because a malformed message can never succeed.
6. Stop the worker while a job waits in `jobs.retry`, then start it again. The
   job is still there (durable queue + persistent message) and returns when its
   TTL expires.

## Common errors

| Error | Cause | Fix |
|---|---|---|
| `406 PRECONDITION_FAILED inequivalent arg 'x-message-ttl'` | You changed `RETRY_DELAY_MS` but `jobs.retry` already exists | Delete `jobs.retry`, run again |
| Failed job comes back instantly, never waits | `nack` used `requeue = true` | Use `requeue = false` |
| Retries never stop | Nothing limits them (no `x-death` check) | Keep the `retries < MAX_RETRIES` check |
| Job vanishes after the last retry | `nack(..., false, false)` with no DLX on the queue | Park it in the dead queue instead |