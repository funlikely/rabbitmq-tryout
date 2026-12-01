# 🐇 RabbitMQ Tryout

A hands-on web playground for learning RabbitMQ, from "what is a queue?" to dead-lettering, quorum
queues and RPC. You can publish messages, watch them land in queues, peek at them without consuming them,
start and stop consumers, make them fail on purpose, and see every step in a live event log.

![stack](https://img.shields.io/badge/RabbitMQ-4.x-ff6600) ![node](https://img.shields.io/badge/Node.js-20%2B-339933)

```
┌──────────────── browser: http://localhost:3000 ────────────────┐
│  Scenarios · Publish · Declare · Consumers · Queues · Live log │
└───────────────────────────────┬────────────────────────────────┘
                                │ HTTP + Server-Sent Events
┌───────────────────────────────▼────────────────────────────────┐
│  Tryout server (Node.js, Express)                              │
│   • amqplib  ──── AMQP 0-9-1 :5672 ──►  declare/publish/consume│
│   • fetch    ──── HTTP API   :15672 ──► observe/peek           │
└───────────────────────────────┬────────────────────────────────┘
                                │
┌───────────────────────────────▼────────────────────────────────┐
│  RabbitMQ 4.x + management plugin (Docker)                     │
│  Management UI: http://localhost:15672  (guest / guest)        │
└────────────────────────────────────────────────────────────────┘
```

---

## Contents

1. [Quick start](#1-quick-start)
2. [RabbitMQ in five minutes](#2-rabbitmq-in-five-minutes)
3. [A tour of the UI](#3-a-tour-of-the-ui)
4. [Guided labs](#4-guided-labs) (12 hands-on exercises)
5. [Driving it from the command line (curl)](#5-driving-it-from-the-command-line-curl)
6. [Inspecting RabbitMQ directly (`rabbitmqctl`, the HTTP API)](#6-inspecting-rabbitmq-directly)
7. [Minimal code examples](#7-minimal-code-examples)
8. [API reference](#8-api-reference)
9. [Running without Docker / configuration](#9-running-without-docker--configuration)
10. [Troubleshooting](#10-troubleshooting)
11. [Where to go next](#11-where-to-go-next)

---

## 1. Quick start

You need **Docker** with Docker Compose.

```bash
git clone git@github.com:funlikely/rabbitmq-tryout.git
cd rabbitmq-tryout
docker compose up -d --build
```

Then open:

| What | URL | Login |
|---|---|---|
| **Tryout UI** (this app) | http://localhost:3000 | none |
| RabbitMQ Management UI | http://localhost:15672 | `guest` / `guest` |

Useful lifecycle commands:

```bash
docker compose ps                 # are both containers up? (rabbitmq should say "healthy")
docker compose logs -f app        # follow the web app's logs
docker compose logs -f rabbitmq   # follow the broker's logs
docker compose restart app        # restart just the web app
docker compose down               # stop everything (queues/messages are kept in a volume)
docker compose down -v            # stop AND wipe all RabbitMQ data
```

> **First 60 seconds:** open http://localhost:3000, click **Set up** on *1. Hello World*, click
> **▶ Send "Hello World!"** a few times, watch *Ready* climb in the Queues table, then click
> **Peek**. You have just used a message broker. 🎉

---

## 2. RabbitMQ in five minutes

RabbitMQ is a **message broker**. Programs hand it messages, and it stores and routes them until
other programs are ready to process them. The sender and the receiver never talk to each other
directly, which **decouples** them: either side can be slow, restarted, scaled out or offline.

```
 Producer ──publish──► Exchange ──(bindings)──► Queue ──deliver──► Consumer
                       "router"                 "mailbox"          ──ack──► (message deleted)
```

| Term | Meaning |
|---|---|
| **Producer / publisher** | Code that sends messages. |
| **Exchange** | The router. Producers *never* publish straight into a queue: they publish to an exchange, which decides which queue(s) get a copy. |
| **Queue** | An ordered buffer that stores messages until a consumer takes them. |
| **Binding** | A rule that links an exchange to a queue, often with a *binding key* (e.g. `error`, `kern.*`). |
| **Routing key** | A string the producer attaches to each message. The exchange compares it with the binding keys. |
| **Consumer** | Code that subscribes to a queue and receives messages pushed by the broker. |
| **Ack (acknowledgement)** | The consumer tells the broker "done, you can delete it". Until then the message is **unacked** and goes back to the queue if the consumer dies. |
| **Nack / reject** | The consumer tells the broker "this failed". The message is either **requeued** or **dead-lettered/dropped**. |
| **Prefetch (QoS)** | The maximum number of unacked messages the broker will push to one consumer at a time. |
| **Durable / persistent** | A *durable* queue survives a broker restart, and a *persistent* message is written to disk. You need both for a message to survive a restart. |
| **vhost** | A namespace for queues, exchanges and permissions. This app uses the default vhost `/`. |

### The four exchange types

| Type | Routes to… | Example binding → which routing keys match |
|---|---|---|
| **direct** | queues whose binding key **equals** the routing key | `error` → only `error` |
| **fanout** | **every** bound queue (routing key ignored) | (any) → everything |
| **topic** | queues whose binding **pattern** matches. `*` = exactly one word, `#` = zero or more words | `kern.*` → `kern.critical` ✓, `kern.disk.full` ✗<br>`#.full` → `kern.disk.full` ✓ |
| **headers** | queues whose binding *arguments* match message **headers** (`x-match: all` or `any`) | `{x-match: all, format: pdf}` → messages with header `format=pdf` |

**The default exchange** (`""`, an empty name) is a special direct exchange that every queue is automatically
bound to, with the queue's name as the key. That is why "publish to exchange `""` with routing key
`hello`" puts the message straight into queue `hello`.

### Message life cycle in a queue

```
           publish                deliver                 ack
 (nowhere) ──────► READY ───────────────► UNACKED ─────────────► deleted ✓
                     ▲                        │
                     └──── nack/reject ───────┤  (requeue = true, or consumer died)
                           requeue            │
                                              └── reject requeue=false / TTL expired / overflow
                                                  ──► dead-letter exchange (if configured) or dropped
```

The **Ready** and **Unacked** columns in the UI are these two states.

---

## 3. A tour of the UI

| Area | What it does |
|---|---|
| **Top bar** | Connection status, broker version, totals (ready, unacked, publish/s, deliver/s, ack/s), link to the Management UI, and **Reset sandbox** (stops consumers and deletes all queues and custom exchanges). |
| **Guided scenarios** | Twelve one-click setups. *Set up* declares the topology (and sometimes consumers). The **▶ Try** buttons publish a sample message. **Shift-click** a Try button to only *prefill* the Publish form, so you can tweak it first. Expand *What to do & observe* for the exercise. |
| **Publish** | Send 1–10,000 messages to any exchange with a routing key, priority, expiration (TTL), headers, and the persistent/mandatory flags. The body supports placeholders: `{{n}}` (1, 2, 3…), `{{ts}}` (timestamp), `{{uuid}}`, `{{rand}}` (0–99). Under the button you see what the broker said: confirmed, **returned** (unroutable) or **NACKed** (refused). |
| **Declare** | Create queues (classic/quorum, TTL, max-length, overflow, dead-lettering, priority, delivery limit, expiry), exchanges (all four types, alternate exchange) and bindings (including headers-exchange arguments and exchange-to-exchange). |
| **Start a consumer** | Runs a consumer inside the app. **Prefetch** sets how many unacked messages it may hold. **Work delay** is the simulated processing time. **Fail rate** is the chance (0–1) that a message fails. **On failure** is `reject + requeue`, `nack + requeue` or `reject, no requeue` (dead-letter). **Mode** is a normal worker or an RPC server. A message whose body contains the word **`poison`** always fails. |
| **RPC call** | Sends a request to an RPC server consumer and waits for the reply. |
| **Queues** | Live depth, consumers and rates per queue. Buttons: **Peek** (look without removing), **Get** (pull one and ack it), **Get+Reject** (pull one and reject it, which dead-letters it), **Send…**/**Consume…** (prefill forms), **Purge**, **✕** delete. |
| **Consumers** | Every consumer running in the app with counters (received, acked, requeued, dead-lettered, busy). Change **delay**, **fail rate** and **on-fail** live. |
| **Exchanges & bindings** | Each exchange with its bindings drawn as `→ key → queue`. Tick *show built-in* to see `amq.*` and the default exchange. |
| **Live event log** | Every publish, delivery, ack, nack, return and error, as it happens. Filter by type, pause or clear it. Hover a row for details. |

---

## 4. Guided labs

Each lab starts by clicking **Set up** on the matching scenario card. You can do everything in the UI,
but each lab also shows the equivalent **curl** commands so you can see the API. All curl examples
assume:

```bash
export T=http://localhost:3000/api
```

Run **Reset sandbox** (or `curl -X POST $T/reset`) whenever you want a clean slate.

---

### Lab 1: Hello World (queues and the default exchange)

**Goal:** publish, inspect and consume your first messages.

1. Click **Set up** on *1. Hello World*. A queue named `hello` appears.
2. Click **▶ Send "Hello World!"** three times. `hello` shows **Ready = 3**.
3. Click **Peek** on `hello`. You see the three messages, each with `exchange=""` and `routing_key=hello`.
   Close the dialog. *Ready* is still 3, because peeking requeues them. They are now flagged **redelivered**.
4. Click **Get**. One message is pulled and acked (removed). Ready drops to 2.
5. Click **Consume…** on `hello`, name the consumer `reader`, and click **Start consumer**. The queue
   drains, and the log shows a `DELIVER` and an `ACK` for each message.
6. Send more messages. They are consumed almost instantly because a consumer is attached.

```bash
curl -X POST $T/scenarios/hello-world
curl -X POST $T/publish -H 'content-type: application/json' \
     -d '{"exchange":"", "routingKey":"hello", "body":"Hello World!"}'
curl -X POST $T/publish -H 'content-type: application/json' \
     -d '{"routingKey":"hello", "body":"Hello #{{n}}", "count":5}'
curl -X POST $T/queues/hello/peek -H 'content-type: application/json' -d '{"count":10}'
curl -X POST $T/queues/hello/get  -H 'content-type: application/json' -d '{"mode":"ack"}'
curl -X POST $T/consumers -H 'content-type: application/json' \
     -d '{"queue":"hello", "name":"reader", "delayMs":200}'
```

💡 **Takeaway:** you published to the *default exchange*, which routed by queue name. Messages wait
in the queue until something consumes them.

---

### Lab 2: Work queue (competing consumers, acks and prefetch)

**Goal:** spread work across several workers safely.

1. **Set up** *2. Work Queue*. This creates queue `tasks` and starts **worker-A** and **worker-B**
   (prefetch 1, 1500 ms of "work" each).
2. Click **▶ Queue 10 tasks**. In the log, tasks alternate between worker-A and worker-B. Each
   message goes to **exactly one** worker.
3. Watch the queue: **Unacked = 2** (one per worker, because prefetch = 1) while **Ready** counts down.
4. **Crash test:** click **▶ Queue 10 tasks** again, then quickly click **Stop** on worker-A. Its
   in-progress message was never acked, so RabbitMQ re-delivers it to worker-B. Look for `[redelivered]`
   in the log. **No work is lost.**
5. **Fair dispatch:** start worker-A again (queue `tasks`, delay 1500). Change worker-B's
   **Delay ms** to `100` in the Consumers table. Queue 20 tasks. worker-B now gets most of them, because
   prefetch=1 means "only give me a new message when I've finished the last one".
6. **Prefetch experiment:** stop all consumers, queue 20 tasks, then start one consumer with
   **prefetch 10**. *Unacked* jumps to 10, because the broker pushes 10 messages to it at once. Start a
   second consumer: it only gets what is left in *Ready*.
7. **Auto-ack danger:** start a consumer with **auto-ack** ticked and delay 3000. Queue 10 tasks.
   *Ready* goes to 0 immediately and *Unacked* stays 0, because the broker considers them delivered
   and forgets them. Stop the consumer mid-way and the remaining messages are **lost**.

```bash
curl -X POST $T/scenarios/work-queue
curl -X POST $T/publish -H 'content-type: application/json' \
     -d '{"routingKey":"tasks", "body":"task {{n}}", "count":20}'
curl $T/consumers                                     # find worker ids
curl -X PATCH $T/consumers/2 -H 'content-type: application/json' -d '{"delayMs":100}'
curl -X DELETE $T/consumers/1                         # stop worker-A
curl -X POST $T/consumers -H 'content-type: application/json' \
     -d '{"queue":"tasks", "name":"greedy", "prefetch":10, "delayMs":2000}'
```

💡 **Takeaway:** use **manual acks** and a small **prefetch** for work queues. Messages a consumer
did not ack are redelivered when it goes away.

---

### Lab 3: Publish/subscribe (fanout)

**Goal:** deliver every message to several independent subscribers.

1. **Set up** *3. Publish/Subscribe*. This creates fanout exchange `logs`, bound to `logs.audit`
   and `logs.console`.
2. **▶ Broadcast 1 log line**. **Both** queues get a copy (Ready = 1 each).
3. In *Exchanges & bindings*, click **unbind** on the `logs.console` binding. Broadcast again. Only
   `logs.audit` grows.
4. Add a subscriber: declare a queue `logs.archive`, then bind `logs` → `logs.archive` in the
   **Binding** tab (leave the key empty). Broadcast again and three queues receive it.
5. Delete all bindings and publish. With **mandatory** ticked, the result says **returned
   (NO_ROUTE)**. Untick mandatory and the message silently vanishes. Unroutable messages are
   dropped unless you ask for them back.

```bash
curl -X POST $T/scenarios/pub-sub
curl -X POST $T/publish -H 'content-type: application/json' \
     -d '{"exchange":"logs", "body":"user 42 logged in"}'
curl -X POST $T/queues -H 'content-type: application/json' -d '{"name":"logs.archive"}'
curl -X POST $T/bindings -H 'content-type: application/json' \
     -d '{"exchange":"logs", "queue":"logs.archive"}'
curl -X DELETE $T/bindings -H 'content-type: application/json' \
     -d '{"exchange":"logs", "queue":"logs.console", "routingKey":""}'
```

💡 **Takeaway:** a *queue* is shared by competing consumers (Lab 2). To give every subscriber its own
copy, give each one **its own queue** bound to a fanout exchange.

---

### Lab 4: Routing (direct exchange)

1. **Set up** *4. Routing*. Exchange `direct_logs`: `errors-only` ← `error`, and
   `all-severities` ← `info`, `warning`, `error`.
2. **▶ key=error** reaches both queues. **▶ key=info** reaches only `all-severities`.
3. **▶ key=debug (unroutable)**. Nothing is bound with `debug`, so the publish result shows
   **↩ 1 returned (NO_ROUTE)** and the log has a `RETURN` event.
4. Fix it: bind `direct_logs` → `all-severities` with key `debug` and send it again.
5. **Alternate exchange:** declare a fanout exchange `unrouted` and a queue `unrouted.catchall`,
   and bind them. Then declare a direct exchange `strict_logs` with *Alternate exchange* = `unrouted`.
   Publish to `strict_logs` with any key: the message ends up in `unrouted.catchall` instead of being lost.

```bash
curl -X POST $T/scenarios/routing
for key in error warning info debug; do
  curl -s -X POST $T/publish -H 'content-type: application/json' \
       -d "{\"exchange\":\"direct_logs\", \"routingKey\":\"$key\", \"body\":\"a $key message\"}"; echo
done
# alternate exchange
curl -X POST $T/exchanges -H 'content-type: application/json' -d '{"name":"unrouted", "type":"fanout"}'
curl -X POST $T/queues    -H 'content-type: application/json' -d '{"name":"unrouted.catchall"}'
curl -X POST $T/bindings  -H 'content-type: application/json' -d '{"exchange":"unrouted", "queue":"unrouted.catchall"}'
curl -X POST $T/exchanges -H 'content-type: application/json' \
     -d '{"name":"strict_logs", "type":"direct", "alternateExchange":"unrouted"}'
curl -X POST $T/publish   -H 'content-type: application/json' \
     -d '{"exchange":"strict_logs", "routingKey":"whatever", "body":"saved by the AE"}'
```

---

### Lab 5: Topics (pattern routing)

1. **Set up** *5. Topics*. Exchange `topic_logs`: `kern-all` ← `kern.*`, `critical` ← `*.critical`,
   `everything` ← `#`.
2. Predict, then publish, and check the Ready counts:

   | Routing key | kern-all | critical | everything |
   |---|:-:|:-:|:-:|
   | `kern.critical` | ✓ | ✓ | ✓ |
   | `app.critical` | | ✓ | ✓ |
   | `kern.info` | ✓ | | ✓ |
   | `kern.disk.full` | | | ✓ |
   | `critical` | | | ✓ |

3. Add a binding `topic_logs` → `kern-all` with key `kern.#` and send `kern.disk.full` again.
   `#` matches *zero or more* words, so it now matches.

```bash
curl -X POST $T/scenarios/topics
for key in kern.critical app.critical kern.info kern.disk.full critical; do
  curl -s -X POST $T/publish -H 'content-type: application/json' \
       -d "{\"exchange\":\"topic_logs\", \"routingKey\":\"$key\", \"body\":\"$key\"}"; echo
done
curl -s $T/queues | python3 -m json.tool | grep -E '"name"|"ready"'
```

---

### Lab 6: Headers exchange

1. **Set up** *6. Headers exchange*. `pdf-reports` needs **all** of `format=pdf, type=report`.
   `zip-or-urgent` needs **any** of `format=zip, urgent=yes`.
2. Try the three buttons and note where each message lands. Then type your own headers in the
   Publish form, e.g. `{"format":"zip","type":"report"}`. That goes to `zip-or-urgent` only.

```bash
curl -X POST $T/scenarios/headers
curl -X POST $T/publish -H 'content-type: application/json' \
     -d '{"exchange":"reports", "body":"Q3", "headers":{"format":"pdf", "type":"report"}}'
curl -X POST $T/bindings -H 'content-type: application/json' \
     -d '{"exchange":"reports", "queue":"pdf-reports", "arguments":{"x-match":"any", "department":"finance"}}'
```

---

### Lab 7: Dead-letter exchanges (DLX)

**Goal:** keep failed messages instead of losing them.

1. **Set up** *7. Dead-letter exchange*. Queue `orders` has `x-dead-letter-exchange=dlx`. `dlx` is
   bound to `orders.dlq`. Consumer **order-processor** rejects failures *without requeue*.
2. **▶ 5 good orders**. All are acked.
3. **▶ 1 poison order**. The log shows `REJECT … → dead-lettered`, and `orders.dlq` has **Ready = 1**.
4. **Peek** `orders.dlq` and open *properties & headers*. The `x-death` header records the original
   queue, the `reason` (`rejected`), the time, and a `count`.
5. Set order-processor's **Fail rate** to `0.3` and queue 20 orders. About 30% end up in the DLQ.
6. Other ways to dead-letter: stop the consumer, publish one order, and click **Get+Reject** on
   `orders`. It moves to the DLQ too.
7. **Replay:** to "fix and retry" dead letters, start a consumer on `orders.dlq`, or Get them and
   republish them to `orders`.

```bash
curl -X POST $T/scenarios/dead-letter
curl -X POST $T/publish -H 'content-type: application/json' \
     -d '{"routingKey":"orders", "body":"{\"order\": 666, \"item\": \"poison\"}", "contentType":"application/json"}'
curl -s -X POST $T/queues/orders.dlq/peek | python3 -m json.tool | grep -A12 x-death
```

💡 Messages are dead-lettered when they are **rejected with requeue=false**, when they **expire**
(TTL), or when they are **dropped by a max-length** limit (with `drop-head` or `reject-publish-dlx`).

---

### Lab 8: TTL and delayed retry

1. **Set up** *8. TTL & delayed retry*. `retry.wait-5s` has a 5 s message TTL and dead-letters to
   queue `work` through the default exchange.
2. **▶ Delay 1 msg by 5 s**. Watch it sit in `retry.wait-5s`, then hop to `work` about 5 s later.
3. Peek `work`. `x-death.reason = expired`.
4. **▶ Expire in 3 s** publishes straight to `work` with a *per-message* `expiration` of 3000 ms.
   `work` has no DLX, so the message just disappears after 3 s.
5. Build a 3-stage retry ladder yourself: declare `retry.wait-1s`, `retry.wait-10s` and
   `retry.wait-30s` with different TTLs, all dead-lettering to `work`.

```bash
curl -X POST $T/scenarios/ttl-retry
curl -X POST $T/publish -H 'content-type: application/json' \
     -d '{"routingKey":"retry.wait-5s", "body":"retry me"}'
# A queue whose messages live 10 s and then go to "work":
curl -X POST $T/queues -H 'content-type: application/json' \
     -d '{"name":"retry.wait-10s", "messageTtl":10000, "deadLetterRoutingKey":"work"}'
# A queue that deletes ITSELF after 60 s without consumers:
curl -X POST $T/queues -H 'content-type: application/json' \
     -d '{"name":"temp.self-destruct", "expires":60000}'
```

> A dead-letter routing key with no dead-letter exchange means "use the default exchange", which
> sends it straight to the queue with that name.

---

### Lab 9: Max length and overflow (and publisher confirms)

1. **Set up** *9. Max length & overflow*.
2. **▶ 10 → drop-head**, then Peek `bounded.drop-head`. Only `msg 6…10` remain, because the oldest
   messages were dropped.
3. **▶ 10 → reject**. The publish result reads **✓ 5 confirmed · ✗ 5 NACKed**. The queue refused
   the extra messages and told the publisher through a **publisher confirm** NACK, so a real
   producer could slow down or retry.
4. Purge `bounded.reject` and publish again. Five fit.

```bash
curl -X POST $T/scenarios/max-length
curl -X POST $T/publish -H 'content-type: application/json' \
     -d '{"routingKey":"bounded.reject", "body":"msg {{n}}", "count":10}'
# → {"published":10,"confirmed":5,"nacked":5,...}
```

💡 **Publisher confirms** are how a producer learns that the broker took responsibility for a
message. Every publish in this app uses them. Look at `createConfirmChannel()` in
[`server/server.js`](server/server.js).

---

### Lab 10: Priority queue

1. **Set up** *10. Priority queue* (`x-max-priority = 10`, no consumer).
2. **▶ 3 × priority 1**, then **▶ 1 × priority 9**.
3. **Peek**. `URGENT job` is first even though it was published last.
4. Start a consumer on `priority-jobs` with delay 1000 and watch the delivery order in the log.

```bash
curl -X POST $T/scenarios/priority
curl -X POST $T/publish -H 'content-type: application/json' \
     -d '{"routingKey":"priority-jobs", "body":"low {{n}}", "count":3, "priority":1}'
curl -X POST $T/publish -H 'content-type: application/json' \
     -d '{"routingKey":"priority-jobs", "body":"URGENT", "priority":9}'
curl -s -X POST $T/queues/priority-jobs/peek | python3 -c \
     'import json,sys; print([m["payload"] for m in json.load(sys.stdin)])'
# → ['URGENT', 'low 1', 'low 2', 'low 3']
```

---

### Lab 11: Quorum queues and poison messages

**Quorum queues** are the modern, replicated, data-safe queue type (use them for anything
important in production). One handy feature is a **delivery limit**: a message that keeps failing is
eventually dead-lettered instead of looping forever.

1. **Set up** *11. Quorum queue & poison messages*. `payments` is a quorum queue with
   `x-delivery-limit = 3` and a DLX to `payments.dlq`. **payment-worker** *rejects with requeue*
   on failure.
2. **▶ 3 good payments**. All are acked.
3. **▶ poison payment**. The log shows the message delivered, rejected and requeued several times.
   After the limit, it lands in `payments.dlq`. Peek it: `x-death.reason = delivery_limit`.
4. **reject vs nack:** in the Consumers table, switch payment-worker's *On fail* to **nack+requeue**
   and send another poison payment. It now loops **forever**, because since RabbitMQ 4.3 `basic.nack`
   does not count toward the delivery limit and `basic.reject` does. Switch back to
   **reject+requeue** and it is dead-lettered after a few more failed deliveries.
5. Compare with a classic queue: declare `classic-loop`, start a consumer on it with *On failure =
   reject + requeue*, and send it `poison`. Classic queues have no delivery limit, so it loops until
   you stop the consumer (or purge).

```bash
curl -X POST $T/scenarios/quorum-poison
curl -X POST $T/publish -H 'content-type: application/json' \
     -d '{"routingKey":"payments", "body":"poison payment"}'
sleep 5
curl -s -X POST $T/queues/payments.dlq/peek | python3 -m json.tool | grep -E 'payload"|reason'
# declare your own quorum queue
curl -X POST $T/queues -H 'content-type: application/json' \
     -d '{"name":"q.important", "queueType":"quorum", "deliveryLimit":5}'
```

> Quorum queues are always durable. Since RabbitMQ 4.0 they have a default delivery limit of 20.

---

### Lab 12: RPC (request/reply)

1. **Set up** *12. RPC*. Queue `rpc_queue` and an RPC-mode consumer **fib-server**.
2. In **RPC call**, compute `fib(30)`. The log shows the request (with a `correlationId`), the server
   computing, and the reply.
3. Stop fib-server and call again. The request waits in `rpc_queue` and the client **times out**
   after 5 s. Start a new consumer on `rpc_queue` with *Mode = RPC server*. The stranded request is
   answered right away (its client is gone, so the reply is dropped).
4. Start two RPC servers with delay 2000 and fire several calls quickly. They are load-balanced.

```bash
curl -X POST $T/scenarios/rpc
curl -X POST $T/rpc -H 'content-type: application/json' -d '{"n":90}'
# → {"n":90,"result":"2880067194370816120","correlationId":"…","elapsedMs":212}
```

The client uses **Direct Reply-to** (`replyTo: amq.rabbitmq.reply-to`), so it does not need to
create a reply queue.

---

### Bonus experiments

- **Durability and persistence:** declare queue `keep`. Publish one message with *persistent*
  ticked and one with it unticked. Run `docker compose restart rabbitmq`, wait for the app to
  reconnect, and Peek. Only the persistent message survived. (Try unticking *durable* when
  declaring a queue: RabbitMQ 4.x refuses non-durable queues by default, and the app explains why.)
- **Exchange-to-exchange bindings:** bind exchange `logs` → exchange `topic_logs` (Binding tab,
  destination type = exchange) and see messages flow through two routing hops.
- **Load:** publish 10,000 messages to `tasks` and start 5 consumers with delay 0 and prefetch 50. Watch
  the rates in the top bar and in the Management UI's charts.
- **Look behind the curtain:** open the Management UI → *Connections*. You will see
  `rabbitmq-tryout-web` with one channel per consumer.

---

## 5. Driving it from the command line (curl)

Everything in the UI is a small JSON API, so you can script it. A complete session:

```bash
export T=http://localhost:3000/api
H='content-type: application/json'

curl -X POST $T/reset                                   # clean slate

# declare a topology
curl -X POST $T/exchanges -H "$H" -d '{"name":"shop", "type":"topic"}'
curl -X POST $T/queues    -H "$H" -d '{"name":"shop.orders", "queueType":"quorum"}'
curl -X POST $T/queues    -H "$H" -d '{"name":"shop.audit"}'
curl -X POST $T/bindings  -H "$H" -d '{"exchange":"shop", "queue":"shop.orders", "routingKey":"order.*"}'
curl -X POST $T/bindings  -H "$H" -d '{"exchange":"shop", "queue":"shop.audit",  "routingKey":"#"}'

# publish
curl -X POST $T/publish -H "$H" -d '{"exchange":"shop", "routingKey":"order.created", "body":{"id":1,"total":9.99}}'
curl -X POST $T/publish -H "$H" -d '{"exchange":"shop", "routingKey":"user.signup",  "body":"new user {{uuid}}", "count":3}'

# look
curl -s $T/queues   | python3 -m json.tool
curl -s $T/bindings | python3 -m json.tool
curl -s -X POST $T/queues/shop.audit/peek -H "$H" -d '{"count":5}' | python3 -m json.tool

# consume
curl -X POST $T/consumers -H "$H" -d '{"queue":"shop.orders", "name":"order-svc", "prefetch":5, "delayMs":250}'
curl -s $T/consumers | python3 -m json.tool

# follow the live event stream in your terminal (Ctrl+C to stop)
curl -N $T/events
```

---

## 6. Inspecting RabbitMQ directly

The app is only a client. You can always ask the broker itself.

### `rabbitmqctl` / `rabbitmq-diagnostics` (inside the container)

```bash
alias rmq='docker compose exec rabbitmq'

rmq rabbitmqctl list_queues name type messages_ready messages_unacknowledged consumers
rmq rabbitmqctl list_exchanges name type durable
rmq rabbitmqctl list_bindings source_name routing_key destination_name
rmq rabbitmqctl list_consumers queue_name consumer_tag prefetch_count ack_required
rmq rabbitmqctl list_connections name user state channels
rmq rabbitmqctl list_channels connection number prefetch_count messages_unacknowledged

rmq rabbitmqctl purge_queue hello
rmq rabbitmqctl delete_queue hello

rmq rabbitmq-diagnostics status              # versions, memory, file descriptors, listeners…
rmq rabbitmq-diagnostics check_running
rmq rabbitmq-diagnostics listeners           # which ports speak which protocol
rmq rabbitmq-diagnostics environment | head -50
rmq rabbitmq-plugins list                    # enabled plugins ([E*])
rmq rabbitmq-queues quorum_status payments   # Raft members of a quorum queue
```

### The Management HTTP API (what this app uses for observing)

```bash
M='http://localhost:15672/api'
A='-u guest:guest'

curl -s $A $M/overview | python3 -m json.tool | head -40
curl -s $A "$M/queues/%2F?columns=name,messages_ready,messages_unacknowledged,consumers" | python3 -m json.tool
curl -s $A $M/queues/%2F/hello | python3 -m json.tool          # one queue in detail (%2F is the "/" vhost)
curl -s $A $M/exchanges/%2F | python3 -m json.tool
curl -s $A $M/bindings/%2F  | python3 -m json.tool

# publish via HTTP (handy for testing, not for production traffic)
curl -s $A -H 'content-type: application/json' -X POST $M/exchanges/%2F/amq.default/publish \
     -d '{"properties":{}, "routing_key":"hello", "payload":"via HTTP", "payload_encoding":"string"}'

# peek 5 messages and requeue them
curl -s $A -H 'content-type: application/json' -X POST $M/queues/%2F/hello/get \
     -d '{"count":5, "ackmode":"ack_requeue_true", "encoding":"auto"}' | python3 -m json.tool

# declare a queue and a policy (policies apply settings to many queues by name pattern)
curl -s $A -H 'content-type: application/json' -X PUT $M/queues/%2F/http-made \
     -d '{"durable":true, "arguments":{"x-queue-type":"quorum"}}'
curl -s $A -H 'content-type: application/json' -X PUT $M/policies/%2F/ttl-for-temp \
     -d '{"pattern":"^temp\\.", "definition":{"message-ttl":60000}, "apply-to":"queues"}'

# export every definition (queues, exchanges, bindings, policies…) as JSON
curl -s $A $M/definitions | python3 -m json.tool > definitions.json
```

### `rabbitmqadmin`

`rabbitmqadmin` is the official CLI for the HTTP API. The v2 release is a standalone binary from
https://github.com/rabbitmq/rabbitmqadmin-ng/releases. Typical usage:

```bash
rabbitmqadmin list queues
rabbitmqadmin declare queue --name demo --durable true
rabbitmqadmin publish message --exchange amq.default --routing-key demo --payload "hi"
rabbitmqadmin get messages --queue demo --count 1
```

---

## 7. Minimal code examples

[`examples/send.js`](examples/send.js) and [`examples/receive.js`](examples/receive.js) are tiny
standalone amqplib programs, about 30 lines each, so you can see the code that real applications
use. Run them from your machine (with the broker started via Docker):

```bash
npm install                                         # once

# terminal 1: a worker that takes 2 s per message
node examples/receive.js tasks 2000

# terminal 2: another worker
node examples/receive.js tasks 2000

# terminal 3: send work
node examples/send.js tasks "do the dishes"
for i in $(seq 1 6); do node examples/send.js tasks "job $i"; done

# publish to an exchange with a routing key (set up the Topics scenario first)
node examples/send.js topic_logs "kernel panic" kern.critical
```

Watch the Tryout UI while you do this. The queues table and Management UI show your scripts as
extra consumers and connections.

The core of the API, condensed:

```js
import amqp from 'amqplib';
const conn = await amqp.connect('amqp://guest:guest@localhost:5672');
const ch   = await conn.createChannel();

await ch.assertExchange('shop', 'topic', { durable: true });
await ch.assertQueue('shop.orders', { durable: true, arguments: { 'x-queue-type': 'quorum' } });
await ch.bindQueue('shop.orders', 'shop', 'order.*');

ch.publish('shop', 'order.created', Buffer.from('{"id":1}'), { persistent: true });

await ch.prefetch(10);
await ch.consume('shop.orders', (msg) => {
  try   { handle(msg.content.toString()); ch.ack(msg); }
  catch { ch.reject(msg, false); }               // → dead-letter exchange, if configured
});
```

---

## 8. API reference

Base URL `http://localhost:3000/api`. Request and response bodies are JSON. Errors come back as `{"error": "…"}`
(AMQP errors such as `404 NOT_FOUND` or `406 PRECONDITION_FAILED` map to HTTP 404 or 400).

| Method & path | Body / notes |
|---|---|
| `GET /status` | Connection state and URLs. |
| `GET /state` | Everything the UI polls: overview, queues, exchanges, bindings, consumers. |
| `GET /overview` | Broker version, message totals, rates. |
| `GET /queues` · `/exchanges` · `/bindings` | Lists (from the management API). |
| `POST /queues` | `{name, durable, autoDelete, queueType: "classic"\|"quorum", messageTtl, expires, maxLength, overflow: "drop-head"\|"reject-publish"\|"reject-publish-dlx", deadLetterExchange, deadLetterRoutingKey, maxPriority, deliveryLimit, arguments: {…raw x-args}}` |
| `DELETE /queues/:name` | Deletes the queue and its messages. |
| `POST /queues/:name/purge` | Removes ready messages. |
| `POST /queues/:name/peek` | `{count}` gets messages and requeues them. |
| `POST /queues/:name/get` | `{count, mode: "ack"\|"reject"\|"requeue"}`: basic.get. |
| `POST /exchanges` | `{name, type: "direct"\|"fanout"\|"topic"\|"headers", durable, autoDelete, internal, alternateExchange}` |
| `DELETE /exchanges/:name` | |
| `POST /bindings` / `DELETE /bindings` | `{exchange, queue \| destinationExchange, routingKey, arguments}` |
| `POST /publish` | `{exchange, routingKey, body (string or JSON), count, persistent, mandatory, priority, expiration, headers, contentType, correlationId, replyTo, type}` returns `{published, confirmed, nacked, returned, routed}` |
| `GET /consumers` | Consumers running in the app, with stats. |
| `POST /consumers` | `{queue, name, prefetch, delayMs, failRate, failAction: "requeue"\|"nack-requeue"\|"dead-letter", autoAck, mode: "worker"\|"rpc"}` |
| `PATCH /consumers/:id` | `{delayMs, failRate, failAction}` changes them live. |
| `DELETE /consumers/:id` · `DELETE /consumers` | Stops one consumer, or all of them. |
| `POST /rpc` | `{n, queue, timeoutMs}` returns `{result, elapsedMs, correlationId}` |
| `GET /scenarios` · `POST /scenarios/:id` | List or set up a scenario. Ids: `hello-world work-queue pub-sub routing topics headers dead-letter ttl-retry max-length priority quorum-poison rpc` |
| `POST /reset` | Stops consumers and deletes all queues and non-built-in exchanges. |
| `GET /events` | Server-Sent Events stream of the live log. |

---

## 9. Running without Docker / configuration

Run the broker in Docker and the app on your machine, which gives auto-reload while you hack on it:

```bash
docker compose up -d rabbitmq
npm install
npm run dev            # node --watch server/server.js → http://localhost:3000
```

Or point the app at any RabbitMQ you already have:

| Env var | Default |
|---|---|
| `RABBITMQ_URL` | `amqp://guest:guest@localhost:5672` |
| `RABBITMQ_MGMT_URL` | `http://localhost:15672` |
| `RABBITMQ_MGMT_USER` / `RABBITMQ_MGMT_PASS` | `guest` / `guest` |
| `PORT` | `3000` |

```bash
RABBITMQ_URL=amqp://me:secret@my-host:5672 RABBITMQ_MGMT_URL=http://my-host:15672 \
RABBITMQ_MGMT_USER=me RABBITMQ_MGMT_PASS=secret npm start
```

Broker settings for this playground live in [`rabbitmq/rabbitmq.conf`](rabbitmq/rabbitmq.conf). They
let `guest` connect from other containers and refresh stats every second.

### Project layout

```
compose.yaml            RabbitMQ (with management plugin) + this app
Dockerfile              image for the app
rabbitmq/rabbitmq.conf  broker config overrides
server/server.js        Express API, AMQP connection, consumers, publish w/ confirms, RPC, SSE
server/scenarios.js     the 12 guided scenarios (topology + "try it" messages)
public/                 the UI (plain HTML/CSS/JS, no build step)
examples/               minimal send/receive scripts
```

---

## 10. Troubleshooting

| Symptom | Fix |
|---|---|
| UI says *connecting…* or shows errors | `docker compose ps` (rabbitmq should be *healthy*). Check `docker compose logs app`. The app retries every 3 s. |
| `PRECONDITION_FAILED - inequivalent arg …` | You declared a queue or exchange that already exists with **different** settings. RabbitMQ never changes an existing queue's arguments. Delete it (or **Reset sandbox**) and declare it again, or use a *policy* instead. |
| "does not allow non-durable queues" | RabbitMQ 4.x denies transient non-exclusive queues (`transient_nonexcl_queues`). Keep queues durable and use auto-delete or `expires` for temporary ones. |
| `NOT_FOUND - no exchange 'x'` | Publishing to an exchange that doesn't exist closes the channel. Declare it first. |
| Publish result says *returned (NO_ROUTE)* | The exchange exists but no binding matched your routing key. |
| Numbers lag a little | Queue counts come from the management API (refreshed each second). The live log is instant. |
| Port 5672, 15672 or 3000 already in use | Change the left side of the port mapping in `compose.yaml`, e.g. `"13000:3000"`. |
| Want a totally fresh broker | `docker compose down -v && docker compose up -d`. |

---

## 11. Where to go next

- The official tutorials (same ideas as Labs 1–5 and 12, in many languages):
  https://www.rabbitmq.com/tutorials
- Reliability: [publisher confirms & consumer acks](https://www.rabbitmq.com/docs/confirms),
  [quorum queues](https://www.rabbitmq.com/docs/quorum-queues),
  [dead lettering](https://www.rabbitmq.com/docs/dlx), [TTL](https://www.rabbitmq.com/docs/ttl),
  [policies](https://www.rabbitmq.com/docs/policies)
- **Streams**: an append-only log you can re-read from any offset (Kafka-like):
  https://www.rabbitmq.com/docs/streams
- Production checklist: https://www.rabbitmq.com/docs/production-checklist
- amqplib docs: https://amqp-node.github.io/amqplib/

Ideas for extending this project: add a stream-queue demo with offset replay, a "slow consumer and
memory alarm" lab, consumer timeouts, a single-active-consumer demo (`x-single-active-consumer`),
or a 3-node cluster in `compose.yaml` to watch quorum queue leaders fail over.
