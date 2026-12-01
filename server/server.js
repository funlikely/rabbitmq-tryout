// RabbitMQ Tryout — a small web playground for learning RabbitMQ.
//
// The server talks to RabbitMQ two ways:
//   1. AMQP 0-9-1 (via amqplib)  — the protocol real apps use to declare, publish and consume.
//   2. The Management HTTP API   — used to *observe* the broker (queue depths, bindings, rates)
//                                  and to peek at messages without consuming them.

import express from 'express';
import amqp from 'amqplib';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { randomUUID } from 'node:crypto';
import { SCENARIOS } from './scenarios.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

const config = {
  amqpUrl: process.env.RABBITMQ_URL ?? 'amqp://guest:guest@localhost:5672',
  mgmtUrl: (process.env.RABBITMQ_MGMT_URL ?? 'http://localhost:15672').replace(/\/$/, ''),
  mgmtUser: process.env.RABBITMQ_MGMT_USER ?? 'guest',
  mgmtPass: process.env.RABBITMQ_MGMT_PASS ?? 'guest',
  port: Number(process.env.PORT ?? 3000),
};

const VHOST = encodeURIComponent('/');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const redact = (url) => url.replace(/\/\/([^:@/]+):[^@/]*@/, '//$1:****@');
const trunc = (s, n = 80) => (s.length > n ? s.slice(0, n) + '…' : s);

function httpError(status, message) {
  const err = new Error(message);
  err.status = status;
  return err;
}

// ---------------------------------------------------------------------------
// Live event log (Server-Sent Events)
// ---------------------------------------------------------------------------
const MAX_EVENTS = 300;
const events = [];
const sseClients = new Set();
let eventSeq = 0;

function emit(type, summary, detail = {}) {
  const ev = { id: ++eventSeq, ts: new Date().toISOString(), type, summary, detail };
  events.push(ev);
  if (events.length > MAX_EVENTS) events.shift();
  const frame = `id: ${ev.id}\ndata: ${JSON.stringify(ev)}\n\n`;
  for (const res of sseClients) res.write(frame);
}

// ---------------------------------------------------------------------------
// AMQP connection (one shared connection, many channels)
// ---------------------------------------------------------------------------
let conn = null;
let connState = 'connecting';

async function connect() {
  for (;;) {
    try {
      conn = await amqp.connect(config.amqpUrl, {
        clientProperties: { connection_name: 'rabbitmq-tryout-web' },
      });
      connState = 'connected';
      console.log(`Connected to ${redact(config.amqpUrl)}`);
      emit('system', `Connected to RabbitMQ at ${redact(config.amqpUrl)}`);
      conn.on('error', (err) => emit('error', `Connection error: ${err.message}`));
      conn.on('close', () => {
        conn = null;
        connState = 'disconnected';
        for (const c of consumers.values()) if (c.status === 'running') c.status = 'connection lost';
        emit('system', 'AMQP connection closed — reconnecting in 3s');
        setTimeout(connect, 3000);
      });
      return;
    } catch (err) {
      connState = 'connecting';
      console.log(`Waiting for RabbitMQ (${err.message}) — retrying in 3s`);
      await sleep(3000);
    }
  }
}

function requireConn() {
  if (!conn) throw httpError(503, 'Not connected to RabbitMQ yet — is the broker running?');
  return conn;
}

// Open a short-lived channel for one operation. A channel-level error (e.g. declaring a
// queue that already exists with different arguments) closes only this channel, which is
// exactly how RabbitMQ reports most mistakes — so we keep them isolated.
async function withChannel(fn, { confirm = false } = {}) {
  const c = requireConn();
  const ch = confirm ? await c.createConfirmChannel() : await c.createChannel();
  let channelError = null;
  ch.on('error', (err) => { channelError = err; });
  try {
    return await fn(ch, () => channelError);
  } catch (err) {
    throw channelError ?? err;
  } finally {
    try { await ch.close(); } catch { /* already closed */ }
  }
}

// ---------------------------------------------------------------------------
// Management HTTP API helper
// ---------------------------------------------------------------------------
async function mgmt(pathname, { method = 'GET', body } = {}) {
  let res;
  try {
    res = await fetch(`${config.mgmtUrl}/api${pathname}`, {
      method,
      headers: {
        authorization: 'Basic ' + Buffer.from(`${config.mgmtUser}:${config.mgmtPass}`).toString('base64'),
        'content-type': 'application/json',
      },
      body: body ? JSON.stringify(body) : undefined,
    });
  } catch (err) {
    throw httpError(503, `Management API unreachable at ${config.mgmtUrl}: ${err.message}`);
  }
  if (!res.ok) {
    const text = await res.text();
    throw httpError(res.status === 404 ? 404 : 502, `Management API ${res.status}: ${text}`);
  }
  const text = await res.text();
  return text ? JSON.parse(text) : null;
}

const mapQueue = (q) => ({
  name: q.name,
  type: q.type,
  durable: q.durable,
  autoDelete: q.auto_delete,
  exclusive: q.exclusive,
  arguments: q.arguments ?? {},
  state: q.state,
  ready: q.messages_ready ?? 0,
  unacked: q.messages_unacknowledged ?? 0,
  total: q.messages ?? 0,
  consumers: q.consumers ?? 0,
  publishRate: q.message_stats?.publish_details?.rate ?? 0,
  deliverRate: q.message_stats?.deliver_get_details?.rate ?? 0,
  ackRate: q.message_stats?.ack_details?.rate ?? 0,
  redeliverRate: q.message_stats?.redeliver_details?.rate ?? 0,
});

const mapExchange = (e) => ({
  name: e.name,
  type: e.type,
  durable: e.durable,
  autoDelete: e.auto_delete,
  internal: e.internal,
  arguments: e.arguments ?? {},
  publishInRate: e.message_stats?.publish_in_details?.rate ?? 0,
});

const mapBinding = (b) => ({
  source: b.source,
  destination: b.destination,
  destinationType: b.destination_type,
  routingKey: b.routing_key,
  arguments: b.arguments ?? {},
});

async function getOverview() {
  const o = await mgmt('/overview');
  return {
    rabbitmqVersion: o.rabbitmq_version,
    erlangVersion: o.erlang_version,
    clusterName: o.cluster_name,
    node: o.node,
    totals: {
      ready: o.queue_totals?.messages_ready ?? 0,
      unacked: o.queue_totals?.messages_unacknowledged ?? 0,
      messages: o.queue_totals?.messages ?? 0,
    },
    rates: {
      publish: o.message_stats?.publish_details?.rate ?? 0,
      deliver: o.message_stats?.deliver_get_details?.rate ?? 0,
      ack: o.message_stats?.ack_details?.rate ?? 0,
      redeliver: o.message_stats?.redeliver_details?.rate ?? 0,
    },
    objects: o.object_totals,
  };
}

// ---------------------------------------------------------------------------
// Queue / exchange declaration helpers (shared by the API and scenarios)
// ---------------------------------------------------------------------------
function buildQueueArgs(o = {}) {
  const args = { ...(o.arguments ?? {}) };
  const set = (key, val, num = false) => {
    if (val === undefined || val === null || val === '') return;
    args[key] = num ? Number(val) : val;
  };
  set('x-queue-type', o.queueType);
  set('x-message-ttl', o.messageTtl, true);
  set('x-expires', o.expires, true);
  set('x-max-length', o.maxLength, true);
  set('x-overflow', o.overflow);
  set('x-dead-letter-exchange', o.deadLetterExchange);
  set('x-dead-letter-routing-key', o.deadLetterRoutingKey);
  // A dead-letter routing key with no DLX means "dead-letter via the default exchange" (straight to a queue).
  if (args['x-dead-letter-routing-key'] !== undefined && args['x-dead-letter-exchange'] === undefined) {
    args['x-dead-letter-exchange'] = '';
  }
  set('x-max-priority', o.maxPriority, true);
  set('x-delivery-limit', o.deliveryLimit, true);
  return args;
}

async function declareQueue(name, o = {}) {
  const args = buildQueueArgs(o);
  const durable = args['x-queue-type'] === 'quorum' ? true : o.durable ?? true;
  if (!durable) {
    // RabbitMQ 4.x denies transient (non-durable) non-exclusive queues by default, and it reports
    // that as a *connection* error, which would kill every consumer on our shared connection.
    throw httpError(400,
      'RabbitMQ 4.x does not allow non-durable queues by default (deprecated feature ' +
      '"transient_nonexcl_queues"). Declare it durable; use auto-delete or "expires" for temporary queues.');
  }
  const ok = await withChannel((ch) =>
    ch.assertQueue(name ?? '', { durable, autoDelete: o.autoDelete ?? false, arguments: args })
  );
  emit('declare', `Queue "${ok.queue}" declared`, { queue: ok.queue, durable, arguments: args });
  return ok;
}

async function declareExchange(name, type = 'direct', o = {}) {
  if (!name) throw httpError(400, 'Exchange name is required (the default "" exchange already exists).');
  const options = {
    durable: o.durable ?? true,
    autoDelete: o.autoDelete ?? false,
    internal: o.internal ?? false,
    arguments: { ...(o.arguments ?? {}) },
  };
  if (o.alternateExchange) options.alternateExchange = o.alternateExchange;
  await withChannel((ch) => ch.assertExchange(name, type, options));
  emit('declare', `Exchange "${name}" (${type}) declared`, { exchange: name, type, ...options });
  return { exchange: name, type };
}

async function bind({ exchange, queue, destinationExchange, routingKey = '', arguments: args = {} }) {
  if (!exchange) throw httpError(400, '"exchange" is required — you cannot add bindings to the default exchange.');
  if (!queue && !destinationExchange) throw httpError(400, 'Provide "queue" or "destinationExchange".');
  await withChannel((ch) =>
    queue
      ? ch.bindQueue(queue, exchange, routingKey, args)
      : ch.bindExchange(destinationExchange, exchange, routingKey, args)
  );
  const dest = queue ? `queue "${queue}"` : `exchange "${destinationExchange}"`;
  emit('declare', `Bound exchange "${exchange}" → ${dest} with key "${routingKey}"`, { exchange, queue, destinationExchange, routingKey, arguments: args });
  return { ok: true };
}

async function unbind({ exchange, queue, destinationExchange, routingKey = '', arguments: args = {} }) {
  await withChannel((ch) =>
    queue
      ? ch.unbindQueue(queue, exchange, routingKey, args)
      : ch.unbindExchange(destinationExchange, exchange, routingKey, args)
  );
  emit('delete', `Unbound "${exchange}" → "${queue ?? destinationExchange}" (key "${routingKey}")`);
  return { ok: true };
}

// ---------------------------------------------------------------------------
// Publishing (with publisher confirms + mandatory returns)
// ---------------------------------------------------------------------------
function renderTemplate(body, n) {
  return body
    .replaceAll('{{n}}', String(n))
    .replaceAll('{{ts}}', new Date().toISOString())
    .replaceAll('{{uuid}}', randomUUID())
    .replaceAll('{{rand}}', String(Math.floor(Math.random() * 100)));
}

async function publish(p) {
  const exchange = p.exchange ?? '';
  const routingKey = p.routingKey ?? '';
  const count = Math.min(Math.max(Number(p.count ?? 1), 1), 10000);
  const mandatory = p.mandatory ?? true;
  let bodyTemplate = p.body ?? '';
  let contentType = p.contentType || undefined;
  if (typeof bodyTemplate !== 'string') {
    bodyTemplate = JSON.stringify(bodyTemplate);
    contentType ??= 'application/json';
  }

  const result = { published: count, confirmed: 0, nacked: 0, returned: 0, returns: [] };

  await withChannel(async (ch, channelError) => {
    ch.on('return', (msg) => {
      result.returned++;
      if (result.returns.length < 5) {
        result.returns.push({ replyCode: msg.fields.replyCode, replyText: msg.fields.replyText });
      }
    });
    const confirms = [];
    let drained = null;
    for (let n = 1; n <= count; n++) {
      const body = renderTemplate(bodyTemplate, n);
      const options = {
        persistent: p.persistent ?? true,
        mandatory,
        contentType,
        messageId: randomUUID(),
        timestamp: Math.floor(Date.now() / 1000),
        appId: 'rabbitmq-tryout',
      };
      if (p.priority !== undefined && p.priority !== '') options.priority = Number(p.priority);
      if (p.expiration !== undefined && p.expiration !== '') options.expiration = String(p.expiration);
      if (p.headers && Object.keys(p.headers).length) options.headers = p.headers;
      if (p.correlationId) options.correlationId = p.correlationId;
      if (p.replyTo) options.replyTo = p.replyTo;
      if (p.type) options.type = p.type;

      confirms.push(new Promise((resolve) => {
        const ok = ch.publish(exchange, routingKey, Buffer.from(body), options, (err) => {
          if (err) result.nacked++;
          else result.confirmed++;
          resolve();
        });
        if (!ok) drained = new Promise((r) => ch.once('drain', r));
      }));
      if (drained) { await drained; drained = null; }
    }
    // Wait for the broker to ack/nack every message individually. (ch.waitForConfirms()
    // rejects on the first nack, before the remaining confirms have arrived.)
    await Promise.all(confirms);
    // If the *channel* died (e.g. exchange not found), surface that error.
    if (channelError()) throw channelError();
  }, { confirm: true });

  result.routed = result.confirmed - result.returned;
  const where = exchange === '' ? `default exchange → queue "${routingKey}"` : `exchange "${exchange}" key "${routingKey}"`;
  emit('publish', `Published ${count} msg to ${where}: ${trunc(renderTemplate(bodyTemplate, 1), 60)}`, {
    exchange, routingKey, ...result,
  });
  if (result.returned) {
    emit('return', `${result.returned} msg returned as UNROUTABLE (no binding matched "${routingKey}" on ${exchange || 'default exchange'})`, result.returns[0]);
  }
  if (result.nacked) {
    emit('nack', `Broker NACKed ${result.nacked} publish(es) — e.g. queue full with x-overflow=reject-publish`);
  }
  return result;
}

// ---------------------------------------------------------------------------
// Consumers (each runs on its own channel inside this server process)
// ---------------------------------------------------------------------------
const consumers = new Map();
let nextConsumerId = 1;

function fib(n) {
  let a = 0n, b = 1n;
  for (let i = 0; i < n; i++) [a, b] = [b, a + b];
  return a;
}

// How a worker reports a failed message:
//   requeue       basic.reject(requeue=true)  — back on the queue; counts toward a quorum queue's delivery limit
//   nack-requeue  basic.nack(requeue=true)    — back on the queue; since RabbitMQ 4.3 does NOT count toward the limit
//   dead-letter   basic.reject(requeue=false) — dead-lettered if the queue has a DLX, otherwise dropped
const FAIL_ACTIONS = ['requeue', 'nack-requeue', 'dead-letter'];
const normalizeFailAction = (a) => (FAIL_ACTIONS.includes(a) ? a : 'requeue');

function publicConsumer(c) {
  const { ch, ...rest } = c;
  return rest;
}

async function startConsumer(o) {
  if (!o.queue) throw httpError(400, '"queue" is required');
  const c = {
    id: nextConsumerId++,
    name: o.name || `consumer-${nextConsumerId - 1}`,
    queue: o.queue,
    mode: o.mode === 'rpc' ? 'rpc' : 'worker',
    prefetch: Number(o.prefetch ?? 1),
    delayMs: Number(o.delayMs ?? 500),
    failRate: Number(o.failRate ?? 0),
    failAction: normalizeFailAction(o.failAction),
    autoAck: Boolean(o.autoAck),
    status: 'starting',
    error: null,
    consumerTag: null,
    startedAt: new Date().toISOString(),
    inFlight: 0,
    stats: { received: 0, acked: 0, requeued: 0, deadLettered: 0, redelivered: 0 },
  };

  const ch = await requireConn().createChannel();
  c.ch = ch;
  ch.on('error', (err) => {
    c.status = 'error';
    c.error = err.message;
    emit('error', `Consumer ${c.name}: ${err.message}`);
  });
  ch.on('close', () => {
    if (c.status === 'running') c.status = 'closed';
  });

  try {
    // prefetch = max number of unacknowledged messages the broker will push to this consumer
    if (c.prefetch > 0) await ch.prefetch(c.prefetch);

    const { consumerTag } = await ch.consume(
      c.queue,
      async (msg) => {
        if (msg === null) {
          c.status = 'cancelled by broker';
          emit('error', `Consumer ${c.name} was cancelled by the broker (queue "${c.queue}" deleted?)`);
          return;
        }
        await handleMessage(c, msg);
      },
      { noAck: c.autoAck, consumerTag: `tryout-${c.name}-${c.id}` }
    );
    c.consumerTag = consumerTag;
    c.status = 'running';
  } catch (err) {
    try { await ch.close(); } catch { /* ignore */ }
    throw err;
  }

  consumers.set(c.id, c);
  emit('consumer', `Consumer "${c.name}" started on queue "${c.queue}" (${c.mode}, prefetch=${c.prefetch}, delay=${c.delayMs}ms, failRate=${c.failRate}, ${c.autoAck ? 'auto-ack' : 'manual ack'})`);
  return publicConsumer(c);
}

async function handleMessage(c, msg) {
  const { ch } = c;
  const body = msg.content.toString();
  const headers = msg.properties.headers ?? {};
  c.stats.received++;
  c.inFlight++;
  if (msg.fields.redelivered) c.stats.redelivered++;

  const deliveryCount = headers['x-delivery-count'];
  const tags = [
    msg.fields.redelivered ? 'redelivered' : null,
    deliveryCount !== undefined ? `x-delivery-count=${deliveryCount}` : null,
    msg.properties.priority !== undefined ? `priority=${msg.properties.priority}` : null,
  ].filter(Boolean);

  emit('deliver', `${c.name} ← "${c.queue}": ${trunc(body, 60)}${tags.length ? ` [${tags.join(', ')}]` : ''}`, {
    consumer: c.name,
    queue: c.queue,
    exchange: msg.fields.exchange,
    routingKey: msg.fields.routingKey,
    deliveryTag: msg.fields.deliveryTag,
    redelivered: msg.fields.redelivered,
    properties: msg.properties,
  });

  try {
    await sleep(c.delayMs); // simulate "work"
    if (c.status !== 'running') return; // stopped mid-work: the broker requeues unacked messages

    if (c.mode === 'rpc') {
      const n = Math.min(Math.max(parseInt(body, 10) || 0, 0), 1000);
      const result = fib(n).toString();
      if (msg.properties.replyTo) {
        ch.sendToQueue(msg.properties.replyTo, Buffer.from(result), {
          correlationId: msg.properties.correlationId,
        });
      }
      ch.ack(msg);
      c.stats.acked++;
      emit('ack', `${c.name} computed fib(${n}) = ${trunc(result, 40)} → replied to ${msg.properties.replyTo ?? '(no replyTo)'}`);
      return;
    }

    if (c.autoAck) {
      c.stats.acked++;
      emit('ack', `${c.name} processed "${trunc(body, 40)}" (auto-ack: broker forgot it at delivery time)`);
      return;
    }

    const poison = /poison/i.test(body);
    const failed = poison || Math.random() < c.failRate;
    if (!failed) {
      ch.ack(msg);
      c.stats.acked++;
      emit('ack', `${c.name} ✓ ack "${trunc(body, 40)}"`);
    } else if (c.failAction === 'requeue') {
      ch.reject(msg, true);
      c.stats.requeued++;
      emit('nack', `${c.name} ✗ reject+requeue "${trunc(body, 40)}"${poison ? ' (poison message)' : ''} → goes back on the queue`);
    } else if (c.failAction === 'nack-requeue') {
      ch.nack(msg, false, true);
      c.stats.requeued++;
      emit('nack', `${c.name} ✗ nack+requeue "${trunc(body, 40)}"${poison ? ' (poison message)' : ''} → goes back on the queue (not counted toward a quorum delivery limit)`);
    } else {
      ch.nack(msg, false, false);
      c.stats.deadLettered++;
      emit('reject', `${c.name} ✗ reject (requeue=false) "${trunc(body, 40)}"${poison ? ' (poison message)' : ''} → dead-lettered if the queue has a DLX, otherwise dropped`);
    }
  } catch (err) {
    emit('error', `${c.name}: ${err.message}`);
  } finally {
    c.inFlight--;
  }
}

async function stopConsumer(id) {
  const c = consumers.get(Number(id));
  if (!c) throw httpError(404, `No consumer with id ${id}`);
  c.status = 'stopped';
  try {
    if (c.consumerTag) await c.ch.cancel(c.consumerTag);
    await c.ch.close(); // closing the channel requeues any unacked messages
  } catch { /* channel may already be gone */ }
  consumers.delete(c.id);
  emit('consumer', `Consumer "${c.name}" stopped (any unacked messages return to "${c.queue}")`);
  return { ok: true };
}

async function stopAllConsumers() {
  for (const id of [...consumers.keys()]) await stopConsumer(id);
}

// ---------------------------------------------------------------------------
// RPC client (uses Direct Reply-to: amq.rabbitmq.reply-to)
// ---------------------------------------------------------------------------
async function rpcCall({ n = 10, queue = 'rpc_queue', timeoutMs = 5000 }) {
  const correlationId = randomUUID();
  const started = Date.now();
  emit('publish', `RPC request fib(${n}) → queue "${queue}" (correlationId ${correlationId.slice(0, 8)}…)`);
  const reply = await withChannel(async (ch) => {
    let resolveReply, rejectReply;
    const replyP = new Promise((res, rej) => { resolveReply = res; rejectReply = rej; });
    ch.on('return', () => rejectReply(httpError(404, `No queue named "${queue}" — set up the RPC scenario first.`)));
    await ch.consume('amq.rabbitmq.reply-to', (m) => {
      if (m && m.properties.correlationId === correlationId) resolveReply(m.content.toString());
    }, { noAck: true });
    ch.sendToQueue(queue, Buffer.from(String(n)), {
      replyTo: 'amq.rabbitmq.reply-to',
      correlationId,
      mandatory: true,
    });
    const timer = setTimeout(() => {
      rejectReply(httpError(504, `RPC timed out after ${timeoutMs}ms — is an RPC-mode consumer running on "${queue}"?`));
    }, timeoutMs);
    try {
      return await replyP;
    } finally {
      clearTimeout(timer);
    }
  });
  const elapsedMs = Date.now() - started;
  emit('ack', `RPC reply for fib(${n}) = ${trunc(reply, 40)} in ${elapsedMs}ms`);
  return { n, result: reply, correlationId, elapsedMs };
}

// ---------------------------------------------------------------------------
// Scenarios
// ---------------------------------------------------------------------------
const scenarioHelpers = {
  queue: declareQueue,
  exchange: declareExchange,
  bind,
  async consumer(o) {
    const existing = [...consumers.values()].find((c) => c.name === o.name && c.status === 'running');
    if (existing) return publicConsumer(existing);
    return startConsumer(o);
  },
};

// ---------------------------------------------------------------------------
// HTTP API
// ---------------------------------------------------------------------------
const app = express();
app.use(express.json({ limit: '1mb' }));
app.use(express.static(path.join(__dirname, '..', 'public')));

app.get('/api/status', (req, res) => {
  res.json({ connection: connState, amqpUrl: redact(config.amqpUrl), managementUrl: config.mgmtUrl });
});

app.get('/api/overview', async (req, res) => res.json(await getOverview()));
app.get('/api/queues', async (req, res) => res.json((await mgmt(`/queues/${VHOST}`)).map(mapQueue)));
app.get('/api/exchanges', async (req, res) => res.json((await mgmt(`/exchanges/${VHOST}`)).map(mapExchange)));
app.get('/api/bindings', async (req, res) => res.json((await mgmt(`/bindings/${VHOST}`)).map(mapBinding)));

// Everything the UI needs in one poll
app.get('/api/state', async (req, res) => {
  const [overview, queues, exchanges, bindings] = await Promise.all([
    getOverview(),
    mgmt(`/queues/${VHOST}`),
    mgmt(`/exchanges/${VHOST}`),
    mgmt(`/bindings/${VHOST}`),
  ]);
  res.json({
    connection: connState,
    overview,
    queues: queues.map(mapQueue),
    exchanges: exchanges.map(mapExchange),
    bindings: bindings.map(mapBinding),
    consumers: [...consumers.values()].map(publicConsumer),
  });
});

// Queues
app.post('/api/queues', async (req, res) => {
  const { name, ...opts } = req.body ?? {};
  const ok = await declareQueue(name, opts);
  res.status(201).json(ok);
});

app.delete('/api/queues/:name', async (req, res) => {
  const name = req.params.name;
  const ok = await withChannel((ch) => ch.deleteQueue(name));
  for (const c of consumers.values()) if (c.queue === name) await stopConsumer(c.id).catch(() => {});
  emit('delete', `Queue "${name}" deleted (${ok.messageCount} message(s) discarded)`);
  res.json(ok);
});

app.post('/api/queues/:name/purge', async (req, res) => {
  const name = req.params.name;
  const ok = await withChannel((ch) => ch.purgeQueue(name));
  emit('delete', `Queue "${name}" purged (${ok.messageCount} ready message(s) removed)`);
  res.json(ok);
});

// Peek = fetch messages and immediately requeue them (via the management API).
app.post('/api/queues/:name/peek', async (req, res) => {
  const name = req.params.name;
  const count = Math.min(Number(req.body?.count ?? 10), 100);
  const msgs = await mgmt(`/queues/${VHOST}/${encodeURIComponent(name)}/get`, {
    method: 'POST',
    body: { count, ackmode: 'ack_requeue_true', encoding: 'auto', truncate: 50000 },
  });
  emit('peek', `Peeked ${msgs.length} message(s) on "${name}" (requeued — note they are now flagged redelivered)`);
  res.json(msgs);
});

// Get = basic.get, i.e. pull messages one at a time ("polling" consumer).
app.post('/api/queues/:name/get', async (req, res) => {
  const name = req.params.name;
  const count = Math.min(Number(req.body?.count ?? 1), 100);
  const mode = req.body?.mode ?? 'ack';
  const ackmode = { ack: 'ack_requeue_false', reject: 'reject_requeue_false', requeue: 'reject_requeue_true' }[mode];
  if (!ackmode) throw httpError(400, 'mode must be one of: ack, reject, requeue');
  const msgs = await mgmt(`/queues/${VHOST}/${encodeURIComponent(name)}/get`, {
    method: 'POST',
    body: { count, ackmode, encoding: 'auto', truncate: 50000 },
  });
  const verb = { ack: 'got + acked (removed)', reject: 'got + rejected (dead-lettered or dropped)', requeue: 'got + rejected with requeue' }[mode];
  emit(mode === 'ack' ? 'ack' : 'reject', `basic.get on "${name}": ${msgs.length} message(s) ${verb}`);
  res.json(msgs);
});

// Exchanges
app.post('/api/exchanges', async (req, res) => {
  const { name, type = 'direct', ...opts } = req.body ?? {};
  res.status(201).json(await declareExchange(name, type, opts));
});

app.delete('/api/exchanges/:name', async (req, res) => {
  const name = req.params.name;
  if (!name || name.startsWith('amq.')) throw httpError(400, 'Built-in exchanges cannot be deleted.');
  await withChannel((ch) => ch.deleteExchange(name));
  emit('delete', `Exchange "${name}" deleted (its bindings are gone too)`);
  res.json({ ok: true });
});

// Bindings
app.post('/api/bindings', async (req, res) => res.status(201).json(await bind(req.body ?? {})));
app.delete('/api/bindings', async (req, res) => res.json(await unbind(req.body ?? {})));

// Publish
app.post('/api/publish', async (req, res) => res.json(await publish(req.body ?? {})));

// Consumers
app.get('/api/consumers', (req, res) => res.json([...consumers.values()].map(publicConsumer)));
app.post('/api/consumers', async (req, res) => res.status(201).json(await startConsumer(req.body ?? {})));
app.patch('/api/consumers/:id', (req, res) => {
  const c = consumers.get(Number(req.params.id));
  if (!c) throw httpError(404, `No consumer with id ${req.params.id}`);
  const b = req.body ?? {};
  if (b.delayMs !== undefined) c.delayMs = Number(b.delayMs);
  if (b.failRate !== undefined) c.failRate = Number(b.failRate);
  if (b.failAction !== undefined) c.failAction = normalizeFailAction(b.failAction);
  emit('consumer', `Consumer "${c.name}" updated: delay=${c.delayMs}ms failRate=${c.failRate} failAction=${c.failAction}`);
  res.json(publicConsumer(c));
});
app.delete('/api/consumers/:id', async (req, res) => res.json(await stopConsumer(req.params.id)));
app.delete('/api/consumers', async (req, res) => {
  await stopAllConsumers();
  res.json({ ok: true });
});

// RPC
app.post('/api/rpc', async (req, res) => res.json(await rpcCall(req.body ?? {})));

// Scenarios
app.get('/api/scenarios', (req, res) => {
  res.json(SCENARIOS.map(({ setup, ...s }) => s));
});

app.post('/api/scenarios/:id', async (req, res) => {
  const s = SCENARIOS.find((x) => x.id === req.params.id);
  if (!s) throw httpError(404, `Unknown scenario "${req.params.id}"`);
  emit('system', `Setting up scenario: ${s.title}`);
  await s.setup(scenarioHelpers);
  emit('system', `Scenario ready: ${s.title}`);
  res.json({ ok: true, scenario: s.id, tryIt: s.tryIt });
});

// Reset: stop consumers, delete every queue and every non-built-in exchange.
app.post('/api/reset', async (req, res) => {
  await stopAllConsumers();
  const queues = await mgmt(`/queues/${VHOST}`);
  const exchanges = await mgmt(`/exchanges/${VHOST}`);
  let q = 0, e = 0;
  for (const queue of queues) {
    await withChannel((ch) => ch.deleteQueue(queue.name)).then(() => q++).catch(() => {});
  }
  for (const ex of exchanges) {
    if (!ex.name || ex.name.startsWith('amq.')) continue;
    await withChannel((ch) => ch.deleteExchange(ex.name)).then(() => e++).catch(() => {});
  }
  emit('system', `Sandbox reset: deleted ${q} queue(s) and ${e} exchange(s), stopped all consumers`);
  res.json({ deletedQueues: q, deletedExchanges: e });
});

// Live events
app.get('/api/events', (req, res) => {
  res.set({ 'content-type': 'text/event-stream', 'cache-control': 'no-cache', connection: 'keep-alive' });
  res.flushHeaders();
  const lastId = Number(req.get('last-event-id') ?? 0);
  for (const ev of events) if (ev.id > lastId) res.write(`id: ${ev.id}\ndata: ${JSON.stringify(ev)}\n\n`);
  sseClients.add(res);
  const ping = setInterval(() => res.write(': ping\n\n'), 25000);
  req.on('close', () => {
    clearInterval(ping);
    sseClients.delete(res);
  });
});

app.use('/api', (req, res) => res.status(404).json({ error: `No route ${req.method} ${req.originalUrl}` }));

// Errors → JSON. AMQP errors carry a numeric reply code (404 NOT_FOUND, 406 PRECONDITION_FAILED, ...)
app.use((err, req, res, next) => {
  let status = err.status ?? 500;
  if (!err.status && typeof err.code === 'number') status = err.code === 404 ? 404 : 400;
  if (err.type === 'entity.parse.failed') status = 400;
  emit('error', `${req.method} ${req.path}: ${err.message}`);
  res.status(status).json({ error: err.message });
});

app.listen(config.port, () => {
  console.log(`RabbitMQ Tryout UI on http://localhost:${config.port}`);
  console.log(`AMQP: ${redact(config.amqpUrl)}  |  Management API: ${config.mgmtUrl}`);
});

connect();

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, async () => {
    try { await conn?.close(); } catch { /* ignore */ }
    process.exit(0);
  });
}
