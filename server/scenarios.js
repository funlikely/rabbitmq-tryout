// Guided scenarios. Each one declares a small topology (and sometimes consumers),
// then offers "try it" publishes. `tryIt[].publish` has the same shape as POST /api/publish.
//
// `s` is a helper object: s.queue(name, opts), s.exchange(name, type, opts),
// s.bind({exchange, queue, routingKey, arguments}), s.consumer(opts)

export const SCENARIOS = [
  {
    id: 'hello-world',
    level: 'Beginner',
    title: '1. Hello World',
    concept: 'Producer → queue → consumer, via the default exchange',
    description:
      'Declares a queue called "hello". Every queue is automatically bound to the default exchange ("") ' +
      'with a routing key equal to its name, so publishing to exchange "" with key "hello" lands in that queue.',
    observe: [
      'Publish a few messages and watch "Ready" go up on the "hello" queue.',
      'Click Peek to look without removing. Click Get to pull one message off (basic.get).',
      'Start a consumer on "hello" — the queue drains and the live log shows each delivery + ack.',
    ],
    async setup(s) {
      await s.queue('hello');
    },
    tryIt: [
      { label: 'Send "Hello World!"', publish: { exchange: '', routingKey: 'hello', body: 'Hello World!' } },
      { label: 'Send 5 numbered', publish: { exchange: '', routingKey: 'hello', body: 'Hello #{{n}}', count: 5 } },
    ],
  },
  {
    id: 'work-queue',
    level: 'Beginner',
    title: '2. Work Queue (competing consumers)',
    concept: 'Several workers share one queue; prefetch=1 gives fair dispatch; acks make work safe',
    description:
      'Declares durable queue "tasks" and starts two workers (worker-A, worker-B) with prefetch=1 and ' +
      '1.5 s of simulated work per message. Each message goes to exactly ONE worker.',
    observe: [
      'Publish 10 tasks: they alternate between worker-A and worker-B.',
      '"Unacked" shows messages a worker holds but has not finished — never more than prefetch per worker.',
      'Stop worker-A while it is busy: its unacked message is redelivered to worker-B (flagged "redelivered").',
      'Set worker-B delay to 100ms: it now takes most of the work (fair dispatch, not round-robin).',
    ],
    async setup(s) {
      await s.queue('tasks', { durable: true });
      await s.consumer({ name: 'worker-A', queue: 'tasks', prefetch: 1, delayMs: 1500 });
      await s.consumer({ name: 'worker-B', queue: 'tasks', prefetch: 1, delayMs: 1500 });
    },
    tryIt: [
      { label: 'Queue 10 tasks', publish: { exchange: '', routingKey: 'tasks', body: 'task {{n}}', count: 10 } },
      { label: 'Queue 50 tasks', publish: { exchange: '', routingKey: 'tasks', body: 'task {{n}}', count: 50 } },
    ],
  },
  {
    id: 'pub-sub',
    level: 'Beginner',
    title: '3. Publish/Subscribe (fanout)',
    concept: 'A fanout exchange copies every message to every bound queue',
    description:
      'Declares fanout exchange "logs" and two queues, "logs.audit" and "logs.console", both bound to it. ' +
      'The routing key is ignored by fanout exchanges.',
    observe: [
      'Publish one message: BOTH queues get a copy.',
      'Unbind one queue (Exchanges panel) and publish again: only the remaining queue gets it.',
      'Create a third queue and bind it — new subscribers can join any time.',
    ],
    async setup(s) {
      await s.exchange('logs', 'fanout');
      await s.queue('logs.audit');
      await s.queue('logs.console');
      await s.bind({ exchange: 'logs', queue: 'logs.audit' });
      await s.bind({ exchange: 'logs', queue: 'logs.console' });
    },
    tryIt: [
      { label: 'Broadcast 1 log line', publish: { exchange: 'logs', routingKey: '', body: 'user 42 logged in at {{ts}}' } },
      { label: 'Broadcast 5', publish: { exchange: 'logs', routingKey: 'ignored', body: 'event {{n}}', count: 5 } },
    ],
  },
  {
    id: 'routing',
    level: 'Beginner',
    title: '4. Routing (direct exchange)',
    concept: 'A direct exchange routes by exact routing-key match',
    description:
      'Declares direct exchange "direct_logs". Queue "errors-only" is bound with key "error"; queue ' +
      '"all-severities" is bound three times with "info", "warning" and "error".',
    observe: [
      'Publish with key "error": both queues get it.',
      'Publish with key "info": only "all-severities" gets it.',
      'Publish with key "debug": nobody is bound — with "mandatory" on, the message is RETURNED (see the log).',
    ],
    async setup(s) {
      await s.exchange('direct_logs', 'direct');
      await s.queue('errors-only');
      await s.queue('all-severities');
      await s.bind({ exchange: 'direct_logs', queue: 'errors-only', routingKey: 'error' });
      for (const k of ['info', 'warning', 'error']) {
        await s.bind({ exchange: 'direct_logs', queue: 'all-severities', routingKey: k });
      }
    },
    tryIt: [
      { label: 'key=error', publish: { exchange: 'direct_logs', routingKey: 'error', body: 'Disk full!' } },
      { label: 'key=info', publish: { exchange: 'direct_logs', routingKey: 'info', body: 'Service started' } },
      { label: 'key=debug (unroutable)', publish: { exchange: 'direct_logs', routingKey: 'debug', body: 'nobody hears this', mandatory: true } },
    ],
  },
  {
    id: 'topics',
    level: 'Intermediate',
    title: '5. Topics (pattern routing)',
    concept: 'Topic exchanges match dotted keys with * (exactly one word) and # (zero or more words)',
    description:
      'Declares topic exchange "topic_logs" with queues: "kern-all" (kern.*), "critical" (*.critical) ' +
      'and "everything" (#).',
    observe: [
      '"kern.critical" → kern-all, critical, everything.',
      '"app.critical" → critical, everything.',
      '"kern.disk.full" → only everything ("kern.*" needs exactly one word after kern).',
      'Add your own binding like "*.*.full" or "kern.#" and compare.',
    ],
    async setup(s) {
      await s.exchange('topic_logs', 'topic');
      await s.queue('kern-all');
      await s.queue('critical');
      await s.queue('everything');
      await s.bind({ exchange: 'topic_logs', queue: 'kern-all', routingKey: 'kern.*' });
      await s.bind({ exchange: 'topic_logs', queue: 'critical', routingKey: '*.critical' });
      await s.bind({ exchange: 'topic_logs', queue: 'everything', routingKey: '#' });
    },
    tryIt: [
      { label: 'kern.critical', publish: { exchange: 'topic_logs', routingKey: 'kern.critical', body: 'kernel panic' } },
      { label: 'app.critical', publish: { exchange: 'topic_logs', routingKey: 'app.critical', body: 'app crashed' } },
      { label: 'kern.disk.full', publish: { exchange: 'topic_logs', routingKey: 'kern.disk.full', body: 'disk full' } },
    ],
  },
  {
    id: 'headers',
    level: 'Intermediate',
    title: '6. Headers exchange',
    concept: 'Route on message headers instead of the routing key (x-match: all / any)',
    description:
      'Declares headers exchange "reports". Queue "pdf-reports" matches ALL of {format: pdf, type: report}. ' +
      'Queue "zip-or-urgent" matches ANY of {format: zip, urgent: yes}.',
    observe: [
      'Headers {format: pdf, type: report} → pdf-reports.',
      'Headers {format: pdf} only → nothing (x-match=all needs both).',
      'Headers {urgent: yes} → zip-or-urgent.',
    ],
    async setup(s) {
      await s.exchange('reports', 'headers');
      await s.queue('pdf-reports');
      await s.queue('zip-or-urgent');
      await s.bind({ exchange: 'reports', queue: 'pdf-reports', arguments: { 'x-match': 'all', format: 'pdf', type: 'report' } });
      await s.bind({ exchange: 'reports', queue: 'zip-or-urgent', arguments: { 'x-match': 'any', format: 'zip', urgent: 'yes' } });
    },
    tryIt: [
      { label: 'pdf + report', publish: { exchange: 'reports', body: 'Q3 report', headers: { format: 'pdf', type: 'report' } } },
      { label: 'pdf only', publish: { exchange: 'reports', body: 'just a pdf', headers: { format: 'pdf' } } },
      { label: 'urgent', publish: { exchange: 'reports', body: 'urgent thing', headers: { urgent: 'yes' } } },
    ],
  },
  {
    id: 'dead-letter',
    level: 'Intermediate',
    title: '7. Dead-letter exchange (DLX)',
    concept: 'Rejected (requeue=false) / expired / overflowed messages are re-published to a DLX',
    description:
      'Declares exchange "dlx", queue "orders.dlq" bound to it, and queue "orders" with ' +
      'x-dead-letter-exchange=dlx. Starts "order-processor" which REJECTS any message containing ' +
      '"poison" (failAction = dead-letter).',
    observe: [
      'Publish normal orders: they are acked.',
      'Publish a poison order: it ends up in "orders.dlq".',
      'Peek "orders.dlq" and look at the x-death header: original queue, reason "rejected", count.',
      'Set the processor failRate to 0.3 to dead-letter ~30% of traffic.',
    ],
    async setup(s) {
      await s.exchange('dlx', 'fanout');
      await s.queue('orders.dlq');
      await s.bind({ exchange: 'dlx', queue: 'orders.dlq' });
      await s.queue('orders', { deadLetterExchange: 'dlx' });
      await s.consumer({ name: 'order-processor', queue: 'orders', prefetch: 5, delayMs: 300, failAction: 'dead-letter' });
    },
    tryIt: [
      { label: '5 good orders', publish: { exchange: '', routingKey: 'orders', body: '{"order": {{n}}, "item": "book"}', count: 5, contentType: 'application/json' } },
      { label: '1 poison order', publish: { exchange: '', routingKey: 'orders', body: '{"order": 666, "item": "poison"}', contentType: 'application/json' } },
    ],
  },
  {
    id: 'ttl-retry',
    level: 'Intermediate',
    title: '8. TTL & delayed retry',
    concept: 'Messages expire after a TTL; expired messages can be dead-lettered somewhere useful',
    description:
      'Queue "retry.wait-5s" has x-message-ttl=5000 and dead-letters (via the default exchange) to ' +
      'queue "work". Nobody consumes the wait queue, so messages sit there 5 s and then move to "work". ' +
      'This is the classic "delayed retry" pattern.',
    observe: [
      'Publish to "retry.wait-5s": watch it sit in Ready, then hop to "work" after ~5 s.',
      'Publish to "work" directly with a per-message expiration of 3000 ms to a queue with no TTL — it is NOT moved anywhere, it just disappears after 3 s (it has no DLX).',
      'Peek "work" after a retry: the x-death header shows reason "expired".',
    ],
    async setup(s) {
      await s.queue('work');
      await s.queue('retry.wait-5s', { messageTtl: 5000, deadLetterExchange: '', deadLetterRoutingKey: 'work' });
    },
    tryIt: [
      { label: 'Delay 1 msg by 5 s', publish: { exchange: '', routingKey: 'retry.wait-5s', body: 'retry me ({{ts}})' } },
      { label: 'Expire in 3 s', publish: { exchange: '', routingKey: 'work', body: 'short-lived', expiration: 3000 } },
    ],
  },
  {
    id: 'max-length',
    level: 'Intermediate',
    title: '9. Max length & overflow',
    concept: 'Bounded queues: drop the oldest message, or refuse new ones (publisher sees a NACK)',
    description:
      'Queue "bounded.drop-head" keeps at most 5 messages and drops the oldest. ' +
      'Queue "bounded.reject" keeps at most 5 and rejects new publishes (x-overflow=reject-publish).',
    observe: [
      'Publish 10 to drop-head, then Peek: only messages 6–10 remain.',
      'Publish 10 to reject: the publish result shows 5 confirmed and 5 NACKed — that is publisher confirms in action.',
    ],
    async setup(s) {
      await s.queue('bounded.drop-head', { maxLength: 5 });
      await s.queue('bounded.reject', { maxLength: 5, overflow: 'reject-publish' });
    },
    tryIt: [
      { label: '10 → drop-head', publish: { exchange: '', routingKey: 'bounded.drop-head', body: 'msg {{n}}', count: 10 } },
      { label: '10 → reject', publish: { exchange: '', routingKey: 'bounded.reject', body: 'msg {{n}}', count: 10 } },
    ],
  },
  {
    id: 'priority',
    level: 'Intermediate',
    title: '10. Priority queue',
    concept: 'With x-max-priority, higher-priority messages jump the line',
    description:
      'Declares classic queue "priority-jobs" with x-max-priority=10. No consumer is started so messages ' +
      'pile up and you can see the ordering.',
    observe: [
      'Publish 3 low-priority jobs, then 1 high-priority job.',
      'Peek: the priority-9 job is first even though it was published last.',
      'Then start a consumer with delay 1000ms and watch the delivery order in the log.',
    ],
    async setup(s) {
      await s.queue('priority-jobs', { maxPriority: 10 });
    },
    tryIt: [
      { label: '3 × priority 1', publish: { exchange: '', routingKey: 'priority-jobs', body: 'low job {{n}}', count: 3, priority: 1 } },
      { label: '1 × priority 9', publish: { exchange: '', routingKey: 'priority-jobs', body: 'URGENT job', priority: 9 } },
    ],
  },
  {
    id: 'quorum-poison',
    level: 'Intermediate',
    title: '11. Quorum queue & poison messages',
    concept: 'Quorum queues count redeliveries and dead-letter after x-delivery-limit',
    description:
      'Declares quorum queue "payments" with x-delivery-limit=3 and DLX "payments.dlx" → "payments.dlq". ' +
      'Starts "payment-worker" which rejects-with-requeue anything containing "poison". On a classic queue that ' +
      'would loop forever; the quorum queue gives up after 3 failed deliveries.',
    observe: [
      'Publish the poison payment: watch x-delivery-count climb in the log, then the message lands in payments.dlq.',
      'Peek payments.dlq: x-death reason is "delivery_limit".',
      'Switch payment-worker\'s "On fail" to nack+requeue and send another poison payment: since RabbitMQ 4.3, basic.nack does NOT count toward the delivery limit, so it loops until you stop it or switch back.',
      'Compare with a classic queue: create one, add a requeue consumer, send "poison" — classic queues have no delivery limit.',
    ],
    async setup(s) {
      await s.exchange('payments.dlx', 'fanout');
      await s.queue('payments.dlq', { queueType: 'quorum' });
      await s.bind({ exchange: 'payments.dlx', queue: 'payments.dlq' });
      await s.queue('payments', { queueType: 'quorum', deliveryLimit: 3, deadLetterExchange: 'payments.dlx' });
      await s.consumer({ name: 'payment-worker', queue: 'payments', prefetch: 1, delayMs: 700, failAction: 'requeue' });
    },
    tryIt: [
      { label: '3 good payments', publish: { exchange: '', routingKey: 'payments', body: 'payment {{n}}: ${{rand}}', count: 3 } },
      { label: 'poison payment', publish: { exchange: '', routingKey: 'payments', body: 'poison payment' } },
    ],
  },
  {
    id: 'rpc',
    level: 'Intermediate',
    title: '12. RPC (request / reply)',
    concept: 'Send a request with replyTo + correlationId; a server replies to that address',
    description:
      'Declares queue "rpc_queue" and starts an RPC-mode consumer "fib-server" that computes Fibonacci(n). ' +
      'Use the RPC panel to call it — the client uses Direct Reply-to (amq.rabbitmq.reply-to).',
    observe: [
      'Call fib(30) from the RPC panel: see the request, the server computing, and the reply in the log.',
      'Stop fib-server and call again: the request waits in rpc_queue and the client times out.',
      'Start a second RPC consumer: requests are load-balanced between servers.',
    ],
    async setup(s) {
      await s.queue('rpc_queue');
      await s.consumer({ name: 'fib-server', queue: 'rpc_queue', mode: 'rpc', prefetch: 1, delayMs: 200 });
    },
    tryIt: [],
  },
];
