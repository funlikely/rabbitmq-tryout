// RabbitMQ Tryout — browser UI. Plain JS, no build step.
'use strict';

const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => [...root.querySelectorAll(sel)];
const esc = (v) =>
  String(v ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const fmtRate = (r) => (r ? (r < 10 ? r.toFixed(1) : Math.round(r)) : '0');

const state = { queues: [], exchanges: [], bindings: [], consumers: [], readyScenarios: new Set() };

// ---------------------------------------------------------------------------
// API helper + toasts
// ---------------------------------------------------------------------------
async function api(method, path, body) {
  const res = await fetch(path, {
    method,
    headers: body !== undefined ? { 'content-type': 'application/json' } : {},
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(data.error ?? `${res.status} ${res.statusText}`);
  return data;
}

function toast(msg, bad = false) {
  const el = document.createElement('div');
  el.className = 'toast' + (bad ? ' bad' : '');
  el.textContent = msg;
  $('#toasts').append(el);
  setTimeout(() => el.remove(), bad ? 7000 : 3500);
}

async function run(fn, okMsg) {
  try {
    const r = await fn();
    if (okMsg) toast(typeof okMsg === 'function' ? okMsg(r) : okMsg);
    refresh();
    return r;
  } catch (err) {
    toast(err.message, true);
    throw err;
  }
}

// Turn a form into a plain object. Empty strings are dropped, checkboxes become booleans.
function formData(form) {
  const out = {};
  for (const el of form.elements) {
    if (!el.name) continue;
    if (el.type === 'checkbox') out[el.name] = el.checked;
    else if (el.value !== '') out[el.name] = el.type === 'number' ? Number(el.value) : el.value;
  }
  return out;
}

function parseJsonField(text, label) {
  if (!text) return undefined;
  try {
    return JSON.parse(text);
  } catch {
    throw new Error(`${label} must be valid JSON, e.g. {"key": "value"}`);
  }
}

// ---------------------------------------------------------------------------
// Polling /api/state
// ---------------------------------------------------------------------------
let refreshing = false;
async function refresh() {
  if (refreshing) return;
  refreshing = true;
  try {
    const s = await api('GET', '/api/state');
    Object.assign(state, s);
    setStatus(s.connection === 'connected', s.connection === 'connected'
      ? `RabbitMQ ${s.overview.rabbitmqVersion}` : s.connection);
    renderStats(s.overview);
    renderQueues();
    renderConsumers();
    renderExchanges();
    renderDatalists();
  } catch (err) {
    setStatus(false, err.message.slice(0, 80));
  } finally {
    refreshing = false;
  }
}

function setStatus(ok, text) {
  $('#status-dot').className = 'dot ' + (ok ? 'ok' : 'bad');
  $('#status-text').textContent = text;
}

function renderStats(o) {
  const items = [
    [o.totals.ready, 'ready'],
    [o.totals.unacked, 'unacked'],
    [fmtRate(o.rates.publish), 'publish/s'],
    [fmtRate(o.rates.deliver), 'deliver/s'],
    [fmtRate(o.rates.ack), 'ack/s'],
    [o.objects?.queues ?? 0, 'queues'],
    [o.objects?.consumers ?? 0, 'consumers'],
    [o.objects?.connections ?? 0, 'connections'],
  ];
  $('#stats').innerHTML = items.map(([v, l]) => `<div class="stat"><b>${esc(v)}</b><span>${l}</span></div>`).join('');
}

// ---------------------------------------------------------------------------
// Queues
// ---------------------------------------------------------------------------
const ARG_LABELS = {
  'x-message-ttl': 'ttl',
  'x-expires': 'expires',
  'x-max-length': 'max-len',
  'x-overflow': 'overflow',
  'x-dead-letter-exchange': 'dlx',
  'x-dead-letter-routing-key': 'dlrk',
  'x-max-priority': 'max-prio',
  'x-delivery-limit': 'delivery-limit',
};

function renderQueues() {
  const tbody = $('#queues-table tbody');
  if (!state.queues.length) {
    tbody.innerHTML = `<tr class="empty"><td colspan="7">No queues yet — set up a scenario or declare one.</td></tr>`;
    return;
  }
  const max = Math.max(1, ...state.queues.map((q) => q.ready + q.unacked));
  tbody.innerHTML = state.queues
    .map((q) => {
      const badges = [
        `<span class="badge ${q.type === 'quorum' ? 'quorum' : ''}">${esc(q.type)}</span>`,
        q.durable ? '<span class="badge">durable</span>' : '<span class="badge">transient</span>',
        q.autoDelete ? '<span class="badge">auto-delete</span>' : '',
        ...Object.entries(q.arguments)
          .filter(([k]) => k !== 'x-queue-type')
          .map(([k, v]) => `<span class="badge arg" title="${esc(k)}">${esc(ARG_LABELS[k] ?? k)}=${esc(v === '' ? '""' : v)}</span>`),
      ].join('');
      const pct = Math.round(((q.ready + q.unacked) / max) * 100);
      return `<tr data-queue="${esc(q.name)}">
        <td><div class="qname">${esc(q.name)}</div><div class="badges">${badges}</div>
            <div class="bar" style="width:${pct}%"></div></td>
        <td class="num big ${q.ready ? 'nz' : ''}">${q.ready}</td>
        <td class="num big unacked ${q.unacked ? 'nz' : ''}">${q.unacked}</td>
        <td class="num">${q.consumers}</td>
        <td class="num">${fmtRate(q.publishRate)}</td>
        <td class="num">${fmtRate(q.deliverRate)}</td>
        <td class="actions">
          <button class="xs" data-act="peek" title="Look at up to 20 messages without removing them">Peek</button>
          <button class="xs" data-act="get" title="basic.get one message and ack it (removes it)">Get</button>
          <button class="xs" data-act="get-reject" title="basic.get one message and reject it without requeue (dead-letters it if the queue has a DLX)">Get+Reject</button>
          <button class="xs" data-act="send" title="Prefill the publish form to send to this queue">Send…</button>
          <button class="xs" data-act="consume" title="Prefill the consumer form for this queue">Consume…</button>
          <button class="xs" data-act="purge" title="Delete all ready messages">Purge</button>
          <button class="xs danger" data-act="delete" title="Delete the queue">✕</button>
        </td>
      </tr>`;
    })
    .join('');
}

$('#queues-table').addEventListener('click', async (e) => {
  const btn = e.target.closest('button[data-act]');
  if (!btn) return;
  const name = btn.closest('tr').dataset.queue;
  const q = encodeURIComponent(name);
  switch (btn.dataset.act) {
    case 'peek': {
      const msgs = await run(() => api('POST', `/api/queues/${q}/peek`, { count: 20 }));
      showMessages(`Peek: ${name}`, msgs, 'Peeked messages were requeued, so they are now marked redelivered.');
      break;
    }
    case 'get': {
      const msgs = await run(() => api('POST', `/api/queues/${q}/get`, { count: 1, mode: 'ack' }));
      showMessages(`Get (acked): ${name}`, msgs, 'This message was removed from the queue.');
      break;
    }
    case 'get-reject': {
      const msgs = await run(() => api('POST', `/api/queues/${q}/get`, { count: 1, mode: 'reject' }));
      showMessages(`Get + reject: ${name}`, msgs, 'Rejected with requeue=false — dead-lettered if the queue has a DLX, otherwise dropped.');
      break;
    }
    case 'send': {
      const f = $('#publish-form');
      f.exchange.value = '';
      f.routingKey.value = name;
      f.body.focus();
      f.scrollIntoView({ behavior: 'smooth', block: 'center' });
      break;
    }
    case 'consume': {
      const f = $('#consumer-form');
      f.queue.value = name;
      f.name.focus();
      f.scrollIntoView({ behavior: 'smooth', block: 'center' });
      break;
    }
    case 'purge':
      run(() => api('POST', `/api/queues/${q}/purge`), (r) => `Purged ${r.messageCount} message(s) from ${name}`);
      break;
    case 'delete':
      if (confirm(`Delete queue "${name}" and all its messages?`)) {
        run(() => api('DELETE', `/api/queues/${q}`), `Deleted queue ${name}`);
      }
      break;
  }
});

// ---------------------------------------------------------------------------
// Message viewer
// ---------------------------------------------------------------------------
function showMessages(title, msgs, note) {
  $('#msg-title').textContent = `${title} — ${msgs.length} message(s)`;
  const body = msgs.length
    ? msgs
        .map((m, i) => {
          const props = m.properties ?? {};
          const headers = props.headers ?? {};
          let payload = m.payload;
          if (m.payload_encoding === 'string') {
            try { payload = JSON.stringify(JSON.parse(payload), null, 2); } catch { /* not JSON */ }
          }
          const meta = [
            `<span class="badge">#${i + 1}</span>`,
            `<span class="badge">exchange=${esc(m.exchange || '""')}</span>`,
            `<span class="badge">routing_key=${esc(m.routing_key)}</span>`,
            m.redelivered ? '<span class="badge arg">redelivered</span>' : '',
            props.priority !== undefined ? `<span class="badge arg">priority=${esc(props.priority)}</span>` : '',
            props.expiration ? `<span class="badge arg">expiration=${esc(props.expiration)}</span>` : '',
            props.delivery_mode === 2 ? '<span class="badge">persistent</span>' : '',
            headers['x-death'] ? '<span class="badge quorum">dead-lettered</span>' : '',
            `<span class="badge">${esc(m.payload_bytes)} bytes</span>`,
          ].join('');
          return `<div class="msg"><div class="msg-meta">${meta}</div><pre>${esc(payload)}</pre>
            <details ${headers['x-death'] ? 'open' : ''}><summary>properties &amp; headers</summary><pre>${esc(JSON.stringify(props, null, 2))}</pre></details></div>`;
        })
        .join('')
    : '<p class="muted">The queue is empty.</p>';
  $('#msg-body').innerHTML = (note ? `<p class="muted small">${esc(note)}</p>` : '') + body;
  $('#msg-dialog').showModal();
}
$('#msg-close').addEventListener('click', () => $('#msg-dialog').close());
$('#msg-dialog').addEventListener('click', (e) => { if (e.target.id === 'msg-dialog') e.target.close(); });

// ---------------------------------------------------------------------------
// Consumers
// ---------------------------------------------------------------------------
function renderConsumers() {
  const tbody = $('#consumers-table tbody');
  if (tbody.contains(document.activeElement)) return; // don't clobber an inline edit in progress
  if (!state.consumers.length) {
    tbody.innerHTML = `<tr class="empty"><td colspan="13">No consumers running. Start one with the form, or a scenario.</td></tr>`;
    return;
  }
  tbody.innerHTML = state.consumers
    .map((c) => {
      const st = c.status.startsWith('cancel') ? 'cancelled' : c.status;
      return `<tr data-id="${c.id}">
        <td><b>${esc(c.name)}</b>${c.mode === 'rpc' ? ' <span class="badge quorum">rpc</span>' : ''}${c.autoAck ? ' <span class="badge arg">auto-ack</span>' : ''}</td>
        <td class="mono">${esc(c.queue)}</td>
        <td class="num">${c.prefetch}</td>
        <td><input class="inline" type="number" min="0" data-field="delayMs" value="${c.delayMs}" /></td>
        <td><input class="inline" type="number" min="0" max="1" step="0.05" data-field="failRate" value="${c.failRate}" /></td>
        <td><select class="inline" data-field="failAction">
              ${[['requeue', 'reject+requeue'], ['nack-requeue', 'nack+requeue'], ['dead-letter', 'dead-letter']]
                .map(([v, l]) => `<option value="${v}" ${c.failAction === v ? 'selected' : ''}>${l}</option>`).join('')}
            </select></td>
        <td class="num">${c.stats.received}</td>
        <td class="num">${c.stats.acked}</td>
        <td class="num">${c.stats.requeued}</td>
        <td class="num">${c.stats.deadLettered}</td>
        <td class="num">${c.inFlight}</td>
        <td class="st-${esc(st)}" title="${esc(c.error ?? '')}">${esc(c.status)}</td>
        <td><button class="xs danger" data-act="stop">Stop</button></td>
      </tr>`;
    })
    .join('');
}

$('#consumers-table').addEventListener('change', (e) => {
  const field = e.target.dataset.field;
  if (!field) return;
  const id = e.target.closest('tr').dataset.id;
  const value = e.target.type === 'number' ? Number(e.target.value) : e.target.value;
  run(() => api('PATCH', `/api/consumers/${id}`, { [field]: value }), `Updated ${field}`);
  e.target.blur();
});

$('#consumers-table').addEventListener('click', (e) => {
  const btn = e.target.closest('button[data-act=stop]');
  if (!btn) return;
  run(() => api('DELETE', `/api/consumers/${btn.closest('tr').dataset.id}`), 'Consumer stopped');
});

$('#stop-all-btn').addEventListener('click', () => run(() => api('DELETE', '/api/consumers'), 'All consumers stopped'));

$('#consumer-form').addEventListener('submit', (e) => {
  e.preventDefault();
  const d = formData(e.target);
  run(() => api('POST', '/api/consumers', d), (c) => `Started ${c.name} on ${c.queue}`);
});

// ---------------------------------------------------------------------------
// Exchanges & bindings
// ---------------------------------------------------------------------------
function renderExchanges() {
  const showBuiltin = $('#show-builtin').checked;
  const list = state.exchanges.filter((x) => showBuiltin || (x.name !== '' && !x.name.startsWith('amq.')));
  const el = $('#exchanges');
  if (!list.length) {
    el.innerHTML = `<p class="muted small">No custom exchanges yet. Queues still work through the <b>default exchange</b> (""), which routes by queue name — tick "show built-in" to see it.</p>`;
    return;
  }
  el.innerHTML = list
    .map((x) => {
      const bindings = state.bindings.filter((b) => b.source === x.name);
      const isBuiltin = x.name === '' || x.name.startsWith('amq.');
      const ae = x.arguments['alternate-exchange'];
      const bHtml = x.name === ''
        ? `<div class="no-bindings">Implicitly bound to every queue, with routing key = queue name.</div>`
        : bindings.length
          ? bindings
              .map((b) => {
                const key = Object.keys(b.arguments).length
                  ? Object.entries(b.arguments).map(([k, v]) => `${k}=${v}`).join(', ')
                  : b.routingKey === '' ? '(empty key)' : b.routingKey;
                return `<div class="binding" data-binding='${esc(JSON.stringify(b))}'>
                  <span class="arrow">→</span><span class="key">${esc(key)}</span><span class="arrow">→</span>
                  <span class="dest">${b.destinationType === 'exchange' ? 'exchange ' : ''}${esc(b.destination)}</span>
                  <button class="xs" data-act="unbind" title="Remove this binding">unbind</button>
                </div>`;
              })
              .join('')
          : `<div class="no-bindings">No bindings — messages published here are dropped (or returned if mandatory).</div>`;
      return `<div class="exchange" data-exchange="${esc(x.name)}">
        <div class="exchange-head">
          <div><span class="name">${esc(x.name || '(default "")')}</span> <span class="etype ${esc(x.type)}">${esc(x.type)}</span>
            ${x.durable ? '' : '<span class="badge">transient</span>'}${x.internal ? '<span class="badge">internal</span>' : ''}
            ${ae ? `<span class="badge arg">alternate-exchange=${esc(ae)}</span>` : ''}</div>
          <div>
            <button class="xs" data-act="send" title="Prefill the publish form">Send…</button>
            <button class="xs" data-act="bind" title="Prefill the binding form">Bind…</button>
            ${isBuiltin ? '' : '<button class="xs danger" data-act="delete">✕</button>'}
          </div>
        </div>
        ${bHtml}
      </div>`;
    })
    .join('');
}
$('#show-builtin').addEventListener('change', renderExchanges);

$('#exchanges').addEventListener('click', (e) => {
  const btn = e.target.closest('button[data-act]');
  if (!btn) return;
  const ex = btn.closest('.exchange').dataset.exchange;
  switch (btn.dataset.act) {
    case 'send': {
      const f = $('#publish-form');
      f.exchange.value = ex;
      f.routingKey.value = '';
      f.routingKey.focus();
      f.scrollIntoView({ behavior: 'smooth', block: 'center' });
      break;
    }
    case 'bind': {
      selectTab('declare', 'binding');
      const f = $('#binding-form');
      f.exchange.value = ex;
      f.destination.focus();
      f.scrollIntoView({ behavior: 'smooth', block: 'center' });
      break;
    }
    case 'delete':
      if (confirm(`Delete exchange "${ex}"?`)) run(() => api('DELETE', `/api/exchanges/${encodeURIComponent(ex)}`), `Deleted exchange ${ex}`);
      break;
    case 'unbind': {
      const b = JSON.parse(btn.closest('.binding').dataset.binding);
      const body = { exchange: b.source, routingKey: b.routingKey, arguments: b.arguments };
      body[b.destinationType === 'exchange' ? 'destinationExchange' : 'queue'] = b.destination;
      run(() => api('DELETE', '/api/bindings', body), 'Binding removed');
      break;
    }
  }
});

function renderDatalists() {
  $('#queue-names').innerHTML = state.queues.map((q) => `<option value="${esc(q.name)}">`).join('');
  $('#exchange-names').innerHTML = state.exchanges
    .filter((x) => x.name)
    .map((x) => `<option value="${esc(x.name)}">${esc(x.type)}</option>`)
    .join('');
}

// ---------------------------------------------------------------------------
// Tabs
// ---------------------------------------------------------------------------
function selectTab(group, tab) {
  $$(`[data-tabs="${group}"] button`).forEach((b) => b.classList.toggle('active', b.dataset.tab === tab));
  $$(`[data-tab-panel^="${group}:"]`).forEach((p) => p.classList.toggle('hidden', p.dataset.tabPanel !== `${group}:${tab}`));
}
$$('[data-tabs]').forEach((t) =>
  t.addEventListener('click', (e) => {
    const b = e.target.closest('button[data-tab]');
    if (b) selectTab(t.dataset.tabs, b.dataset.tab);
  })
);

// ---------------------------------------------------------------------------
// Publish / declare / bind / RPC forms
// ---------------------------------------------------------------------------
function publishResultHtml(r) {
  const parts = [`<span class="ok">✓ ${r.confirmed} confirmed by broker</span>`];
  if (r.returned) parts.push(`<span class="warn">↩ ${r.returned} returned (unroutable: ${esc(r.returns[0]?.replyText ?? '')})</span>`);
  if (r.nacked) parts.push(`<span class="bad">✗ ${r.nacked} NACKed (rejected by broker)</span>`);
  if (!r.returned && !r.nacked) parts.push(`${r.routed} routed`);
  return parts.join(' · ');
}

async function doPublish(payload) {
  const out = $('#publish-result');
  try {
    const r = await api('POST', '/api/publish', payload);
    out.innerHTML = publishResultHtml(r);
    refresh();
    return r;
  } catch (err) {
    out.innerHTML = `<span class="bad">${esc(err.message)}</span>`;
    toast(err.message, true);
  }
}

$('#publish-form').addEventListener('submit', (e) => {
  e.preventDefault();
  const d = formData(e.target);
  try {
    d.headers = parseJsonField(d.headers, 'Headers');
  } catch (err) {
    return toast(err.message, true);
  }
  d.exchange ??= '';
  d.routingKey ??= '';
  d.body ??= '';
  doPublish(d);
});

function fillPublishForm(p) {
  const f = $('#publish-form');
  f.exchange.value = p.exchange ?? '';
  f.routingKey.value = p.routingKey ?? '';
  f.body.value = typeof p.body === 'string' ? p.body : JSON.stringify(p.body ?? '');
  f.count.value = p.count ?? 1;
  f.priority.value = p.priority ?? '';
  f.expiration.value = p.expiration ?? '';
  f.headers.value = p.headers ? JSON.stringify(p.headers) : '';
  f.persistent.checked = p.persistent ?? true;
  f.mandatory.checked = p.mandatory ?? true;
}

$('#queue-form').addEventListener('submit', (e) => {
  e.preventDefault();
  const d = formData(e.target);
  run(() => api('POST', '/api/queues', d), (r) => `Declared queue ${r.queue}`);
});

$('#exchange-form').addEventListener('submit', (e) => {
  e.preventDefault();
  const d = formData(e.target);
  run(() => api('POST', '/api/exchanges', d), (r) => `Declared ${r.type} exchange ${r.exchange}`);
});

function bindingBody(form) {
  const d = formData(form);
  const body = { exchange: d.exchange, routingKey: d.routingKey ?? '', arguments: parseJsonField(d.arguments, 'Arguments') ?? {} };
  body[d.destType === 'exchange' ? 'destinationExchange' : 'queue'] = d.destination;
  return body;
}
$('#binding-form').addEventListener('submit', (e) => {
  e.preventDefault();
  try {
    const body = bindingBody(e.target);
    run(() => api('POST', '/api/bindings', body), 'Binding created');
  } catch (err) { toast(err.message, true); }
});
$('#unbind-btn').addEventListener('click', () => {
  try {
    const body = bindingBody($('#binding-form'));
    run(() => api('DELETE', '/api/bindings', body), 'Binding removed');
  } catch (err) { toast(err.message, true); }
});
$('#binding-form').destType.addEventListener('change', (e) => {
  $('#binding-form').destination.setAttribute('list', e.target.value === 'queue' ? 'queue-names' : 'exchange-names');
});

$('#rpc-form').addEventListener('submit', async (e) => {
  e.preventDefault();
  const d = formData(e.target);
  const out = $('#rpc-result');
  out.innerHTML = '<span class="muted">waiting for reply…</span>';
  try {
    const r = await api('POST', '/api/rpc', d);
    out.innerHTML = `<span class="ok">fib(${esc(r.n)}) = <b>${esc(r.result)}</b></span> in ${r.elapsedMs} ms <span class="muted">(correlationId ${esc(r.correlationId.slice(0, 8))}…)</span>`;
  } catch (err) {
    out.innerHTML = `<span class="bad">${esc(err.message)}</span>`;
  }
});

$('#reset-btn').addEventListener('click', () => {
  if (!confirm('Stop all consumers and delete ALL queues and custom exchanges?')) return;
  state.readyScenarios.clear();
  renderScenarios();
  run(() => api('POST', '/api/reset'), (r) => `Reset: deleted ${r.deletedQueues} queues, ${r.deletedExchanges} exchanges`);
});

// ---------------------------------------------------------------------------
// Scenarios
// ---------------------------------------------------------------------------
let scenarios = [];
async function loadScenarios() {
  scenarios = await api('GET', '/api/scenarios');
  renderScenarios();
}

function renderScenarios() {
  $('#scenarios').innerHTML = scenarios
    .map((s) => {
      const ready = state.readyScenarios.has(s.id);
      const tries = s.tryIt
        .map((t, i) => `<button class="xs try" data-act="try" data-i="${i}" title="Publish now (shift-click to just prefill the form)">▶ ${esc(t.label)}</button>`)
        .join('');
      return `<div class="scenario ${ready ? 'ready' : ''}" data-id="${esc(s.id)}">
        <div class="title"><b>${esc(s.title)}</b><span class="level ${esc(s.level)}">${esc(s.level)}</span></div>
        <div class="concept">${esc(s.concept)}</div>
        <details><summary>What to do &amp; observe</summary>
          <p>${esc(s.description)}</p>
          <ul>${s.observe.map((o) => `<li>${esc(o)}</li>`).join('')}</ul>
        </details>
        <div class="actions">
          <button class="xs ${ready ? '' : 'primary'}" data-act="setup">${ready ? '✓ Set up again' : 'Set up'}</button>
          ${tries}
        </div>
      </div>`;
    })
    .join('');
}

$('#scenarios').addEventListener('click', async (e) => {
  const btn = e.target.closest('button[data-act]');
  if (!btn) return;
  const id = btn.closest('.scenario').dataset.id;
  const s = scenarios.find((x) => x.id === id);
  if (btn.dataset.act === 'setup') {
    btn.disabled = true;
    try {
      await run(() => api('POST', `/api/scenarios/${id}`), `${s.title} is ready`);
      state.readyScenarios.add(id);
      renderScenarios();
      if (s.tryIt[0]) fillPublishForm(s.tryIt[0].publish);
    } finally {
      btn.disabled = false;
    }
  } else if (btn.dataset.act === 'try') {
    const t = s.tryIt[Number(btn.dataset.i)];
    fillPublishForm(t.publish);
    if (!e.shiftKey) doPublish(t.publish);
  }
});

// ---------------------------------------------------------------------------
// Live event log (Server-Sent Events)
// ---------------------------------------------------------------------------
let paused = false;
const MAX_LOG = 500;

function logMatchesFilter(type) {
  const f = $('#log-filter').value;
  return !f || f.split(',').includes(type);
}

function appendEvent(ev) {
  const log = $('#log');
  const atBottom = log.scrollHeight - log.scrollTop - log.clientHeight < 30;
  const row = document.createElement('div');
  row.className = `ev t-${ev.type}`;
  row.dataset.type = ev.type;
  row.title = Object.keys(ev.detail ?? {}).length ? JSON.stringify(ev.detail, null, 2) : '';
  row.innerHTML = `<span class="ts">${esc(new Date(ev.ts).toLocaleTimeString())}</span><span class="type">${esc(ev.type)}</span><span class="msg">${esc(ev.summary)}</span>`;
  if (!logMatchesFilter(ev.type)) row.classList.add('hidden');
  log.append(row);
  while (log.children.length > MAX_LOG) log.firstChild.remove();
  if (atBottom && !paused) log.scrollTop = log.scrollHeight;
}

const pending = [];
const es = new EventSource('/api/events');
es.onmessage = (m) => {
  const ev = JSON.parse(m.data);
  if (paused) pending.push(ev);
  else appendEvent(ev);
};

$('#log-pause').addEventListener('click', (e) => {
  paused = !paused;
  e.target.textContent = paused ? `Resume` : 'Pause';
  if (!paused) {
    pending.splice(0).forEach(appendEvent);
    $('#log').scrollTop = $('#log').scrollHeight;
  }
});
$('#log-clear').addEventListener('click', () => { $('#log').innerHTML = ''; });
$('#log-filter').addEventListener('change', () => {
  $$('#log .ev').forEach((r) => r.classList.toggle('hidden', !logMatchesFilter(r.dataset.type)));
});

// ---------------------------------------------------------------------------
// Boot
// ---------------------------------------------------------------------------
$('#mgmt-link').href = `${location.protocol}//${location.hostname}:15672`;
loadScenarios().catch((err) => toast(err.message, true));
refresh();
setInterval(refresh, 1500);
