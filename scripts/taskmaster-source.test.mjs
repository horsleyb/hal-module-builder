import assert from 'node:assert/strict';
import http from 'node:http';
import test from 'node:test';
import { WebSocketServer } from 'ws';
import {
  createNormalizer,
  startTaskmasterSource,
  toWsUrl,
  workerAgentId,
} from './taskmaster-source.mjs';

const NOW = Date.parse('2026-11-30T18:00:00Z');
const task = (over = {}) => ({
  task_id: 't-1',
  status: 'PENDING',
  worker_type: 'OPENCODE',
  description: 'Fix the bug',
  updated_at: '2026-11-30T17:59:00Z',
  ...over,
});

test('builds ws url and worker agent ids', () => {
  assert.equal(
    toWsUrl('http://10.0.0.1', ['a', 'b'], 'tk'),
    'ws://10.0.0.1/ws/dashboard?task_ids=a%2Cb&token=tk'
  );
  assert.equal(workerAgentId('REALITY_LOOP'), 'taskmaster:reality-loop');
  assert.equal(workerAgentId(''), 'taskmaster:core');
});

test('diffs task status, registers agent once, flags failures', () => {
  const n = createNormalizer();
  const a = n.task(task(), { now: NOW });
  assert.equal(a.length, 1);
  assert.equal(a[0].agentId, 'taskmaster:opencode');
  assert.equal(a[0].state, 'waiting');
  assert.equal(a[0].agent.name, 'OPENCODE worker');
  assert.deepEqual(n.task(task(), { now: NOW }), []); // unchanged
  const b = n.task(task({ status: 'PROCESSING', progress_percent: 40 }), { now: NOW });
  assert.equal(b[0].state, 'processing');
  assert.equal(b[0].progress, 40);
  assert.equal(b[0].agent, undefined);
  const c = n.task(task({ status: 'FAILED', error: 'boom' }), { now: NOW });
  assert.equal(c[0].severity, 'critical');
  assert.equal(c[0].actionable, true);
  assert.match(c[0].detail, /boom/);
});

test('skips tasks older than lookback on first sight only', () => {
  const n = createNormalizer();
  const old = task({ updated_at: '2026-10-09T00:00:00Z', status: 'COMPLETED' });
  assert.deepEqual(n.task(old, { now: NOW }), []);
  const changed = n.task({ ...old, status: 'FAILED' }, { now: NOW });
  assert.equal(changed.length, 1); // a known task that changes is always reported
});

test('workers: online/offline and current task, metrics', () => {
  const n = createNormalizer();
  const w = { worker_id: 'w1', worker_type: 'CLAUDE', status: 'ONLINE', current_task_id: null, tasks_completed: 3 };
  const a = n.worker(w, { now: NOW });
  assert.equal(a[0].state, 'idle');
  assert.equal(a[0].metrics.tasksCompleted, 3);
  assert.deepEqual(n.worker(w, { now: NOW }), []);
  const busy = n.worker({ ...w, current_task_id: 't-9' }, { now: NOW });
  assert.equal(busy[0].state, 'processing');
  const off = n.worker({ ...w, status: 'OFFLINE' }, { now: NOW });
  assert.equal(off[0].severity, 'warning');
});

test('websocket frames: log, progress, status dedupe, unknown ignored', () => {
  const n = createNormalizer();
  n.task(task({ status: 'PROCESSING' }), { now: NOW });
  const log = n.frame({ type: 'task_log', task_id: 't-1', timestamp: '2026-11-30T18:00:01', data: { log_level: 'ERROR', message: 'bad thing' } });
  assert.equal(log[0].severity, 'warning');
  assert.equal(log[0].agentId, 'taskmaster:opencode');
  assert.equal(log[0].timestamp, Date.parse('2026-11-30T18:00:01Z'));
  const prog = n.frame({ type: 'task_progress', task_id: 't-1', timestamp: '2026-11-30T18:00:02', data: { progress_percent: 70 } });
  assert.equal(prog[0].progress, 70);
  assert.deepEqual(n.frame({ type: 'task_status', task_id: 't-1', data: { status: 'PROCESSING' } }), []);
  const done = n.frame({ type: 'task_status', task_id: 't-1', timestamp: '2026-11-30T18:00:03', data: { status: 'COMPLETED', previous_status: 'PROCESSING' } });
  assert.equal(done[0].kind, 'completion');
  assert.deepEqual(n.frame({ type: 'task_result', task_id: 't-1', data: { result: 'secret' } }), []);
  assert.deepEqual(n.frame({ type: 'connected' }), []);
});

test('redacts task text via the sanitizer and never relays result bodies', () => {
  const n = createNormalizer({ sanitize: v => String(v).replace(/hunter2/g, '[REDACTED]') });
  const [e] = n.task(task({ description: 'use hunter2 to login', result: 'hunter2' }), { now: NOW });
  assert.doesNotMatch(JSON.stringify(e), /hunter2/);
});

test('polls REST, publishes diffs, reports offline then connected', async () => {
  let tasks = [task()];
  let healthy = false;
  const server = http.createServer((req, res) => {
    if (!healthy) {
      res.writeHead(503).end();
      return;
    }
    res.setHeader('content-type', 'application/json');
    if (req.url.startsWith('/api/v1/workers/'))
      res.end(JSON.stringify({ workers: [{ worker_id: 'w1', worker_type: 'OPENCODE', status: 'ONLINE', current_task_id: null }] }));
    else if (req.url.startsWith('/api/v1/tasks/'))
      res.end(JSON.stringify({ tasks, total: tasks.length }));
    else res.writeHead(404).end();
  });
  const wss = new WebSocketServer({ server, path: '/ws/dashboard' });
  const got = [];
  wss.on('connection', socket => {
    socket.send(JSON.stringify({ type: 'connected', data: {} }));
    socket.on('message', d => got.push(JSON.parse(d.toString())));
    setTimeout(
      () => socket.send(JSON.stringify({ type: 'task_log', task_id: 't-1', timestamp: new Date().toISOString(), data: { log_level: 'INFO', message: 'working' } })),
      100
    );
  });
  await new Promise(r => server.listen(0, '127.0.0.1', r));
  const published = [];
  const source = startTaskmasterSource({
    url: `http://127.0.0.1:${server.address().port}`,
    publish: e => published.push(e),
    sanitize: v => String(v),
    pollMs: 50,
    lookbackMs: 10 * 365 * 24 * 3600 * 1000,
    minBackoffMs: 20,
    log: { error() {} },
  });
  const waitFor = async (fn, ms = 4000) => {
    const end = Date.now() + ms;
    while (!fn() && Date.now() < end) await new Promise(r => setTimeout(r, 20));
    return fn();
  };
  assert.ok(await waitFor(() => published.some(e => e.title === 'TaskMaster offline')));
  healthy = true;
  assert.ok(await waitFor(() => published.some(e => e.title === 'TaskMaster connected')));
  assert.ok(await waitFor(() => published.some(e => e.title === 'Task pending')));
  tasks = [task({ status: 'PROCESSING', updated_at: new Date().toISOString() })];
  assert.ok(await waitFor(() => published.some(e => e.title === 'Task running')));
  assert.ok(await waitFor(() => published.some(e => e.title === 'Task log · info')));
  source.stop();
  await new Promise(r => { wss.close(); server.close(r); });
  assert.equal(published.filter(e => e.title === 'Task pending').length, 1);
});
