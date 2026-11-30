import assert from 'node:assert/strict';
import test from 'node:test';
import { WebSocketServer } from 'ws';
import {
  createNormalizer,
  readToken,
  startAndromedaSource,
  toStreamUrl,
} from './andromeda-source.mjs';

const wire = (seq, type, actor, payload = {}, ticket_id = 'T-1') => ({
  seq,
  schema_version: 1,
  ts: '2026-11-30T16:00:00.000000Z',
  ticket_id,
  type,
  actor,
  payload,
});

test('builds the stream url from http/ws bases and resume seq', () => {
  assert.equal(
    toStreamUrl('http://api:8000', 7),
    'ws://api:8000/events/stream?since_seq=7'
  );
  assert.equal(
    toStreamUrl('https://host/x/', 0),
    'wss://host/x/events/stream?since_seq=0'
  );
});

test('maps agent events, registers once, accumulates tokens', () => {
  const normalize = createNormalizer();
  const a = normalize(wire(1, 'agent.started', 'dev', { attempt: 1 }));
  assert.equal(a.agentId, 'andromeda:dev');
  assert.equal(a.id, 'andromeda:1');
  assert.equal(a.state, 'processing');
  assert.equal(a.agent.name, 'Dev Agent');
  const b = normalize(
    wire(2, 'agent.turn', 'dev', {
      work_item_id: 5,
      tokens: 120,
      tool_names: ['read_file', 'write_file'],
    })
  );
  assert.equal(b.agent, undefined);
  assert.equal(b.runId, 'wi-5');
  assert.equal(b.metrics.tokensUsed, 120);
  assert.match(b.detail, /tool_names=read_file,write_file/);
  const c = normalize(wire(3, 'agent.finished', 'dev', { outcome: 'done' }));
  assert.equal(c.kind, 'completion');
  assert.equal(c.metrics.tasksCompleted, 1);
});

test('failed tool, blocked agent, and approval are flagged for attention', () => {
  const normalize = createNormalizer();
  const tool = normalize(wire(1, 'agent.tool', 'qa', { name: 'run_command', ok: false }));
  assert.equal(tool.severity, 'warning');
  assert.equal(tool.tool, 'run_command');
  const blocked = normalize(wire(2, 'agent.blocked', 'system', { reason: 'budget' }));
  assert.equal(blocked.agentId, 'andromeda:core');
  assert.equal(blocked.actionable, true);
  const byKind = normalize(
    wire(4, 'work.completed', 'system', { kind: 'qa', work_item_id: 9 })
  );
  assert.equal(byKind.agentId, 'andromeda:qa');
  const lead = normalize(wire(5, 'agent.blocked', 'system', { kind: 'lead_breakdown' }));
  assert.equal(lead.agentId, 'andromeda:lead');
  const action = normalize(wire(3, 'action.requested', 'owner', { branch: 'main' }));
  assert.equal(action.kind, 'approval');
  assert.equal(action.actionable, true);
});

test('unknown types degrade to trace system events; bad input is dropped', () => {
  const normalize = createNormalizer();
  const unknown = normalize(wire(1, 'brand.new_type', 'owner'));
  assert.equal(unknown.kind, 'system');
  assert.equal(unknown.severity, 'trace');
  assert.equal(normalize(null), null);
  assert.equal(normalize({ type: 'x' }), null);
});

test('redacts secrets in detail via the supplied sanitizer', () => {
  const normalize = createNormalizer({
    sanitize: v => String(v).replace(/hunter2/g, '[REDACTED]'),
  });
  const e = normalize(wire(1, 'desk.command', 'dev', { cmd: 'echo hunter2' }));
  assert.match(e.detail, /\[REDACTED\]/);
  assert.doesNotMatch(e.detail, /hunter2/);
});

test('readToken handles raw and env-style content', async () => {
  const fs = await import('node:fs/promises');
  const os = await import('node:os');
  const path = await import('node:path');
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'hal-tok-'));
  const raw = path.join(dir, 'raw');
  const env = path.join(dir, 'env');
  await fs.writeFile(raw, 'abc123\n');
  await fs.writeFile(env, 'OTHER=1\nOWNER_TOKEN=xyz789\n');
  assert.equal(await readToken({ tokenFile: raw }), 'abc123');
  assert.equal(await readToken({ tokenFile: env }), 'xyz789');
  assert.equal(await readToken({ token: ' direct ' }), 'direct');
  assert.equal(await readToken({}), '');
  await fs.rm(dir, { recursive: true });
});

test('streams from a server with bearer auth, publishes, and resumes after drop', async () => {
  const seenAuth = [];
  const seenUrls = [];
  const server = new WebSocketServer({ port: 0, host: '127.0.0.1' });
  await new Promise(r => server.on('listening', r));
  let connections = 0;
  server.on('connection', (socket, req) => {
    seenAuth.push(req.headers.authorization);
    seenUrls.push(req.url);
    connections += 1;
    if (connections === 1) {
      socket.send(JSON.stringify(wire(1, 'agent.started', 'dev')));
      socket.send(JSON.stringify(wire(2, 'agent.turn', 'dev', { tokens: 5 })));
      setTimeout(() => socket.terminate(), 50);
    } else {
      socket.send(JSON.stringify(wire(3, 'agent.finished', 'dev')));
    }
  });
  const published = [];
  const source = startAndromedaSource({
    url: `http://127.0.0.1:${server.address().port}`,
    token: 'tok-1',
    publish: e => published.push(e),
    sanitize: v => String(v),
    lookbackMs: 10 * 365 * 24 * 3600 * 1000,
    minBackoffMs: 20,
    maxBackoffMs: 40,
    log: { error() {} },
  });
  const deadline = Date.now() + 4000;
  while (
    !published.some(e => e.id === 'andromeda:3') &&
    Date.now() < deadline
  )
    await new Promise(r => setTimeout(r, 20));
  source.stop();
  await new Promise(r => server.close(r));
  assert.ok(published.some(e => e.id === 'andromeda:3'), 'resumed event arrived');
  assert.deepEqual(new Set(seenAuth), new Set(['Bearer tok-1']));
  assert.match(seenUrls[0], /since_seq=0/);
  assert.match(seenUrls[1], /since_seq=2/);
  assert.ok(published.some(e => e.title === 'Andromeda offline'));
});
