// Read-only TaskMaster source for the HAL bridge.
// REST polling (/api/v1/tasks/, /api/v1/workers/) is the source of truth and diffs
// into HAL events; /ws/dashboard adds real-time logs/progress for non-terminal tasks.
// TaskMaster has no event sequence, so there is no resume: after a gap the next
// poll re-diffs current state.
import { WebSocket } from 'ws';

const CORE_ID = 'taskmaster:core';
const TERMINAL = new Set(['COMPLETED', 'FAILED']);
const STATUS = {
  PENDING: ['waiting', 'intake', 'info', 'system', 'Task pending'],
  QUEUED: ['waiting', 'intake', 'info', 'system', 'Task queued'],
  PROCESSING: ['processing', 'execute', 'info', 'system', 'Task running'],
  COMPLETED: ['completed', 'deliver', 'success', 'completion', 'Task completed'],
  FAILED: ['error', 'execute', 'critical', 'error', 'Task failed'],
  BLOCKED: ['waiting', 'context', 'warning', 'error', 'Task blocked'],
};

export function toWsUrl(base, taskIds = [], token = '') {
  const url = new URL(base);
  url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:';
  url.pathname = `${url.pathname.replace(/\/+$/, '')}/ws/dashboard`;
  if (taskIds.length) url.searchParams.set('task_ids', taskIds.join(','));
  if (token) url.searchParams.set('token', token);
  return url.toString();
}

function iso(value) {
  if (typeof value !== 'string' || !value) return Date.now();
  const withZone = /(Z|[+-]\d\d:?\d\d)$/.test(value) ? value : `${value}Z`;
  return Date.parse(withZone) || Date.now();
}

export function workerAgentId(type) {
  const key = String(type || '')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '');
  return key ? `taskmaster:${key}` : CORE_ID;
}

function registration(id, type, extra = {}) {
  const name = id === CORE_ID ? 'TaskMaster Core' : `${type} worker`;
  return {
    id,
    name,
    callsign: (id === CORE_ID ? 'TMC' : String(type).slice(0, 3)).toUpperCase(),
    role: id === CORE_ID ? 'Orchestrator · task queue' : `TaskMaster ${type} worker`,
    model: 'TaskMaster',
    workspace: 'taskmaster',
    branch: 'n/a',
    capabilities: ['tasks', 'code'],
    metrics: {
      tokensUsed: 0,
      contextWindow: 0,
      latencyMs: 0,
      tasksCompleted: 0,
      successRate: null,
      queueDepth: 0,
    },
    ...extra,
  };
}

// Stateful diffing normalizer shared by REST and websocket paths.
export function createNormalizer({ sanitize = v => String(v ?? '') } = {}) {
  const seenAgents = new Set();
  const tasks = new Map(); // task_id -> { status, progress, agentId }
  const workers = new Map(); // worker_id -> { status, task, done }

  const withAgent = (event, type) => {
    if (!seenAgents.has(event.agentId)) {
      seenAgents.add(event.agentId);
      event.agent = registration(event.agentId, type || 'core');
    }
    return event;
  };
  const short = (v, n) => sanitize(String(v ?? '')).slice(0, n);

  function task(t, { lookbackMs = 24 * 3600 * 1000, now = Date.now() } = {}) {
    if (!t?.task_id || !t.status) return [];
    const status = String(t.status).toUpperCase();
    const agentId = workerAgentId(t.worker_type);
    const progress =
      Number.isFinite(t.progress_percent) ? t.progress_percent : undefined;
    const prev = tasks.get(t.task_id);
    tasks.set(t.task_id, { status, progress, agentId });
    const updated = iso(t.updated_at);
    if (!prev && updated < now - lookbackMs) return []; // old history: skip
    if (prev && prev.status === status && prev.progress === progress) return [];
    const [state, stage, severity, kind, title] = STATUS[status] || [
      'processing',
      'execute',
      'info',
      'system',
      `Task ${short(status, 20).toLowerCase()}`,
    ];
    const errorText = status === 'FAILED' ? short(t.error, 160) : '';
    const event = {
      id: `taskmaster:task:${t.task_id}:${status}:${progress ?? ''}:${t.updated_at}`,
      agentId,
      kind,
      state,
      stage,
      severity,
      title,
      detail: errorText || `${prev ? `${prev.status} → ` : ''}${status}`,
      timestamp: updated,
      task: short(t.description, 100) || short(t.task_id, 40),
      runId: short(t.task_id, 64),
      ...(progress !== undefined ? { progress } : {}),
      ...(status === 'FAILED' || status === 'BLOCKED' ? { actionable: true } : {}),
    };
    return [withAgent(event, t.worker_type)];
  }

  function worker(w, { now = Date.now() } = {}) {
    if (!w?.worker_id) return [];
    const agentId = workerAgentId(w.worker_type);
    const status = String(w.status || 'UNKNOWN').toUpperCase();
    const current = w.current_task_id || null;
    const done = Number.isFinite(w.tasks_completed) ? w.tasks_completed : 0;
    const prev = workers.get(w.worker_id);
    workers.set(w.worker_id, { status, task: current, done });
    if (prev && prev.status === status && prev.task === current) return [];
    const offline = status === 'OFFLINE' || status === 'UNHEALTHY';
    const event = {
      id: `taskmaster:worker:${w.worker_id}:${status}:${current ?? ''}:${done}`,
      agentId,
      kind: 'system',
      state: offline ? 'offline' : current ? 'processing' : 'idle',
      stage: current ? 'execute' : 'intake',
      severity: offline ? 'warning' : 'info',
      title: `Worker ${status.toLowerCase()}`,
      detail: short(
        `${w.worker_id}${current ? ` · task ${current}` : ''}`,
        160
      ),
      timestamp: now,
      metrics: { tasksCompleted: done, queueDepth: current ? 1 : 0 },
    };
    return [withAgent(event, w.worker_type)];
  }

  // Websocket frames: {type, task_id, timestamp, data}
  function frame(msg) {
    if (!msg || typeof msg.type !== 'string') return [];
    const data = msg.data && typeof msg.data === 'object' ? msg.data : {};
    const ts = iso(msg.timestamp);
    const prev = msg.task_id ? tasks.get(msg.task_id) : undefined;
    const agentId = prev?.agentId || CORE_ID;
    const base = {
      agentId,
      timestamp: ts,
      ...(msg.task_id ? { runId: short(msg.task_id, 64) } : {}),
    };
    let event;
    switch (msg.type) {
      case 'task_log': {
        const level = String(data.log_level || 'INFO').toUpperCase();
        event = {
          ...base,
          id: `taskmaster:log:${msg.task_id}:${msg.timestamp}:${short(data.message, 24)}`,
          kind: level === 'ERROR' ? 'error' : 'thought',
          severity: level === 'ERROR' ? 'warning' : level === 'WARNING' ? 'warning' : 'trace',
          title: `Task log · ${level.toLowerCase()}`,
          detail: short(data.message, 240),
        };
        break;
      }
      case 'task_progress': {
        const progress = Number.isFinite(data.progress_percent) ? data.progress_percent : undefined;
        event = {
          ...base,
          id: `taskmaster:progress:${msg.task_id}:${progress}:${msg.timestamp}`,
          kind: 'system',
          state: 'processing',
          stage: 'execute',
          severity: 'trace',
          title: 'Task progress',
          detail: progress !== undefined ? `${progress}%` : '',
          ...(progress !== undefined ? { progress } : {}),
        };
        break;
      }
      case 'task_status': {
        const status = String(data.status || '').toUpperCase();
        const [state, stage, severity, kind, title] = STATUS[status] || [];
        if (!title || (prev && prev.status === status)) return [];
        if (msg.task_id) tasks.set(msg.task_id, { ...(prev || {}), status, agentId });
        event = {
          ...base,
          id: `taskmaster:status:${msg.task_id}:${status}:${msg.timestamp}`,
          kind,
          state,
          stage,
          severity,
          title,
          detail: data.previous_status ? `${data.previous_status} → ${status}` : status,
          ...(status === 'FAILED' || status === 'BLOCKED' ? { actionable: true } : {}),
        };
        break;
      }
      case 'worker_assigned':
        event = {
          ...base,
          id: `taskmaster:assigned:${msg.task_id}:${msg.timestamp}`,
          kind: 'system',
          state: 'processing',
          stage: 'context',
          severity: 'info',
          title: 'Worker assigned',
          detail: short(data.worker_id, 80),
        };
        break;
      default:
        return []; // task_result bodies, worker_status (REST covers), connection chatter
    }
    return [withAgent(event)];
  }

  return { task, worker, frame };
}

export function startTaskmasterSource({
  url,
  token = '',
  publish,
  sanitize,
  pollMs = 5000,
  lookbackMs = 24 * 3600 * 1000,
  log = console,
  fetchImpl = fetch,
  WebSocketImpl = WebSocket,
  minBackoffMs = 1000,
  maxBackoffMs = 30000,
}) {
  const norm = createNormalizer({ sanitize });
  const base = url.replace(/\/+$/, '');
  const headers = token ? { Authorization: `Bearer ${token}` } : {};
  let stopped = false;
  let reachable;
  let socket;
  let socketTimer;
  let backoff = minBackoffMs;
  let polling = false;
  const subscribed = new Set();

  const core = (severity, title, detail) =>
    publish({
      id: `taskmaster-conn:${Date.now()}:${severity}`,
      agentId: CORE_ID,
      kind: 'system',
      state: severity === 'success' ? 'idle' : 'offline',
      stage: 'intake',
      severity,
      title,
      detail,
      timestamp: Date.now(),
      agent: registration(CORE_ID, 'core'),
    });

  const getJson = async path => {
    const res = await fetchImpl(`${base}${path}`, {
      headers,
      signal: AbortSignal.timeout(10000),
    });
    if (!res.ok) throw new Error(`${path} → HTTP ${res.status}`);
    return res.json();
  };

  const subscribeNew = () => {
    if (socket?.readyState !== WebSocket.OPEN) return;
    const fresh = [...subscribed.values()].filter(id => !socket._subscribed?.has(id));
    if (!fresh.length) return;
    socket.send(JSON.stringify({ action: 'subscribe', task_ids: fresh }));
    for (const id of fresh) socket._subscribed.add(id);
  };

  const poll = async () => {
    if (polling || stopped) return;
    polling = true;
    try {
      const [workers, tasks] = await Promise.all([
        getJson('/api/v1/workers/'),
        getJson('/api/v1/tasks/?limit=100'),
      ]);
      if (reachable !== true) {
        reachable = true;
        core('success', 'TaskMaster connected', `Polling ${base} every ${pollMs} ms.`);
      }
      const now = Date.now();
      for (const w of workers.workers || []) for (const e of norm.worker(w, { now })) publish(e);
      for (const t of tasks.tasks || []) {
        for (const e of norm.task(t, { lookbackMs, now })) publish(e);
        const status = String(t.status || '').toUpperCase();
        if (t.task_id && !TERMINAL.has(status)) subscribed.add(t.task_id);
        else subscribed.delete(t.task_id);
      }
      subscribeNew();
    } catch (error) {
      if (reachable !== false) {
        reachable = false;
        core('warning', 'TaskMaster offline', sanitize ? sanitize(error.message) : error.message);
      }
    } finally {
      polling = false;
    }
  };

  const connectSocket = () => {
    if (stopped) return;
    socket = new WebSocketImpl(toWsUrl(base, [...subscribed].slice(0, 100), token));
    socket._subscribed = new Set(subscribed);
    socket.on('open', () => {
      backoff = minBackoffMs;
    });
    socket.on('message', (data, isBinary) => {
      if (isBinary) return;
      let msg;
      try {
        msg = JSON.parse(data.toString('utf8'));
      } catch {
        return;
      }
      if (msg?.type === 'ping') {
        socket.send(JSON.stringify({ action: 'ping' }));
        return;
      }
      for (const e of norm.frame(msg)) publish(e);
    });
    socket.on('error', error => log.error(`[hal-bridge] taskmaster ws: ${error.message}`));
    socket.on('close', () => {
      socket = undefined;
      if (stopped) return;
      socketTimer = setTimeout(connectSocket, backoff);
      socketTimer.unref?.();
      backoff = Math.min(backoff * 2, maxBackoffMs);
    });
  };

  const timer = setInterval(() => void poll(), pollMs);
  timer.unref?.();
  void poll().then(connectSocket);
  return {
    stop() {
      stopped = true;
      clearInterval(timer);
      clearTimeout(socketTimer);
      socket?.terminate?.();
    },
  };
}
