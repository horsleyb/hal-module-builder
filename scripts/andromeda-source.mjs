// Read-only Andromeda source for the HAL bridge.
// Follows Andromeda's resumable /events/stream websocket and maps each wire event
// ({seq, ts, ticket_id, type, actor, payload}) onto HAL's AgentEvent shape.
import { promises as fs } from 'node:fs';
import { WebSocket } from 'ws';

const AGENT_ACTORS = new Set(['dev', 'lead', 'qa', 'tester', 'pmo']);
const CORE_ID = 'andromeda:core';
const SCALAR = new Set(['string', 'number', 'boolean']);

export function toStreamUrl(base, sinceSeq = 0) {
  const url = new URL(base);
  if (url.protocol === 'http:') url.protocol = 'ws:';
  else if (url.protocol === 'https:') url.protocol = 'wss:';
  url.pathname = `${url.pathname.replace(/\/+$/, '')}/events/stream`;
  url.searchParams.set('since_seq', String(Math.max(0, sinceSeq | 0)));
  return url.toString();
}

// Accepts a raw token file (Docker secret) or an env-style file with OWNER_TOKEN=.
export async function readToken({ token, tokenFile } = {}) {
  if (token) return token.trim();
  if (!tokenFile) return '';
  const text = (await fs.readFile(tokenFile, 'utf8')).trim();
  const line = text.split(/\r?\n/).find(l => /^OWNER_TOKEN=/.test(l));
  return (line ? line.slice('OWNER_TOKEN='.length) : text).trim();
}

// Work-item kinds ("dev", "qa", "lead_breakdown", ...) identify the agent when the
// event's actor is "system"/"owner".
function agentIdFor(actor, payload) {
  if (AGENT_ACTORS.has(actor)) return `andromeda:${actor}`;
  const kind = typeof payload?.kind === 'string' ? payload.kind : '';
  const role = kind.startsWith('lead') ? 'lead' : kind;
  return AGENT_ACTORS.has(role) ? `andromeda:${role}` : CORE_ID;
}

function registrationFor(id) {
  const actor = id === CORE_ID ? 'core' : id.slice('andromeda:'.length);
  const names = {
    core: ['Andromeda Core', 'ANDR', 'Orchestrator · tickets, gates, desks'],
    dev: ['Dev Agent', 'DEV', 'Developer agent'],
    lead: ['Lead Agent', 'LEAD', 'Lead / breakdown agent'],
    qa: ['QA Agent', 'QA', 'Quality assurance agent'],
    tester: ['Tester Agent', 'TST', 'Tester agent'],
    pmo: ['PMO', 'PMO', 'Sizing and routing'],
  };
  const [name, callsign, role] = names[actor];
  return {
    id,
    name,
    callsign,
    role,
    model: 'Andromeda',
    workspace: 'andromeda',
    branch: 'n/a',
    capabilities: ['tickets', 'tools', 'code'],
    metrics: {
      tokensUsed: 0,
      contextWindow: 0,
      latencyMs: 0,
      tasksCompleted: 0,
      successRate: null,
      queueDepth: 0,
    },
  };
}

// event type -> [kind, state, stage, severity, title, actionable]
const MAP = {
  'agent.started': ['system', 'processing', 'execute', 'info', 'Agent started'],
  'agent.turn': ['thought', 'thinking', 'reason', 'trace', 'Agent turn'],
  'agent.tool': ['tool', 'processing', 'execute', 'info', 'Tool call'],
  'agent.finished': ['completion', 'completed', 'deliver', 'success', 'Agent finished'],
  'agent.blocked': ['error', 'error', 'execute', 'warning', 'Agent blocked', true],
  'agent.failed': ['error', 'error', 'execute', 'critical', 'Agent failed', true],
  'agent.resumed': ['system', 'processing', 'context', 'info', 'Agent resumed'],
  'agent.role_not_ready': ['error', 'offline', 'intake', 'warning', 'Agent role not ready'],
  'ticket.created': ['system', 'waiting', 'intake', 'info', 'Ticket created'],
  'ticket.sized': ['message', 'processing', 'context', 'info', 'Ticket sized'],
  'ticket.state_changed': ['system', 'processing', 'execute', 'info', 'Ticket state changed'],
  'ticket.blocked': ['error', 'waiting', 'execute', 'warning', 'Ticket blocked', true],
  'ticket.unblocked': ['system', 'processing', 'execute', 'info', 'Ticket unblocked'],
  'ticket.budget_exceeded': ['error', 'error', 'execute', 'critical', 'Budget exceeded', true],
  'ticket.children_complete': ['completion', 'completed', 'verify', 'success', 'Child tickets complete'],
  'ticket.tokens_charged': ['system', 'processing', 'execute', 'trace', 'Tokens charged'],
  'pmo.sized': ['message', 'processing', 'reason', 'info', 'PMO sized ticket'],
  'pmo.sizing_failed': ['error', 'error', 'reason', 'warning', 'PMO sizing failed', true],
  'pmo.recovered': ['system', 'processing', 'reason', 'info', 'PMO recovered'],
  'gate.passed': ['message', 'processing', 'verify', 'success', 'Gate passed'],
  'gate.failed': ['error', 'error', 'verify', 'warning', 'Gate failed', true],
  'gate.malformed': ['error', 'error', 'verify', 'warning', 'Gate malformed'],
  'breakdown.proposed': ['approval', 'waiting', 'reason', 'warning', 'Breakdown awaiting approval', true],
  'breakdown.approved': ['approval', 'processing', 'reason', 'success', 'Breakdown approved'],
  'breakdown.rejected': ['approval', 'waiting', 'reason', 'warning', 'Breakdown rejected'],
  'action.requested': ['approval', 'waiting', 'deliver', 'warning', 'Action awaiting approval', true],
  'action.approved': ['approval', 'processing', 'deliver', 'success', 'Action approved'],
  'action.denied': ['approval', 'waiting', 'deliver', 'warning', 'Action denied'],
  'action.executed': ['completion', 'completed', 'deliver', 'success', 'Action executed'],
  'git.pushed': ['completion', 'completed', 'deliver', 'success', 'Git push succeeded'],
  'git.push_failed': ['error', 'error', 'deliver', 'warning', 'Git push failed', true],
  'merge.completed': ['completion', 'processing', 'deliver', 'success', 'Merge completed'],
  'merge.conflict': ['error', 'waiting', 'verify', 'warning', 'Merge conflict', true],
  'desk.started': ['system', 'processing', 'context', 'info', 'Desk started'],
  'desk.stopped': ['system', 'idle', 'deliver', 'info', 'Desk stopped'],
  'desk.removed': ['system', 'idle', 'deliver', 'trace', 'Desk removed'],
  'desk.failed': ['error', 'error', 'execute', 'warning', 'Desk failed', true],
  'desk.command': ['tool', 'processing', 'execute', 'trace', 'Desk command'],
  'desk.file_edited': ['tool', 'processing', 'execute', 'trace', 'File edited'],
  'desk.file_written': ['tool', 'processing', 'execute', 'trace', 'File written'],
  'work.queued': ['system', 'waiting', 'intake', 'trace', 'Work queued'],
  'work.completed': ['system', 'completed', 'deliver', 'trace', 'Work completed'],
};

function detailFrom(payload, sanitize) {
  if (!payload || typeof payload !== 'object') return '';
  const parts = [];
  for (const [key, value] of Object.entries(payload)) {
    if (SCALAR.has(typeof value)) parts.push(`${key}=${value}`);
    else if (Array.isArray(value) && value.every(v => SCALAR.has(typeof v)))
      parts.push(`${key}=${value.slice(0, 8).join(',')}`);
    if (parts.length >= 6) break;
  }
  return sanitize(parts.join(' · '));
}

// Stateful: tracks per-agent token totals, completions and first-seen registration.
export function createNormalizer({ sanitize = v => String(v ?? '') } = {}) {
  const agents = new Map();
  return function normalize(wire) {
    if (!wire || typeof wire.seq !== 'number' || typeof wire.type !== 'string')
      return null;
    const payload =
      wire.payload && typeof wire.payload === 'object' ? wire.payload : {};
    const agentId = agentIdFor(wire.actor, payload);
    const known = agents.has(agentId);
    const stats = agents.get(agentId) || { tokens: 0, done: 0 };
    agents.set(agentId, stats);

    const [kind, state, stage, severity, title, actionable] = MAP[wire.type] || [
      'system',
      undefined,
      undefined,
      'trace',
      sanitize(wire.type),
    ];
    const tokens = Number.isFinite(payload.tokens) ? payload.tokens : 0;
    stats.tokens += tokens;
    if (kind === 'completion') stats.done += 1;
    const ok = payload.ok !== false;
    const event = {
      id: `andromeda:${wire.seq}`,
      agentId,
      kind,
      ...(state ? { state } : {}),
      ...(stage ? { stage } : {}),
      severity: wire.type === 'agent.tool' && !ok ? 'warning' : severity,
      title:
        wire.type === 'agent.tool' && payload.name
          ? `Tool: ${sanitize(String(payload.name))}`
          : title,
      detail: detailFrom(payload, sanitize),
      timestamp: Date.parse(wire.ts) || Date.now(),
      sequence: wire.seq,
      ...(wire.ticket_id ? { task: sanitize(String(wire.ticket_id)) } : {}),
      ...(payload.work_item_id !== undefined
        ? { runId: `wi-${payload.work_item_id}` }
        : {}),
      ...(wire.type === 'agent.tool' && payload.name
        ? { tool: sanitize(String(payload.name)) }
        : {}),
      ...(actionable ? { actionable: true } : {}),
      metrics: { tokensUsed: stats.tokens, tasksCompleted: stats.done },
    };
    if (!known) event.agent = registrationFor(agentId);
    return event;
  };
}

export function startAndromedaSource({
  url,
  token,
  publish,
  sanitize,
  sinceSeq = 0,
  lookbackMs = 24 * 60 * 60 * 1000,
  log = console,
  WebSocketImpl = WebSocket,
  minBackoffMs = 1000,
  maxBackoffMs = 30000,
}) {
  const normalize = createNormalizer({ sanitize });
  let last = Math.max(0, sinceSeq | 0);
  let socket;
  let timer;
  let stopped = false;
  let backoff = minBackoffMs;
  let connected = false;

  const status = (severity, title, detail) =>
    publish({
      id: `andromeda-conn:${Date.now()}:${severity}`,
      agentId: CORE_ID,
      kind: 'system',
      state: connected ? 'idle' : 'offline',
      stage: 'intake',
      severity,
      title,
      detail,
      timestamp: Date.now(),
      agent: registrationFor(CORE_ID),
    });

  const connect = () => {
    if (stopped) return;
    socket = new WebSocketImpl(toStreamUrl(url, last), {
      headers: { Authorization: `Bearer ${token}` },
      maxPayload: 1024 * 1024,
    });
    socket.on('open', () => {
      backoff = minBackoffMs;
      connected = true;
      status('success', 'Andromeda connected', `Following events after seq ${last}.`);
    });
    socket.on('message', (data, isBinary) => {
      if (isBinary) return;
      let wire;
      try {
        wire = JSON.parse(data.toString('utf8'));
      } catch {
        return;
      }
      if (typeof wire?.seq === 'number' && wire.seq > last) last = wire.seq;
      const event = normalize(wire);
      if (!event || event.timestamp < Date.now() - lookbackMs) return;
      publish(event);
    });
    const retry = reason => {
      socket = undefined;
      if (connected) status('warning', 'Andromeda offline', reason);
      connected = false;
      if (stopped) return;
      timer = setTimeout(connect, backoff);
      timer.unref?.();
      backoff = Math.min(backoff * 2, maxBackoffMs);
    };
    socket.on('close', (code, reason) =>
      retry(`Stream closed (${code}${reason?.length ? ` ${reason}` : ''}).`)
    );
    socket.on('error', error => {
      log.error(`[hal-bridge] andromeda: ${error.message}`);
    });
  };

  connect();
  return {
    stop() {
      stopped = true;
      clearTimeout(timer);
      socket?.terminate?.();
    },
    get lastSeq() {
      return last;
    },
  };
}
