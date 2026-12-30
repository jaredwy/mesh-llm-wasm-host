/**
 * TypeScript implementation of `jupyter-mesh` targeting `mesh-llm:plugin@0.2.0`.
 *
 * Wire-compatible with the Rust `examples/jupyter-mesh` plugin: a TypeScript
 * coordinator can drive a Rust worker, and a Rust coordinator can drive a
 * TypeScript worker, over the shared `"jupyter"` mesh channel.
 */

import * as hostInfo from 'mesh-llm:plugin/host-info@0.2.0';
import * as mesh from 'mesh-llm:plugin/mesh@0.2.0';
import * as timers from 'mesh-llm:plugin/timers@0.2.0';
import * as wasiEnv from 'wasi:cli/environment@0.2.12';

import type { HostEvent } from './generated/interfaces/mesh-llm-plugin-event-handler.js';
import type { ExposedTool } from './generated/interfaces/mesh-llm-plugin-mcp-provider.js';
import type {
  IncomingChannelMessage,
  MeshEvent,
  PeerInfo,
} from './generated/interfaces/mesh-llm-plugin-mesh.js';
import type {
  IncomingStreamRequest,
  StreamAction,
} from './generated/interfaces/mesh-llm-plugin-mesh-streams.js';
import type { TimerHandle } from './generated/interfaces/mesh-llm-plugin-timers.js';
import type { Manifest } from './generated/interfaces/mesh-llm-plugin-types.js';

import * as http from './http.js';
import * as ws from './ws.js';
import {
  DEFAULT_CTRL_TIMEOUT_MS,
  DEFAULT_EXEC_TIMEOUT_MS,
  invalidArgument,
  MAX_CODE_BYTES,
  notFound,
  parseJupyterEndpoint,
  parseKernelId,
  parseKernelName,
  parseTimeoutMs,
  permissionDenied,
  PluginException,
  randomHex,
  sanitizePluginError,
  type ExecutionResult,
  type JupyterEndpoint,
  type KernelId,
  type KernelName,
  type KernelSummary,
  type MeshPayload,
  type NodeSummary,
} from './types.js';

const CHANNEL = 'jupyter';
const REMOTE_WATCHDOG_SLACK_MS = 5_000;
const MAX_STORED_REQUESTS = 128;

const encoder = new TextEncoder();
const decoder = new TextDecoder();

interface RemotePeer {
  info: PeerInfo;
  summary: NodeSummary | null;
}

type RequestStatus = 'pending' | 'completed' | 'failed' | 'timed_out';

interface TrackedRequest {
  requestId: string;
  operation: string;
  targetPeerId: string;
  status: RequestStatus;
  result: unknown;
  error: string | null;
  timer: TimerHandle | null;
}

interface PluginState {
  localPeerId: string;
  os: string;
  arch: string;
  worker: boolean;
  endpoint: JupyterEndpoint | null;
  token: string | undefined;
  localReachable: boolean;
  localError: string | null;
  localKernelspecs: string[];
  localKernels: KernelSummary[];
  peers: Map<string, RemotePeer>;
  requests: Map<string, TrackedRequest>;
  requestOrder: string[];
}

const state: PluginState = {
  localPeerId: 'local',
  os: 'other',
  arch: 'other',
  worker: false,
  endpoint: null,
  token: undefined,
  localReachable: false,
  localError: null,
  localKernelspecs: [],
  localKernels: [],
  peers: new Map(),
  requests: new Map(),
  requestOrder: [],
};

interface InitConfig {
  jupyter_url?: string;
  token?: string;
  token_env?: string;
  worker?: boolean;
}

function getEnvVar(name: string): string | undefined {
  for (const [k, v] of wasiEnv.getEnvironment()) {
    if (k === name && v.length > 0) {
      return v;
    }
  }
  return undefined;
}

export const lifecycle = {
  getManifest(): Manifest {
    return {
      id: 'jupyter-mesh',
      version: '0.2.0',
      description:
        'Run Jupyter kernels locally or across mesh-llm peers (TypeScript Wasm component).',
      requiredPermissions: [`mesh:channel:${CHANNEL}`, 'timers'],
      optionalPermissions: ['net:http', 'net:websocket'],
      channels: [CHANNEL],
      meshEvents: ['peer-up', 'peer-down'],
      settings: [
        {
          key: 'jupyter_url',
          valueType: { tag: 'text' },
          defaultJson: '""',
          description:
            "Base URL of this node's local Jupyter Server (empty for coordinator-only nodes).",
        },
        {
          key: 'token_env',
          valueType: { tag: 'text' },
          defaultJson: '"JUPYTER_TOKEN"',
          description:
            'Name of an allowlisted environment variable holding the Jupyter auth token.',
        },
        {
          key: 'worker',
          valueType: { tag: 'boolean' },
          defaultJson: 'true',
          description: 'Advertise local Jupyter kernels to the mesh (requires jupyter_url).',
        },
      ],
      webUi: {
        bundleDir: 'bundle',
        pages: [
          {
            id: 'notebook',
            label: 'Jupyter',
            route: 'notebook',
            entryScript: 'register-mesh-plugin-ui.js',
            primary: true,
          },
        ],
      },
    };
  },

  init(configJson: string): void {
    let cfg: InitConfig = {};
    if (configJson.trim().length > 0) {
      try {
        cfg = JSON.parse(configJson) as InitConfig;
      } catch (err) {
        throw invalidArgument(`invalid config JSON: ${String(err)}`);
      }
    }

    const rawUrl =
      (typeof cfg.jupyter_url === 'string' && cfg.jupyter_url.trim()) ||
      getEnvVar('JUPYTER_URL') ||
      '';
    const endpoint = rawUrl.length > 0 ? parseJupyterEndpoint(rawUrl) : null;

    const tokenEnv =
      (typeof cfg.token_env === 'string' && cfg.token_env.trim()) || 'JUPYTER_TOKEN';
    const token =
      (typeof cfg.token === 'string' && cfg.token.length > 0 ? cfg.token : undefined) ??
      getEnvVar(tokenEnv);

    const worker = (cfg.worker ?? endpoint !== null) && endpoint !== null;

    const platform = hostInfo.getPlatform();
    state.localPeerId = platform.localPeerId.length > 0 ? platform.localPeerId : 'local';
    state.os = platform.os;
    state.arch = platform.arch === 'x8664' ? 'x86_64' : platform.arch;
    state.worker = worker;
    state.endpoint = endpoint;
    state.token = token;
    state.localReachable = false;
    state.localError = null;
    state.localKernelspecs = [];
    state.localKernels = [];

    refreshLocalSnapshot();
  },

  health(): string {
    let usablePeers = 0;
    for (const peer of state.peers.values()) {
      if (peer.summary && peer.summary.worker && peer.summary.jupyter_reachable) {
        usablePeers += 1;
      }
    }
    return `ok runtime=ts peer=${state.localPeerId} worker=${state.worker} local_jupyter=${state.localReachable} kernelspecs=${state.localKernelspecs.length} remote_workers=${usablePeers}`;
  },

  shutdown(): void {
    for (const req of state.requests.values()) {
      if (req.timer !== null) {
        try {
          timers.cancel(req.timer);
        } catch {
          // ignore
        }
        req.timer = null;
      }
    }
    state.requests.clear();
    state.requestOrder.length = 0;
  },
};

export const mcpProvider = {
  listTools(): ExposedTool[] {
    return [
      {
        name: 'list_nodes',
        description:
          'List this node and all mesh peers with their Jupyter worker status, available kernelspecs, and active kernels.',
        inputSchema: JSON.stringify({
          type: 'object',
          properties: {
            refresh: {
              type: 'boolean',
              description: 'Re-probe local Jupyter and ping mesh peers.',
            },
          },
        }),
      },
      {
        name: 'list_kernels',
        description:
          'List active Jupyter kernels on a specific peer or across the entire mesh.',
        inputSchema: JSON.stringify({
          type: 'object',
          properties: {
            peer_id: {
              type: 'string',
              description: "Optional peer_id (or 'local'). Omit to list all nodes.",
            },
          },
        }),
      },
      {
        name: 'start_kernel',
        description:
          'Start a Jupyter kernel locally (synchronous) or on a remote mesh peer (returns pending request_id for get_request).',
        inputSchema: JSON.stringify({
          type: 'object',
          properties: {
            kernel_name: { type: 'string', description: "Kernelspec name (default: 'python3')." },
            peer_id: {
              type: 'string',
              description: 'Target peer_id. Omit to auto-select local or best remote worker.',
            },
            timeout_ms: { type: 'integer', minimum: 1, maximum: 300000 },
          },
        }),
      },
      {
        name: 'execute_cell',
        description:
          'Execute code in a Jupyter kernel over WebSocket (local runs synchronously; remote dispatches via mesh channel and returns request_id for get_request).',
        inputSchema: JSON.stringify({
          type: 'object',
          required: ['kernel_id', 'code'],
          properties: {
            kernel_id: { type: 'string' },
            code: { type: 'string' },
            peer_id: {
              type: 'string',
              description: 'Target peer_id. Omit to auto-route by kernel ownership.',
            },
            timeout_ms: { type: 'integer', minimum: 1, maximum: 300000 },
          },
        }),
      },
      {
        name: 'interrupt_kernel',
        description: 'Send an interrupt signal to a running Jupyter kernel (local or remote peer).',
        inputSchema: JSON.stringify({
          type: 'object',
          required: ['kernel_id'],
          properties: {
            kernel_id: { type: 'string' },
            peer_id: { type: 'string' },
            timeout_ms: { type: 'integer', minimum: 1, maximum: 300000 },
          },
        }),
      },
      {
        name: 'stop_kernel',
        description: 'Shut down a Jupyter kernel (local or remote peer).',
        inputSchema: JSON.stringify({
          type: 'object',
          required: ['kernel_id'],
          properties: {
            kernel_id: { type: 'string' },
            peer_id: { type: 'string' },
            timeout_ms: { type: 'integer', minimum: 1, maximum: 300000 },
          },
        }),
      },
      {
        name: 'get_request',
        description:
          'Fetch the status and result of an asynchronous remote mesh kernel operation by request_id.',
        inputSchema: JSON.stringify({
          type: 'object',
          required: ['request_id'],
          properties: {
            request_id: { type: 'string' },
          },
        }),
      },
    ];
  },

  invokeTool(toolName: string, argumentsJson: string): string {
    let args: Record<string, unknown> = {};
    if (argumentsJson.trim().length > 0) {
      let parsed: unknown;
      try {
        parsed = JSON.parse(argumentsJson);
      } catch (err) {
        throw invalidArgument(`invalid arguments JSON: ${String(err)}`);
      }
      if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
        throw invalidArgument('arguments must be a JSON object');
      }
      args = parsed as Record<string, unknown>;
    }

    let result: unknown;
    switch (toolName) {
      case 'list_nodes':
        result = toolListNodes(args);
        break;
      case 'list_kernels':
        result = toolListKernels(args);
        break;
      case 'start_kernel':
        result = toolStartKernel(args);
        break;
      case 'execute_cell':
        result = toolExecuteCell(args);
        break;
      case 'interrupt_kernel':
        result = toolInterruptKernel(args);
        break;
      case 'stop_kernel':
        result = toolStopKernel(args);
        break;
      case 'get_request':
        result = toolGetRequest(args);
        break;
      default:
        throw notFound(`unknown tool '${toolName}'`);
    }

    return JSON.stringify(result);
  },
};

export const eventHandler = {
  onEvent(event: HostEvent): void {
    switch (event.tag) {
      case 'mesh-event':
        handleMeshEvent(event.val);
        break;
      case 'channel-message':
        handleChannelMessage(event.val);
        break;
      case 'timer-fired':
        handleTimerFired(event.val);
        break;
      case 'process-exited':
      case 'transfer-completed':
        break;
    }
  },

  onOpenStream(_req: IncomingStreamRequest): StreamAction {
    throw permissionDenied('jupyter-mesh does not serve mesh streams');
  },
};

function toolListNodes(args: Record<string, unknown>): unknown {
  if (args['refresh'] === true) {
    refreshLocalSnapshot();
    broadcastToPeers({ kind: 'ping', sender: localSummary() });
  }

  const peers: Record<string, unknown> = {};
  for (const [peerId, peer] of state.peers.entries()) {
    peers[peerId] = {
      vram_bytes: Number(peer.info.vramBytes),
      role: peer.info.role,
      version: peer.info.version,
      summary: peer.summary,
      usable: Boolean(peer.summary && peer.summary.worker && peer.summary.jupyter_reachable),
    };
  }

  return {
    this_node: {
      peer_id: state.localPeerId,
      runtime: 'typescript',
      os: state.os,
      arch: state.arch,
      worker: state.worker,
      jupyter_configured: state.endpoint !== null,
      jupyter_reachable: state.localReachable,
      kernelspecs: state.localKernelspecs,
      kernels: state.localKernels,
      error: state.localError,
    },
    peers,
  };
}

function toolListKernels(args: Record<string, unknown>): unknown {
  const filterPeer = typeof args['peer_id'] === 'string' ? args['peer_id'] : undefined;
  const includeLocal =
    filterPeer === undefined || filterPeer === 'local' || filterPeer === state.localPeerId;
  if (includeLocal) {
    refreshLocalSnapshot();
  }

  const entries: unknown[] = [];
  if (includeLocal && state.endpoint !== null) {
    for (const k of state.localKernels) {
      entries.push({ peer_id: state.localPeerId, local: true, kernel: k });
    }
  }
  for (const [peerId, peer] of state.peers.entries()) {
    if (filterPeer !== undefined && filterPeer !== peerId) {
      continue;
    }
    if (peer.summary) {
      for (const k of peer.summary.kernels) {
        entries.push({ peer_id: peerId, local: false, kernel: k });
      }
    }
  }
  return { kernels: entries };
}

function toolStartKernel(args: Record<string, unknown>): unknown {
  const kernelName = parseKernelName(args['kernel_name']);
  const timeoutMs = parseTimeoutMs(args['timeout_ms'], DEFAULT_CTRL_TIMEOUT_MS);
  const explicitPeer = typeof args['peer_id'] === 'string' ? args['peer_id'] : undefined;

  const target = resolveTargetForStart(explicitPeer, kernelName);
  if (target.kind === 'local') {
    const ep = requireLocalEndpoint();
    const kernel = http.startKernel(ep, kernelName, timeoutMs, state.token);
    refreshLocalSnapshot();
    broadcastToPeers({ kind: 'node_update', sender: localSummary() });
    return { status: 'completed', peer_id: state.localPeerId, kernel };
  }

  return dispatchRemote(
    'start_kernel',
    target.peerId,
    { kind: 'start_kernel', kernel_name: kernelName },
    watchdogBudgetMs(timeoutMs),
  );
}

function toolExecuteCell(args: Record<string, unknown>): unknown {
  const kernelId = parseKernelId(args['kernel_id']);
  if (typeof args['code'] !== 'string') {
    throw invalidArgument("missing required string 'code'");
  }
  const code = args['code'];
  if (encoder.encode(code).byteLength > MAX_CODE_BYTES) {
    throw invalidArgument(`code exceeds ${MAX_CODE_BYTES} byte limit`);
  }
  const timeoutMs = parseTimeoutMs(args['timeout_ms'], DEFAULT_EXEC_TIMEOUT_MS);
  const explicitPeer = typeof args['peer_id'] === 'string' ? args['peer_id'] : undefined;

  const target = resolveTargetForKernel(explicitPeer, kernelId);
  if (target.kind === 'local') {
    const ep = requireLocalEndpoint();
    return ws.executeCellLocal(ep, state.localPeerId, kernelId, code, timeoutMs, state.token);
  }

  return dispatchRemote(
    'execute_cell',
    target.peerId,
    { kind: 'execute_cell', kernel_id: kernelId, code, timeout_ms: timeoutMs },
    watchdogBudgetMs(timeoutMs),
  );
}

function toolInterruptKernel(args: Record<string, unknown>): unknown {
  const kernelId = parseKernelId(args['kernel_id']);
  const timeoutMs = parseTimeoutMs(args['timeout_ms'], DEFAULT_CTRL_TIMEOUT_MS);
  const explicitPeer = typeof args['peer_id'] === 'string' ? args['peer_id'] : undefined;

  const target = resolveTargetForKernel(explicitPeer, kernelId);
  if (target.kind === 'local') {
    const ep = requireLocalEndpoint();
    http.interruptKernel(ep, kernelId, timeoutMs, state.token);
    return { status: 'completed', peer_id: state.localPeerId, kernel_id: kernelId };
  }

  return dispatchRemote(
    'interrupt_kernel',
    target.peerId,
    { kind: 'interrupt_kernel', kernel_id: kernelId },
    watchdogBudgetMs(timeoutMs),
  );
}

function toolStopKernel(args: Record<string, unknown>): unknown {
  const kernelId = parseKernelId(args['kernel_id']);
  const timeoutMs = parseTimeoutMs(args['timeout_ms'], DEFAULT_CTRL_TIMEOUT_MS);
  const explicitPeer = typeof args['peer_id'] === 'string' ? args['peer_id'] : undefined;

  const target = resolveTargetForKernel(explicitPeer, kernelId);
  if (target.kind === 'local') {
    const ep = requireLocalEndpoint();
    http.stopKernel(ep, kernelId, timeoutMs, state.token);
    refreshLocalSnapshot();
    broadcastToPeers({ kind: 'node_update', sender: localSummary() });
    return { status: 'completed', peer_id: state.localPeerId, kernel_id: kernelId };
  }

  return dispatchRemote(
    'stop_kernel',
    target.peerId,
    { kind: 'stop_kernel', kernel_id: kernelId },
    watchdogBudgetMs(timeoutMs),
  );
}

function toolGetRequest(args: Record<string, unknown>): unknown {
  const requestId = args['request_id'];
  if (typeof requestId !== 'string' || requestId.length === 0) {
    throw invalidArgument("missing required string 'request_id'");
  }
  const req = state.requests.get(requestId);
  if (!req) {
    throw notFound(`unknown request_id '${requestId}'`);
  }
  return formatTrackedRequest(req);
}

type Target = { kind: 'local' } | { kind: 'remote'; peerId: string };

function resolveTargetForStart(explicitPeer: string | undefined, kernelName: KernelName): Target {
  if (explicitPeer !== undefined) {
    if (explicitPeer === 'local' || explicitPeer === state.localPeerId) {
      return { kind: 'local' };
    }
    if (!state.peers.has(explicitPeer)) {
      throw notFound(`unknown peer '${explicitPeer}'`);
    }
    return { kind: 'remote', peerId: explicitPeer };
  }

  if (
    state.endpoint !== null &&
    (state.localKernelspecs.length === 0 || state.localKernelspecs.includes(kernelName))
  ) {
    return { kind: 'local' };
  }

  let best: { peerId: string; vram: bigint; count: number } | null = null;
  for (const [peerId, peer] of state.peers.entries()) {
    const s = peer.summary;
    if (!s || !s.worker || !s.jupyter_reachable) {
      continue;
    }
    if (s.kernelspecs.length > 0 && !s.kernelspecs.includes(kernelName)) {
      continue;
    }
    const cand = { peerId, vram: peer.info.vramBytes, count: s.kernels.length };
    if (
      !best ||
      cand.vram > best.vram ||
      (cand.vram === best.vram &&
        (cand.count < best.count || (cand.count === best.count && cand.peerId < best.peerId)))
    ) {
      best = cand;
    }
  }

  if (best) {
    return { kind: 'remote', peerId: best.peerId };
  }
  if (state.endpoint !== null) {
    return { kind: 'local' };
  }
  throw notFound(`no local or remote Jupyter worker available for kernelspec '${kernelName}'`);
}

function resolveTargetForKernel(explicitPeer: string | undefined, kernelId: KernelId): Target {
  if (explicitPeer !== undefined) {
    if (explicitPeer === 'local' || explicitPeer === state.localPeerId) {
      return { kind: 'local' };
    }
    if (!state.peers.has(explicitPeer)) {
      throw notFound(`unknown peer '${explicitPeer}'`);
    }
    return { kind: 'remote', peerId: explicitPeer };
  }

  if (state.localKernels.some((k) => k.id === kernelId)) {
    return { kind: 'local' };
  }
  for (const [peerId, peer] of state.peers.entries()) {
    if (peer.summary?.kernels.some((k) => k.id === kernelId)) {
      return { kind: 'remote', peerId };
    }
  }
  if (state.endpoint !== null) {
    return { kind: 'local' };
  }
  throw notFound(`kernel '${kernelId}' not found on any known peer (specify peer_id or run list_nodes)`);
}

function dispatchRemote(
  operation: string,
  targetPeerId: string,
  payload: MeshPayload,
  watchdogMs: number,
): unknown {
  const requestId = `req-${randomHex(8)}`;
  let timer: TimerHandle;
  try {
    timer = timers.setTimeout(BigInt(watchdogMs));
  } catch (err) {
    throw sanitizePluginError(err, state.token);
  }

  try {
    sendMesh(targetPeerId, requestId, payload);
  } catch (err) {
    try {
      timers.cancel(timer);
    } catch {
      // ignore
    }
    throw sanitizePluginError(err, state.token);
  }

  const tracked: TrackedRequest = {
    requestId,
    operation,
    targetPeerId,
    status: 'pending',
    result: null,
    error: null,
    timer,
  };
  state.requests.set(requestId, tracked);
  state.requestOrder.push(requestId);
  while (state.requestOrder.length > MAX_STORED_REQUESTS) {
    const oldest = state.requestOrder.shift();
    if (oldest) {
      const evicted = state.requests.get(oldest);
      if (evicted?.timer !== null && evicted?.timer !== undefined) {
        try {
          timers.cancel(evicted.timer);
        } catch {
          // ignore
        }
      }
      state.requests.delete(oldest);
    }
  }

  return formatTrackedRequest(tracked);
}

function handleMeshEvent(ev: MeshEvent): void {
  if (ev.localPeerId.length > 0) {
    state.localPeerId = ev.localPeerId;
  }
  const peerId = ev.peer.peerId;
  if (ev.kind === 'peer-up') {
    const existing = state.peers.get(peerId);
    if (existing) {
      existing.info = ev.peer;
    } else {
      state.peers.set(peerId, { info: ev.peer, summary: null });
    }
    refreshLocalSnapshot();
    trySendMesh(peerId, undefined, { kind: 'ping', sender: localSummary() });
  } else {
    state.peers.delete(peerId);
    for (const req of state.requests.values()) {
      if (req.status === 'pending' && req.targetPeerId === peerId) {
        if (req.timer !== null) {
          try {
            timers.cancel(req.timer);
          } catch {
            // ignore
          }
          req.timer = null;
        }
        req.status = 'failed';
        req.error = `peer '${peerId}' disconnected`;
      }
    }
  }
}

function handleChannelMessage(msg: IncomingChannelMessage): void {
  if (msg.channel !== CHANNEL) {
    return;
  }
  let payload: MeshPayload;
  try {
    payload = JSON.parse(decoder.decode(msg.body)) as MeshPayload;
  } catch {
    return;
  }

  switch (payload.kind) {
    case 'ping':
      recordPeerSummary(msg.sourcePeerId, payload.sender);
      refreshLocalSnapshot();
      trySendMesh(msg.sourcePeerId, undefined, { kind: 'pong', sender: localSummary() });
      break;
    case 'pong':
    case 'node_update':
      recordPeerSummary(msg.sourcePeerId, payload.sender);
      break;
    case 'start_kernel':
      handleRemoteStartKernel(msg.sourcePeerId, msg.correlationId, payload.kernel_name);
      break;
    case 'start_kernel_reply':
      updatePeerKernels(msg.sourcePeerId, payload.kernels);
      completeRequest(
        msg.sourcePeerId,
        msg.correlationId,
        payload.ok,
        payload.kernel ? { kernel: payload.kernel } : null,
        payload.error,
      );
      break;
    case 'execute_cell':
      handleRemoteExecuteCell(
        msg.sourcePeerId,
        msg.correlationId,
        payload.kernel_id,
        payload.code,
        payload.timeout_ms,
      );
      break;
    case 'execute_cell_reply':
      completeRequest(msg.sourcePeerId, msg.correlationId, payload.ok, payload.result, payload.error);
      break;
    case 'interrupt_kernel':
      handleRemoteInterruptKernel(msg.sourcePeerId, msg.correlationId, payload.kernel_id);
      break;
    case 'interrupt_kernel_reply':
      completeRequest(
        msg.sourcePeerId,
        msg.correlationId,
        payload.ok,
        { interrupted: payload.ok },
        payload.error,
      );
      break;
    case 'stop_kernel':
      handleRemoteStopKernel(msg.sourcePeerId, msg.correlationId, payload.kernel_id);
      break;
    case 'stop_kernel_reply':
      updatePeerKernels(msg.sourcePeerId, payload.kernels);
      completeRequest(
        msg.sourcePeerId,
        msg.correlationId,
        payload.ok,
        { stopped: payload.ok },
        payload.error,
      );
      break;
  }
}

function handleRemoteStartKernel(
  sourcePeer: string,
  corr: string | undefined,
  rawName: string,
): void {
  try {
    const ep = requireWorkerEndpoint();
    const name = parseKernelName(rawName);
    const kernel = http.startKernel(ep, name, DEFAULT_CTRL_TIMEOUT_MS, state.token);
    refreshLocalSnapshot();
    trySendMesh(sourcePeer, corr, {
      kind: 'start_kernel_reply',
      ok: true,
      kernel,
      kernels: [...state.localKernels],
      error: null,
    });
  } catch (err) {
    trySendMesh(sourcePeer, corr, {
      kind: 'start_kernel_reply',
      ok: false,
      kernel: null,
      kernels: [...state.localKernels],
      error: formatError(err),
    });
  }
}

function handleRemoteExecuteCell(
  sourcePeer: string,
  corr: string | undefined,
  rawId: string,
  code: string,
  rawTimeout: number,
): void {
  try {
    const ep = requireWorkerEndpoint();
    const kernelId = parseKernelId(rawId);
    if (encoder.encode(code).byteLength > MAX_CODE_BYTES) {
      throw invalidArgument(`code exceeds ${MAX_CODE_BYTES} byte limit`);
    }
    const timeoutMs = parseTimeoutMs(rawTimeout, DEFAULT_EXEC_TIMEOUT_MS);
    const result: ExecutionResult = ws.executeCellLocal(
      ep,
      state.localPeerId,
      kernelId,
      code,
      timeoutMs,
      state.token,
    );
    trySendMesh(sourcePeer, corr, {
      kind: 'execute_cell_reply',
      ok: true,
      result,
      error: null,
    });
  } catch (err) {
    trySendMesh(sourcePeer, corr, {
      kind: 'execute_cell_reply',
      ok: false,
      result: null,
      error: formatError(err),
    });
  }
}

function handleRemoteInterruptKernel(
  sourcePeer: string,
  corr: string | undefined,
  rawId: string,
): void {
  try {
    const ep = requireWorkerEndpoint();
    const kernelId = parseKernelId(rawId);
    http.interruptKernel(ep, kernelId, DEFAULT_CTRL_TIMEOUT_MS, state.token);
    trySendMesh(sourcePeer, corr, {
      kind: 'interrupt_kernel_reply',
      ok: true,
      error: null,
    });
  } catch (err) {
    trySendMesh(sourcePeer, corr, {
      kind: 'interrupt_kernel_reply',
      ok: false,
      error: formatError(err),
    });
  }
}

function handleRemoteStopKernel(
  sourcePeer: string,
  corr: string | undefined,
  rawId: string,
): void {
  try {
    const ep = requireWorkerEndpoint();
    const kernelId = parseKernelId(rawId);
    http.stopKernel(ep, kernelId, DEFAULT_CTRL_TIMEOUT_MS, state.token);
    refreshLocalSnapshot();
    trySendMesh(sourcePeer, corr, {
      kind: 'stop_kernel_reply',
      ok: true,
      kernels: [...state.localKernels],
      error: null,
    });
  } catch (err) {
    trySendMesh(sourcePeer, corr, {
      kind: 'stop_kernel_reply',
      ok: false,
      kernels: [...state.localKernels],
      error: formatError(err),
    });
  }
}

function completeRequest(
  sourcePeer: string,
  corr: string | undefined,
  ok: boolean,
  result: unknown,
  error: string | null,
): void {
  if (!corr) {
    return;
  }
  const req = state.requests.get(corr);
  if (!req || req.targetPeerId !== sourcePeer || req.status !== 'pending') {
    return;
  }
  if (req.timer !== null) {
    try {
      timers.cancel(req.timer);
    } catch {
      // ignore
    }
    req.timer = null;
  }
  if (ok) {
    req.status = 'completed';
    req.result = result;
    req.error = null;
  } else {
    req.status = 'failed';
    req.result = null;
    req.error = error ?? 'remote peer reported failure';
  }
}

function handleTimerFired(handle: TimerHandle): void {
  for (const req of state.requests.values()) {
    if (req.timer === handle && req.status === 'pending') {
      req.timer = null;
      req.status = 'timed_out';
      req.error = `remote peer '${req.targetPeerId}' did not reply before watchdog expired`;
      break;
    }
  }
}

function recordPeerSummary(sourcePeer: string, summary: NodeSummary): void {
  const normalized: NodeSummary = { ...summary, peer_id: sourcePeer };
  const existing = state.peers.get(sourcePeer);
  if (existing) {
    existing.summary = normalized;
  } else {
    state.peers.set(sourcePeer, {
      info: { peerId: sourcePeer, vramBytes: 0n, role: '', version: '' },
      summary: normalized,
    });
  }
}

function updatePeerKernels(sourcePeer: string, kernels: KernelSummary[]): void {
  const peer = state.peers.get(sourcePeer);
  if (peer?.summary) {
    peer.summary = { ...peer.summary, kernels };
  }
}

function refreshLocalSnapshot(): void {
  if (!state.endpoint) {
    return;
  }
  try {
    const specs = http.listKernelspecs(state.endpoint, 5_000, state.token);
    const kernels = http.listKernels(state.endpoint, 5_000, state.token);
    state.localReachable = true;
    state.localError = null;
    state.localKernelspecs = specs;
    state.localKernels = kernels;
  } catch (err) {
    state.localReachable = false;
    state.localError = formatError(err);
  }
}

function localSummary(): NodeSummary {
  return {
    peer_id: state.localPeerId,
    os: state.os,
    arch: state.arch,
    worker: state.worker,
    jupyter_reachable: state.localReachable,
    kernelspecs: [...state.localKernelspecs],
    kernels: [...state.localKernels],
  };
}

function requireLocalEndpoint(): JupyterEndpoint {
  if (!state.endpoint) {
    throw notFound('this node has no local jupyter_url configured (pass a remote peer_id)');
  }
  return state.endpoint;
}

function requireWorkerEndpoint(): JupyterEndpoint {
  if (!state.worker || !state.endpoint) {
    throw permissionDenied('this peer does not accept remote Jupyter jobs');
  }
  return state.endpoint;
}

function sendMesh(
  targetPeerId: string,
  correlationId: string | undefined,
  payload: MeshPayload,
): void {
  mesh.sendChannelMessage({
    channel: CHANNEL,
    targetPeerId,
    messageKind: payload.kind,
    correlationId,
    body: encoder.encode(JSON.stringify(payload)),
  });
}

function trySendMesh(
  targetPeerId: string,
  correlationId: string | undefined,
  payload: MeshPayload,
): void {
  try {
    sendMesh(targetPeerId, correlationId, payload);
  } catch {
    // Best-effort mesh notification.
  }
}

function broadcastToPeers(payload: MeshPayload): void {
  for (const peerId of state.peers.keys()) {
    trySendMesh(peerId, undefined, payload);
  }
}

function watchdogBudgetMs(timeoutMs: number): number {
  return timeoutMs + Math.min(timeoutMs, REMOTE_WATCHDOG_SLACK_MS);
}

function formatTrackedRequest(req: TrackedRequest): unknown {
  return {
    request_id: req.requestId,
    operation: req.operation,
    peer_id: req.targetPeerId,
    status: req.status,
    result: req.result,
    error: req.error,
  };
}

function formatError(err: unknown): string {
  if (err instanceof PluginException) {
    return err.message;
  }
  return err instanceof Error ? err.message : String(err);
}
