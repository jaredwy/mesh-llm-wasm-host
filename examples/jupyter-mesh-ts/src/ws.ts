/**
 * Jupyter Kernel Wire Protocol v5.3 cell executor over `mesh-llm:plugin/websocket@0.2.0`.
 */

import * as websocket from 'mesh-llm:plugin/websocket@0.2.0';
import {
  endpointWsChannelsUrl,
  internalError,
  MAX_OUTPUTS,
  MAX_STREAM_CHARS,
  randomHex,
  sanitizePluginError,
  timeoutError,
  type CellError,
  type CellOutput,
  type ExecutionResult,
  type JupyterEndpoint,
  type KernelId,
  type TimeoutMs,
} from './types.js';

const POLL_SLICE_MS = 1_000;

export function executeCellLocal(
  endpoint: JupyterEndpoint,
  localPeerId: string,
  kernelId: KernelId,
  code: string,
  timeoutMs: TimeoutMs,
  token?: string,
): ExecutionResult {
  const sessionId = randomHex(16);
  const msgId = randomHex(16);
  const wsUrl = endpointWsChannelsUrl(endpoint, kernelId, sessionId, token);

  let conn: websocket.Connection;
  try {
    conn = websocket.connect(wsUrl, []);
  } catch (err) {
    throw sanitizePluginError(err, token);
  }

  try {
    return runProtocol(conn, localPeerId, kernelId, sessionId, msgId, code, timeoutMs, token);
  } finally {
    try {
      websocket.close(conn, 1000, 'done');
    } catch {
      // Best-effort close.
    }
  }
}

function runProtocol(
  conn: websocket.Connection,
  localPeerId: string,
  kernelId: KernelId,
  sessionId: string,
  msgId: string,
  code: string,
  timeoutMs: TimeoutMs,
  token?: string,
): ExecutionResult {
  const frame = JSON.stringify({
    channel: 'shell',
    header: {
      msg_id: msgId,
      username: 'jupyter-mesh-ts',
      session: sessionId,
      date: '',
      msg_type: 'execute_request',
      version: '5.3',
    },
    parent_header: {},
    metadata: {},
    content: {
      code,
      silent: false,
      store_history: true,
      user_expressions: {},
      allow_stdin: false,
      stop_on_error: true,
    },
    buffers: [],
  });

  try {
    websocket.send(conn, { tag: 'text', val: frame });
  } catch (err) {
    throw sanitizePluginError(err, token);
  }

  const deadlineMs = performance.now() + timeoutMs;
  let stdout = '';
  let stderr = '';
  const outputs: CellOutput[] = [];
  let error: CellError | null = null;
  let status = 'ok';
  let executionCount: number | null = null;
  let gotReply = false;
  let gotIdle = false;

  while (!(gotReply && gotIdle)) {
    const remaining = Math.floor(deadlineMs - performance.now());
    if (remaining <= 0) {
      throw timeoutError();
    }
    const waitMs = BigInt(Math.max(1, Math.min(remaining, POLL_SLICE_MS)));

    let event: websocket.WsEvent | undefined;
    try {
      event = websocket.receive(conn, waitMs);
    } catch (err) {
      throw sanitizePluginError(err, token);
    }

    if (!event) {
      continue;
    }

    if (event.tag === 'closed') {
      if (gotReply) {
        break;
      }
      const detail = event.val
        ? `code=${event.val.code} reason=${event.val.reason}`
        : 'no close frame';
      throw internalError(`kernel websocket closed before execute_reply (${detail})`);
    }

    if (event.val.tag !== 'text') {
      continue;
    }

    let msg: Record<string, unknown>;
    try {
      msg = JSON.parse(event.val.val) as Record<string, unknown>;
    } catch {
      continue;
    }

    const parentHeader = msg['parent_header'] as Record<string, unknown> | undefined;
    if (parentHeader?.['msg_id'] !== msgId) {
      continue;
    }

    const channel = typeof msg['channel'] === 'string' ? msg['channel'] : '';
    const header = msg['header'] as Record<string, unknown> | undefined;
    const msgType = typeof header?.['msg_type'] === 'string' ? header['msg_type'] : '';
    const content = (msg['content'] && typeof msg['content'] === 'object'
      ? msg['content']
      : {}) as Record<string, unknown>;

    if (channel === 'iopub' && msgType === 'stream') {
      const text = typeof content['text'] === 'string' ? content['text'] : '';
      if (content['name'] === 'stderr') {
        stderr = appendCapped(stderr, text, MAX_STREAM_CHARS);
      } else {
        stdout = appendCapped(stdout, text, MAX_STREAM_CHARS);
      }
    } else if (
      channel === 'iopub' &&
      (msgType === 'execute_result' || msgType === 'display_data')
    ) {
      if (outputs.length < MAX_OUTPUTS) {
        if (typeof content['execution_count'] === 'number') {
          executionCount = content['execution_count'];
        }
        outputs.push({
          type: msgType,
          data: content['data'] ?? null,
          metadata: content['metadata'] ?? {},
        });
      }
    } else if (channel === 'iopub' && msgType === 'error') {
      status = 'error';
      error = parseCellError(content);
    } else if (channel === 'iopub' && msgType === 'status') {
      if (content['execution_state'] === 'idle') {
        gotIdle = true;
      }
    } else if (channel === 'shell' && msgType === 'execute_reply') {
      gotReply = true;
      if (typeof content['status'] === 'string') {
        status = content['status'];
      }
      if (typeof content['execution_count'] === 'number') {
        executionCount = content['execution_count'];
      }
      if (status === 'error' && error === null) {
        error = parseCellError(content);
      }
    }
  }

  return {
    status,
    peer_id: localPeerId,
    kernel_id: kernelId,
    execution_count: executionCount,
    stdout,
    stderr,
    outputs,
    error,
  };
}

function parseCellError(content: Record<string, unknown>): CellError {
  const rawTb = Array.isArray(content['traceback']) ? content['traceback'] : [];
  return {
    ename: typeof content['ename'] === 'string' ? content['ename'] : 'Error',
    evalue: typeof content['evalue'] === 'string' ? content['evalue'] : '',
    traceback: rawTb.filter((line): line is string => typeof line === 'string'),
  };
}

function appendCapped(dst: string, chunk: string, maxChars: number): string {
  if (dst.length >= maxChars) {
    return dst;
  }
  const avail = maxChars - dst.length;
  return dst + (chunk.length <= avail ? chunk : chunk.slice(0, avail));
}
