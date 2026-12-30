import type { PluginError } from './generated/interfaces/mesh-llm-plugin-types.js';

export const MAX_TIMEOUT_MS = 300_000;
export const DEFAULT_EXEC_TIMEOUT_MS = 30_000;
export const DEFAULT_CTRL_TIMEOUT_MS = 15_000;
export const MAX_CODE_BYTES = 512 * 1024;
export const MAX_STREAM_CHARS = 256 * 1024;
export const MAX_OUTPUTS = 64;

/**
 * Thrown by WIT export functions to return `Err(PluginError)` across the
 * Component Model boundary (`componentize-js` extracts `.payload`).
 */
export class PluginException extends Error {
  readonly payload: PluginError;

  constructor(payload: PluginError) {
    super('val' in payload ? `${payload.tag}: ${payload.val}` : payload.tag);
    this.name = 'PluginException';
    this.payload = payload;
  }
}

export function permissionDenied(msg: string): PluginException {
  return new PluginException({ tag: 'permission-denied', val: msg });
}

export function invalidArgument(msg: string): PluginException {
  return new PluginException({ tag: 'invalid-argument', val: msg });
}

export function notFound(msg: string): PluginException {
  return new PluginException({ tag: 'not-found', val: msg });
}

export function internalError(msg: string): PluginException {
  return new PluginException({ tag: 'internal', val: msg });
}

export function timeoutError(): PluginException {
  return new PluginException({ tag: 'timeout' });
}

export function extractPluginError(err: unknown): PluginError | undefined {
  if (!err || typeof err !== 'object') {
    return undefined;
  }
  const candidate = 'payload' in err ? (err as { payload: unknown }).payload : err;
  if (candidate && typeof candidate === 'object' && 'tag' in candidate) {
    const tag = (candidate as { tag: unknown }).tag;
    if (
      tag === 'permission-denied' ||
      tag === 'rate-limited' ||
      tag === 'timeout' ||
      tag === 'invalid-argument' ||
      tag === 'not-found' ||
      tag === 'internal'
    ) {
      return candidate as PluginError;
    }
  }
  return undefined;
}

export function sanitizePluginError(err: unknown, secret?: string): PluginException {
  const pe = extractPluginError(err);
  if (pe) {
    if (pe.tag === 'timeout') {
      return timeoutError();
    }
    return new PluginException({ tag: pe.tag, val: redactSecret(pe.val, secret) });
  }
  const msg = err instanceof Error ? err.message : String(err);
  return internalError(redactSecret(msg, secret));
}

/** Validated Jupyter kernel identifier (branded string). */
export type KernelId = string & { readonly __brand: 'KernelId' };

export function parseKernelId(raw: unknown): KernelId {
  if (typeof raw !== 'string') {
    throw invalidArgument("missing required string 'kernel_id'");
  }
  const s = raw.trim();
  if (s.length === 0 || s.length > 128) {
    throw invalidArgument('kernel_id must be 1..=128 characters');
  }
  if (!/^[A-Za-z0-9_-]+$/.test(s)) {
    throw invalidArgument("kernel_id may only contain ASCII letters, digits, '-' and '_'");
  }
  return s as KernelId;
}

/** Validated Jupyter kernelspec name (branded string). */
export type KernelName = string & { readonly __brand: 'KernelName' };

export function parseKernelName(raw: unknown): KernelName {
  const value = raw === undefined || raw === null ? 'python3' : raw;
  if (typeof value !== 'string') {
    throw invalidArgument('kernel_name must be a string');
  }
  const s = value.trim();
  if (s.length === 0 || s.length > 64) {
    throw invalidArgument('kernel_name must be 1..=64 characters');
  }
  if (s.startsWith('.') || s.includes('..')) {
    throw invalidArgument("kernel_name must not contain '..' or start with '.'");
  }
  if (!/^[A-Za-z0-9_.-]+$/.test(s)) {
    throw invalidArgument("kernel_name may only contain ASCII letters, digits, '-', '_', '.'");
  }
  return s as KernelName;
}

/** Validated bounded timeout in milliseconds. */
export type TimeoutMs = number & { readonly __brand: 'TimeoutMs' };

export function parseTimeoutMs(raw: unknown, defaultMs: number): TimeoutMs {
  const value = raw === undefined || raw === null ? defaultMs : raw;
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 1 || value > MAX_TIMEOUT_MS) {
    throw invalidArgument(`timeout_ms must be an integer between 1 and ${MAX_TIMEOUT_MS}`);
  }
  return value as TimeoutMs;
}

export interface JupyterEndpoint {
  readonly scheme: 'http' | 'https';
  readonly authority: string;
  readonly basePath: string;
}

export function parseJupyterEndpoint(raw: string): JupyterEndpoint {
  const trimmed = raw.trim();
  let scheme: 'http' | 'https';
  let rest: string;
  if (trimmed.startsWith('http://')) {
    scheme = 'http';
    rest = trimmed.slice('http://'.length);
  } else if (trimmed.startsWith('https://')) {
    scheme = 'https';
    rest = trimmed.slice('https://'.length);
  } else {
    throw invalidArgument('jupyter_url must start with http:// or https://');
  }

  if (rest.includes('?') || rest.includes('#') || rest.includes('@')) {
    throw invalidArgument('jupyter_url must not contain credentials, query, or fragment');
  }

  const slashIdx = rest.indexOf('/');
  const authority = slashIdx >= 0 ? rest.slice(0, slashIdx) : rest;
  const rawPath = slashIdx >= 0 ? rest.slice(slashIdx) : '';

  if (authority.length === 0 || /[\s\u0000-\u001f]/.test(authority)) {
    throw invalidArgument('jupyter_url has an invalid host/port authority');
  }

  const basePath = rawPath.replace(/\/+$/, '');
  if (basePath.includes('..')) {
    throw invalidArgument("jupyter_url path must not contain '..'");
  }

  return { scheme, authority, basePath };
}

export function endpointHttpUrl(ep: JupyterEndpoint, suffix: string): string {
  return `${ep.scheme}://${ep.authority}${ep.basePath}${suffix}`;
}

export function endpointWsChannelsUrl(
  ep: JupyterEndpoint,
  kernelId: KernelId,
  sessionId: string,
  token?: string,
): string {
  const wsScheme = ep.scheme === 'https' ? 'wss' : 'ws';
  let url = `${wsScheme}://${ep.authority}${ep.basePath}/api/kernels/${kernelId}/channels?session_id=${percentEncode(sessionId)}`;
  if (token && token.length > 0) {
    url += `&token=${percentEncode(token)}`;
  }
  return url;
}

/** RFC 3986 unreserved-set percent-encoding. */
export function percentEncode(input: string): string {
  const bytes = new TextEncoder().encode(input);
  const hex = '0123456789ABCDEF';
  let out = '';
  for (const b of bytes) {
    const isUnreserved =
      (b >= 0x41 && b <= 0x5a) ||
      (b >= 0x61 && b <= 0x7a) ||
      (b >= 0x30 && b <= 0x39) ||
      b === 0x2d ||
      b === 0x5f ||
      b === 0x2e ||
      b === 0x7e;
    if (isUnreserved) {
      out += String.fromCharCode(b);
    } else {
      out += `%${hex[(b >> 4) & 0xf]}${hex[b & 0xf]}`;
    }
  }
  return out;
}

export function randomHex(numBytes: number): string {
  const buf = new Uint8Array(numBytes);
  crypto.getRandomValues(buf);
  let out = '';
  for (const b of buf) {
    out += b.toString(16).padStart(2, '0');
  }
  return out;
}

export function redactSecret(text: string, secret?: string): string {
  if (!secret) {
    return text;
  }
  return text
    .split(secret)
    .join('<redacted>')
    .split(percentEncode(secret))
    .join('<redacted>');
}

export interface KernelSummary {
  id: string;
  name: string;
  execution_state: string;
  connections: number;
}

export interface NodeSummary {
  peer_id: string;
  os: string;
  arch: string;
  worker: boolean;
  jupyter_reachable: boolean;
  kernelspecs: string[];
  kernels: KernelSummary[];
}

export interface CellOutput {
  type: string;
  data: unknown;
  metadata: unknown;
}

export interface CellError {
  ename: string;
  evalue: string;
  traceback: string[];
}

export interface ExecutionResult {
  status: string;
  peer_id: string;
  kernel_id: string;
  execution_count: number | null;
  stdout: string;
  stderr: string;
  outputs: CellOutput[];
  error: CellError | null;
}

/**
 * Exact wire-compatible JSON schema shared with the Rust `jupyter-mesh`
 * example on mesh channel `"jupyter"`.
 */
export type MeshPayload =
  | { kind: 'ping'; sender: NodeSummary }
  | { kind: 'pong'; sender: NodeSummary }
  | { kind: 'node_update'; sender: NodeSummary }
  | { kind: 'start_kernel'; kernel_name: string }
  | {
      kind: 'start_kernel_reply';
      ok: boolean;
      kernel: KernelSummary | null;
      kernels: KernelSummary[];
      error: string | null;
    }
  | { kind: 'execute_cell'; kernel_id: string; code: string; timeout_ms: number }
  | {
      kind: 'execute_cell_reply';
      ok: boolean;
      result: ExecutionResult | null;
      error: string | null;
    }
  | { kind: 'interrupt_kernel'; kernel_id: string }
  | { kind: 'interrupt_kernel_reply'; ok: boolean; error: string | null }
  | { kind: 'stop_kernel'; kernel_id: string }
  | {
      kind: 'stop_kernel_reply';
      ok: boolean;
      kernels: KernelSummary[];
      error: string | null;
    };
