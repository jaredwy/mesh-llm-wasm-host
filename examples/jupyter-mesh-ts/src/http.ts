/**
 * Synchronous Jupyter Server REST client over `wasi:http/outgoing-handler@0.2.12`.
 *
 * Every request is intercepted and policy-checked by `mesh-llm-wasm-host`'s
 * `PolicyHttpHooks` (allowlisted host/port, DNS pinning, no auto-redirects,
 * bounded response size).
 */

import * as outgoingHandler from 'wasi:http/outgoing-handler@0.2.12';
import {
  Fields,
  IncomingBody,
  OutgoingBody,
  OutgoingRequest,
  RequestOptions,
  type ErrorCode,
  type Method,
  type Scheme,
} from 'wasi:http/types@0.2.12';

import {
  internalError,
  notFound,
  permissionDenied,
  redactSecret,
  timeoutError,
  type JupyterEndpoint,
  type KernelId,
  type KernelName,
  type KernelSummary,
  PluginException,
} from './types.js';

const MAX_READ_CHUNK = 64n * 1024n;
const MAX_REST_BODY_BYTES = 4 * 1024 * 1024;
const encoder = new TextEncoder();
const decoder = new TextDecoder();

export function listKernelspecs(
  endpoint: JupyterEndpoint,
  timeoutMs: number,
  token?: string,
): string[] {
  const body = sendJson(endpoint, { tag: 'get' }, '/api/kernelspecs', timeoutMs, token);
  const parsed = JSON.parse(body) as { kernelspecs?: Record<string, unknown> };
  const names = parsed.kernelspecs ? Object.keys(parsed.kernelspecs) : [];
  names.sort();
  return names;
}

export function listKernels(
  endpoint: JupyterEndpoint,
  timeoutMs: number,
  token?: string,
): KernelSummary[] {
  const body = sendJson(endpoint, { tag: 'get' }, '/api/kernels', timeoutMs, token);
  const parsed = JSON.parse(body) as unknown;
  if (!Array.isArray(parsed)) {
    throw internalError('Jupyter /api/kernels returned non-array JSON');
  }
  return parsed.map(normalizeKernelSummary);
}

export function startKernel(
  endpoint: JupyterEndpoint,
  kernelName: KernelName,
  timeoutMs: number,
  token?: string,
): KernelSummary {
  const body = sendJson(
    endpoint,
    { tag: 'post' },
    '/api/kernels',
    timeoutMs,
    token,
    JSON.stringify({ name: kernelName }),
  );
  return normalizeKernelSummary(JSON.parse(body));
}

export function interruptKernel(
  endpoint: JupyterEndpoint,
  kernelId: KernelId,
  timeoutMs: number,
  token?: string,
): void {
  sendJson(endpoint, { tag: 'post' }, `/api/kernels/${kernelId}/interrupt`, timeoutMs, token);
}

export function stopKernel(
  endpoint: JupyterEndpoint,
  kernelId: KernelId,
  timeoutMs: number,
  token?: string,
): void {
  sendJson(endpoint, { tag: 'delete' }, `/api/kernels/${kernelId}`, timeoutMs, token);
}

function sendJson(
  endpoint: JupyterEndpoint,
  method: Method,
  suffix: string,
  timeoutMs: number,
  token?: string,
  body?: string,
): string {
  const headers = new Fields();
  headers.set('accept', [encoder.encode('application/json')]);
  if (body !== undefined) {
    headers.set('content-type', [encoder.encode('application/json')]);
  }
  if (token && token.length > 0) {
    headers.set('authorization', [encoder.encode(`token ${token}`)]);
  }

  const req = new OutgoingRequest(headers);
  req.setMethod(method);
  const scheme: Scheme = endpoint.scheme === 'https' ? { tag: 'HTTPS' } : { tag: 'HTTP' };
  req.setScheme(scheme);
  req.setAuthority(endpoint.authority);
  req.setPathWithQuery(`${endpoint.basePath}${suffix}`);

  const outgoingBody = req.body();
  if (body !== undefined) {
    const bytes = encoder.encode(body);
    const outStream = outgoingBody.write();
    try {
      for (let offset = 0; offset < bytes.length; offset += 4096) {
        outStream.blockingWriteAndFlush(bytes.subarray(offset, Math.min(offset + 4096, bytes.length)));
      }
    } finally {
      dispose(outStream);
    }
  }
  try {
    OutgoingBody.finish(outgoingBody, undefined);
  } catch (err) {
    throw mapWasiHttpError(err, token);
  }

  const options = new RequestOptions();
  const timeoutNs = BigInt(timeoutMs) * 1_000_000n;
  options.setConnectTimeout(timeoutNs);
  options.setFirstByteTimeout(timeoutNs);
  options.setBetweenBytesTimeout(timeoutNs);

  let future;
  try {
    future = outgoingHandler.handle(req, options);
  } catch (err) {
    throw mapWasiHttpError(err, token);
  }

  let incoming;
  try {
    while (true) {
      const ready = future.get();
      if (ready !== undefined) {
        if (ready.tag === 'err') {
          throw internalError('HTTP response future consumed twice');
        }
        if (ready.val.tag === 'err') {
          throw mapErrorCode(ready.val.val, token);
        }
        incoming = ready.val.val;
        break;
      }
      const pollable = future.subscribe();
      try {
        pollable.block();
      } finally {
        dispose(pollable);
      }
    }
  } finally {
    dispose(future);
  }

  let status: number;
  const chunks: Uint8Array[] = [];
  let totalBytes = 0;
  try {
    status = incoming.status();
    const incomingBody = incoming.consume();
    const inStream = incomingBody.stream();
    try {
      while (true) {
        let chunk: Uint8Array;
        try {
          chunk = inStream.blockingRead(MAX_READ_CHUNK);
        } catch (err) {
          const payload = unwrapPayload(err);
          if (payload && typeof payload === 'object' && 'tag' in payload) {
            if ((payload as { tag: unknown }).tag === 'closed') {
              break;
            }
          }
          throw internalError(
            `HTTP read failed: ${redactSecret(String(err), token)}`,
          );
        }
        if (chunk.byteLength === 0) {
          continue;
        }
        totalBytes += chunk.byteLength;
        if (totalBytes > MAX_REST_BODY_BYTES) {
          throw internalError('Jupyter HTTP response exceeded guest cap');
        }
        chunks.push(chunk);
      }
    } finally {
      dispose(inStream);
    }
    const trailers = IncomingBody.finish(incomingBody);
    dispose(trailers);
  } finally {
    dispose(incoming);
  }

  const merged = new Uint8Array(totalBytes);
  let pos = 0;
  for (const c of chunks) {
    merged.set(c, pos);
    pos += c.byteLength;
  }
  const text = decoder.decode(merged);

  if (status >= 200 && status < 300) {
    return text;
  }
  const snippet = redactSecret(text, token).slice(0, 512);
  if (status === 404) {
    throw notFound(`Jupyter returned 404: ${snippet}`);
  }
  throw internalError(`Jupyter HTTP ${status}: ${snippet}`);
}

function mapWasiHttpError(err: unknown, token?: string): PluginException {
  const payload = unwrapPayload(err);
  if (payload && typeof payload === 'object' && 'tag' in payload) {
    return mapErrorCode(payload as ErrorCode, token);
  }
  return internalError(redactSecret(err instanceof Error ? err.message : String(err), token));
}

function mapErrorCode(code: ErrorCode, token?: string): PluginException {
  switch (code.tag) {
    case 'HTTP-request-denied':
    case 'destination-IP-prohibited':
      return permissionDenied(
        'HTTP request denied by wasm-host policy (check [http] allowed_hosts in plugin.toml)',
      );
    case 'connection-timeout':
    case 'connection-read-timeout':
    case 'connection-write-timeout':
    case 'HTTP-response-timeout':
    case 'DNS-timeout':
      return timeoutError();
    default:
      return internalError(redactSecret(`HTTP error: ${code.tag}`, token));
  }
}

function unwrapPayload(err: unknown): unknown {
  if (err && typeof err === 'object' && 'payload' in err) {
    return (err as { payload: unknown }).payload;
  }
  return err;
}

function dispose(resource: unknown): void {
  if (resource && typeof resource === 'object' && Symbol.dispose in resource) {
    (resource as { [Symbol.dispose](): void })[Symbol.dispose]();
  }
}

function normalizeKernelSummary(raw: unknown): KernelSummary {
  const obj = (raw && typeof raw === 'object' ? raw : {}) as Record<string, unknown>;
  return {
    id: typeof obj['id'] === 'string' ? obj['id'] : '',
    name: typeof obj['name'] === 'string' ? obj['name'] : '',
    execution_state: typeof obj['execution_state'] === 'string' ? obj['execution_state'] : '',
    connections: typeof obj['connections'] === 'number' ? obj['connections'] : 0,
  };
}
