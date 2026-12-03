/** Zero-dependency HTTP/HTTPS streaming POST transport with optional forward proxy and HTTPS `CONNECT` tunnel support. */
import http from 'node:http';
import https from 'node:https';
import { isIP } from 'node:net';
import type { Duplex } from 'node:stream';
import tls from 'node:tls';
import {
  resolveProxyForRequest,
  stripIpv6Brackets,
  type NormalizedProxyConfig,
  type ParsedProxyUrl,
} from './proxy.js';

export type PostSseRequestInit = {
  readonly headers: readonly (readonly [string, string])[];
  readonly body: string;
  readonly signal: AbortSignal;
};

const NULL_BODY_STATUSES: ReadonlySet<number> = new Set([204, 205, 304]);

type HandoffGuard = {
  /** Detach the handoff listeners and return any error/close captured during the microtask handoff window. */
  take(): { readonly error?: Error; readonly closed: boolean };
};

/** Attach temporary error/close capture listeners to a socket before an async stage handoff so an asynchronous
 *  socket error or RST between Promise resolution and the next stage cannot escape as an uncaught `'error'` event. */
function guardSocketHandoff(socket: Duplex): HandoffGuard {
  let capturedError: Error | undefined;
  let closed = false;
  const onError = (err: Error): void => {
    capturedError ??= err;
  };
  const onClose = (): void => {
    closed = true;
  };
  socket.on('error', onError);
  socket.on('close', onClose);
  return {
    take() {
      socket.removeListener('error', onError);
      socket.removeListener('close', onClose);
      return {
        ...(capturedError === undefined ? {} : { error: capturedError }),
        closed: closed || socket.destroyed,
      };
    },
  };
}

const NOOP_ERROR_SINK = (): void => {};
const PASSIVE_ERROR_SINKS = new WeakSet<object>();

function attachPassiveErrorSink(emitter: { on(ev: string, fn: () => void): unknown }): void {
  if (!PASSIVE_ERROR_SINKS.has(emitter)) {
    PASSIVE_ERROR_SINKS.add(emitter);
    emitter.on('error', NOOP_ERROR_SINK);
  }
}

function buildOutgoingHeaders(
  entries: readonly (readonly [string, string])[],
  hostHeader: string,
  contentLength: number,
  extra?: Readonly<Record<string, string>>,
): http.OutgoingHttpHeaders {
  const out: http.OutgoingHttpHeaders = {};
  for (const [rawName, value] of entries) {
    const key = rawName.toLowerCase();
    if (key === 'host' || key === 'content-length' || key === 'proxy-authorization' || key === 'connection') continue;
    const prev = out[key];
    if (prev === undefined) {
      out[key] = value;
    } else if (Array.isArray(prev)) {
      prev.push(value);
    } else {
      out[key] = [String(prev), value];
    }
  }
  out.host = hostHeader;
  out['content-length'] = String(contentLength);
  out.connection = 'close';
  if (extra !== undefined) {
    for (const [key, value] of Object.entries(extra)) {
      out[key] = value;
    }
  }
  return out;
}

function buildWebHeaders(rawHeaders: readonly string[]): Headers {
  const headers = new Headers();
  for (let i = 0; i + 1 < rawHeaders.length; i += 2) {
    const name = rawHeaders[i]!;
    const value = rawHeaders[i + 1]!;
    try {
      headers.append(name, value);
    } catch {
      // Ignore wire header names rejected by Fetch Headers.
    }
  }
  return headers;
}

function toWebResponse(
  res: http.IncomingMessage,
  req: http.ClientRequest,
  signal: AbortSignal,
  destroyResources: () => void,
): Response {
  const status = res.statusCode ?? 502;
  const statusText = res.statusMessage ?? '';
  const headers = buildWebHeaders(res.rawHeaders);

  if (NULL_BODY_STATUSES.has(status)) {
    attachPassiveErrorSink(res);
    res.destroy();
    req.destroy();
    destroyResources();
    return new Response(null, { status, statusText, headers });
  }

  // Pause immediately so bytes are pulled deterministically by the Web ReadableStream consumer.
  res.pause();

  let settled = false;
  let ended = false;
  let streamController: ReadableStreamDefaultController<Uint8Array> | null = null;

  const cleanup = (): void => {
    signal.removeEventListener('abort', onAbort);
    res.removeListener('data', onData);
    res.removeListener('end', onEnd);
    res.removeListener('error', onError);
    res.removeListener('aborted', onPrematureClose);
    res.removeListener('close', onPrematureClose);
    attachPassiveErrorSink(res);
  };

  const failStream = (err: unknown): void => {
    if (settled) return;
    settled = true;
    cleanup();
    res.destroy();
    req.destroy();
    destroyResources();
    try {
      streamController?.error(err);
    } catch { /* controller already closed */ }
  };

  const finishStream = (): void => {
    if (settled) return;
    settled = true;
    ended = true;
    cleanup();
    try {
      streamController?.close();
    } catch { /* controller already closed */ }
    destroyResources();
  };

  const onAbort = (): void => {
    failStream(signal.reason ?? new DOMException('The operation was aborted.', 'AbortError'));
  };

  const onData = (chunk: Buffer | string): void => {
    if (settled || streamController === null) return;
    const bytes = typeof chunk === 'string'
      ? Buffer.from(chunk, 'utf8')
      : new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength);
    try {
      streamController.enqueue(bytes);
      if (streamController.desiredSize !== null && streamController.desiredSize <= 0) {
        res.pause();
      }
    } catch (err) {
      failStream(err);
    }
  };

  const onEnd = (): void => {
    finishStream();
  };

  const onError = (err: Error): void => {
    failStream(err);
  };

  const onPrematureClose = (): void => {
    if (settled || ended) return;
    if (signal.aborted) {
      failStream(signal.reason ?? new DOMException('The operation was aborted.', 'AbortError'));
      return;
    }
    failStream(new Error('stream-closed-early'));
  };

  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      streamController = controller;
      if (signal.aborted) {
        onAbort();
        return;
      }
      signal.addEventListener('abort', onAbort, { once: true });
      res.on('data', onData);
      res.on('end', onEnd);
      res.on('error', onError);
      res.on('aborted', onPrematureClose);
      res.on('close', onPrematureClose);
    },
    pull() {
      if (!settled) res.resume();
    },
    cancel() {
      if (settled) return;
      settled = true;
      cleanup();
      res.destroy();
      req.destroy();
      destroyResources();
    },
  });

  return new Response(body, { status, statusText, headers });
}

function sendForwardHttpRequest(
  url: URL,
  init: PostSseRequestInit,
  proxy: ParsedProxyUrl,
): Promise<Response> {
  return new Promise<Response>((resolve, reject) => {
    const bodyBuf = Buffer.from(init.body, 'utf8');
    const headers = buildOutgoingHeaders(
      init.headers,
      url.host,
      bodyBuf.byteLength,
      proxy.authHeader === undefined ? undefined : { 'proxy-authorization': proxy.authHeader },
    );
    const transport = proxy.protocol === 'https:' ? https : http;
    // For IP-literal `https://` proxies, explicitly pass `servername: ''` so Node's `https.Agent`
    // NEVER infers SNI or certificate identity from upstream `headers.host` (RFC 6066 + IP SAN safety).
    const req = transport.request({
      host: proxy.hostname,
      port: proxy.port,
      method: 'POST',
      path: url.href,
      agent: false,
      headers,
      ...(proxy.protocol === 'https:'
        ? { servername: isIP(proxy.hostname) === 0 ? proxy.hostname : '' }
        : {}),
    });

    let settled = false;
    const detachAbort = (): void => {
      init.signal.removeEventListener('abort', onAbort);
    };

    const fail = (err: unknown): void => {
      if (settled) return;
      settled = true;
      detachAbort();
      req.removeAllListeners('error');
      req.on('error', () => {});
      req.destroy();
      reject(err);
    };

    const onAbort = (): void => {
      fail(init.signal.reason ?? new DOMException('The operation was aborted.', 'AbortError'));
    };

    if (init.signal.aborted) {
      onAbort();
      return;
    }
    init.signal.addEventListener('abort', onAbort, { once: true });

    req.on('error', err => fail(err));
    req.on('close', () => {
      if (!settled) fail(new Error('proxy-request-closed'));
    });
    req.on('response', res => {
      if (settled) {
        attachPassiveErrorSink(res);
        res.destroy();
        return;
      }
      if (init.signal.aborted) {
        attachPassiveErrorSink(res);
        res.destroy();
        onAbort();
        return;
      }
      settled = true;
      detachAbort();
      // Keep an error sink on `req` so late socket errors do not become uncaught exceptions.
      req.removeAllListeners('error');
      req.on('error', () => {});
      resolve(toWebResponse(res, req, init.signal, () => {}));
    });

    req.end(bodyBuf);
  });
}

function openConnectTunnel(
  targetAuthority: string,
  proxy: ParsedProxyUrl,
  signal: AbortSignal,
): Promise<{ readonly socket: Duplex; readonly head: Buffer; readonly handoff: HandoffGuard }> {
  return new Promise<{ readonly socket: Duplex; readonly head: Buffer; readonly handoff: HandoffGuard }>((resolve, reject) => {
    // SECURITY INVARIANT: Send ONLY `Host` and optional `Proxy-Authorization` on `CONNECT`.
    // Upstream `Authorization`, `x-api-key`, and `provider.endpoint.headers` MUST NEVER appear on `CONNECT`.
    const connectHeaders: http.OutgoingHttpHeaders = {
      host: targetAuthority,
      ...(proxy.authHeader === undefined ? {} : { 'proxy-authorization': proxy.authHeader }),
    };

    const transport = proxy.protocol === 'https:' ? https : http;
    // For IP-literal `https://` proxies, pass `servername: ''` so Node's `https.Agent`
    // NEVER derives SNI/cert identity from `connectHeaders.host` (the upstream target authority).
    const connectReq = transport.request({
      host: proxy.hostname,
      port: proxy.port,
      method: 'CONNECT',
      path: targetAuthority,
      agent: false,
      headers: connectHeaders,
      ...(proxy.protocol === 'https:'
        ? { servername: isIP(proxy.hostname) === 0 ? proxy.hostname : '' }
        : {}),
    });

    let settled = false;
    const detachAbort = (): void => {
      signal.removeEventListener('abort', onAbort);
    };

    const fail = (err: unknown): void => {
      if (settled) return;
      settled = true;
      detachAbort();
      connectReq.removeAllListeners('error');
      connectReq.on('error', () => {});
      connectReq.destroy();
      reject(err);
    };

    const onAbort = (): void => {
      fail(signal.reason ?? new DOMException('The operation was aborted.', 'AbortError'));
    };

    if (signal.aborted) {
      onAbort();
      return;
    }
    signal.addEventListener('abort', onAbort, { once: true });

    connectReq.on('error', err => fail(err));
    connectReq.on('close', () => {
      if (!settled) fail(new Error('proxy-connect-closed'));
    });
    connectReq.on('response', res => {
      // Proxy returned a regular HTTP response instead of upgrading to a tunnel (e.g. 407/403/502).
      attachPassiveErrorSink(res);
      res.destroy();
      fail(new Error('proxy-connect-failed'));
    });
    connectReq.on('connect', (connectRes, socket, head) => {
      if (settled) {
        attachPassiveErrorSink(socket);
        socket.destroy();
        return;
      }
      if (signal.aborted) {
        attachPassiveErrorSink(socket);
        socket.destroy();
        onAbort();
        return;
      }
      if (connectRes.statusCode !== 200) {
        attachPassiveErrorSink(socket);
        socket.destroy();
        fail(new Error('proxy-connect-failed'));
        return;
      }
      settled = true;
      detachAbort();
      connectReq.removeAllListeners('error');
      connectReq.on('error', () => {});
      // Guard the socket immediately before async Promise handoff to `upgradeTunnelToTls`.
      const handoff = guardSocketHandoff(socket);
      resolve({ socket, head, handoff });
    });

    connectReq.end();
  });
}

function upgradeTunnelToTls(
  tunnelSocket: Duplex,
  head: Buffer,
  tunnelHandoff: HandoffGuard,
  targetBareHost: string,
  signal: AbortSignal,
): Promise<{ readonly tlsSocket: tls.TLSSocket; readonly handoff: HandoffGuard }> {
  return new Promise<{ readonly tlsSocket: tls.TLSSocket; readonly handoff: HandoffGuard }>((resolve, reject) => {
    const early = tunnelHandoff.take();
    if (signal.aborted) {
      attachPassiveErrorSink(tunnelSocket);
      tunnelSocket.destroy();
      reject(signal.reason ?? new DOMException('The operation was aborted.', 'AbortError'));
      return;
    }
    if (early.error !== undefined || early.closed) {
      attachPassiveErrorSink(tunnelSocket);
      tunnelSocket.destroy();
      reject(early.error ?? new Error('proxy-connect-closed'));
      return;
    }

    // Push back any piggybacked bytes received with the CONNECT 200 response BEFORE starting TLS handshake!
    if (head.length > 0) {
      tunnelSocket.unshift(head);
    }

    // Always pass `host: targetBareHost` so certificate verification checks the real target host/IP SAN
    // (rather than defaulting to `'localhost'`), while omitting `servername` on IPv4/IPv6 literals per RFC 6066.
    const tlsOptions: tls.ConnectionOptions = {
      socket: tunnelSocket,
      host: targetBareHost,
      ...(isIP(targetBareHost) === 0 ? { servername: targetBareHost } : {}),
    };
    const tlsSocket = tls.connect(tlsOptions);

    let settled = false;
    const cleanup = (): void => {
      signal.removeEventListener('abort', onAbort);
      tlsSocket.removeListener('secureConnect', onSecureConnect);
      tlsSocket.removeListener('error', onError);
      tlsSocket.removeListener('close', onClose);
      tunnelSocket.removeListener('error', onError);
    };

    const fail = (err: unknown): void => {
      if (settled) return;
      settled = true;
      cleanup();
      attachPassiveErrorSink(tlsSocket);
      attachPassiveErrorSink(tunnelSocket);
      tlsSocket.destroy();
      tunnelSocket.destroy();
      reject(err);
    };

    const onAbort = (): void => {
      fail(signal.reason ?? new DOMException('The operation was aborted.', 'AbortError'));
    };

    const onError = (err: Error): void => {
      fail(err);
    };

    const onClose = (): void => {
      fail(new Error('proxy-tls-closed'));
    };

    const onSecureConnect = (): void => {
      if (settled) return;
      if (signal.aborted) {
        onAbort();
        return;
      }
      settled = true;
      cleanup();
      // Keep passive error sink on `tunnelSocket` and guard `tlsSocket` across the async handoff.
      attachPassiveErrorSink(tunnelSocket);
      const handoff = guardSocketHandoff(tlsSocket);
      resolve({ tlsSocket, handoff });
    };

    signal.addEventListener('abort', onAbort, { once: true });
    tunnelSocket.on('error', onError);
    tlsSocket.on('error', onError);
    tlsSocket.on('close', onClose);
    tlsSocket.once('secureConnect', onSecureConnect);
  });
}

async function sendHttpsTunnelRequest(
  url: URL,
  init: PostSseRequestInit,
  proxy: ParsedProxyUrl,
): Promise<Response> {
  const targetBareHost = stripIpv6Brackets(url.hostname);
  const targetPort = url.port !== '' ? Number(url.port) : 443;
  // Bracket IPv6 literals in the CONNECT request-target & Host header (e.g. `[::1]:8443`).
  const targetAuthority = targetBareHost.includes(':')
    ? `[${targetBareHost}]:${targetPort}`
    : `${targetBareHost}:${targetPort}`;

  const { socket: tunnelSocket, head, handoff: tunnelHandoff } = await openConnectTunnel(
    targetAuthority,
    proxy,
    init.signal,
  );
  const { tlsSocket, handoff: tlsHandoff } = await upgradeTunnelToTls(
    tunnelSocket,
    head,
    tunnelHandoff,
    targetBareHost,
    init.signal,
  );

  return new Promise<Response>((resolve, reject) => {
    const destroyTunnel = (): void => {
      attachPassiveErrorSink(tlsSocket);
      attachPassiveErrorSink(tunnelSocket);
      tlsSocket.destroy();
      tunnelSocket.destroy();
    };

    const earlyTls = tlsHandoff.take();
    if (init.signal.aborted) {
      destroyTunnel();
      reject(init.signal.reason ?? new DOMException('The operation was aborted.', 'AbortError'));
      return;
    }
    if (earlyTls.error !== undefined || earlyTls.closed) {
      destroyTunnel();
      reject(earlyTls.error ?? new Error('proxy-tls-closed'));
      return;
    }

    const bodyBuf = Buffer.from(init.body, 'utf8');
    // Upstream request inside the TLS tunnel carries upstream auth/headers, NEVER `Proxy-Authorization`.
    const headers = buildOutgoingHeaders(init.headers, url.host, bodyBuf.byteLength);

    // CRITICAL: Send HTTP/1.1 directly over the already-upgraded `tlsSocket` via `http.request`
    // WITHOUT `agent` (passing `agent: false` to `https.request` creates a fresh `https.Agent`
    // that ignores `createConnection` and dials a direct second connection bypassing the tunnel!).
    const innerReq = http.request({
      method: 'POST',
      path: `${url.pathname}${url.search}`,
      headers,
      createConnection: () => tlsSocket,
    });

    let settled = false;
    const detachAbort = (): void => {
      init.signal.removeEventListener('abort', onAbort);
    };

    const fail = (err: unknown): void => {
      if (settled) return;
      settled = true;
      detachAbort();
      innerReq.removeAllListeners('error');
      innerReq.on('error', () => {});
      innerReq.destroy();
      destroyTunnel();
      reject(err);
    };

    const onAbort = (): void => {
      fail(init.signal.reason ?? new DOMException('The operation was aborted.', 'AbortError'));
    };

    init.signal.addEventListener('abort', onAbort, { once: true });

    innerReq.on('error', err => fail(err));
    innerReq.on('close', () => {
      if (!settled) fail(new Error('proxy-request-closed'));
    });
    innerReq.on('response', res => {
      if (settled) {
        attachPassiveErrorSink(res);
        res.destroy();
        destroyTunnel();
        return;
      }
      if (init.signal.aborted) {
        attachPassiveErrorSink(res);
        res.destroy();
        onAbort();
        return;
      }
      settled = true;
      detachAbort();
      innerReq.removeAllListeners('error');
      innerReq.on('error', () => {});
      attachPassiveErrorSink(tlsSocket);
      resolve(toWebResponse(res, innerReq, init.signal, destroyTunnel));
    });

    innerReq.end(bodyBuf);
  });
}

/** Issue a single streaming `POST` request (never following redirects), routing through `proxyConfig` when active.
 *  Throws raw transport/abort errors without emitting diagnostics so protocol adapters preserve abort precedence. */
export async function postSseRequest(
  url: URL,
  init: PostSseRequestInit,
  proxyConfig?: NormalizedProxyConfig,
): Promise<Response> {
  init.signal.throwIfAborted();
  const resolved = resolveProxyForRequest(proxyConfig, url);
  if (resolved.kind === 'direct') {
    return fetch(url, {
      method: 'POST',
      signal: init.signal,
      redirect: 'manual',
      headers: init.headers as [string, string][],
      body: init.body,
    });
  }
  if (url.protocol === 'http:') {
    return sendForwardHttpRequest(url, init, resolved.proxy);
  }
  if (url.protocol === 'https:') {
    return sendHttpsTunnelRequest(url, init, resolved.proxy);
  }
  return fetch(url, {
    method: 'POST',
    signal: init.signal,
    redirect: 'manual',
    headers: init.headers as [string, string][],
    body: init.body,
  });
}
