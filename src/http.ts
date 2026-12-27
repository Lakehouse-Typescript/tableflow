import { HttpRedirectError } from './error-definitions.js';
export const MAX_TIMER_MS = 2_147_483_647;

export { HttpRedirectError } from './error-definitions.js';

export function isPermanentConnectionFailure(cause: unknown): boolean {
  const seen = new Set<unknown>();
  let current = cause;
  while (typeof current === 'object' && current !== null && !seen.has(current)) {
    seen.add(current);
    const error = current as Record<string, unknown>;
    if (
      typeof error['code'] === 'string' &&
      [
        'ENOTFOUND',
        'ERR_INVALID_URL',
        'CERT_HAS_EXPIRED',
        'DEPTH_ZERO_SELF_SIGNED_CERT',
        'UNABLE_TO_VERIFY_LEAF_SIGNATURE',
        'ERR_TLS_CERT_ALTNAME_INVALID',
      ].includes(error['code'])
    )
      return true;
    current = error['cause'];
  }
  return false;
}

function discard(response: Response): void {
  void response.body?.cancel().catch(() => undefined);
}

/** Custom transports may settle after the request deadline, or ignore cancellation entirely. */
async function fetchResponse(fetcher: typeof fetch, url: URL, init: RequestInit): Promise<Response> {
  const { signal } = init;
  if (!signal) return fetcher(url, init);
  signal.throwIfAborted();
  const pending = fetcher(url, init);
  let abort: () => void;
  const stopped = new Promise<never>((_resolve, reject) => {
    abort = () => reject(signal.reason);
    if (signal.aborted) abort();
    else signal.addEventListener('abort', abort, { once: true });
  });
  try {
    const response = await Promise.race([pending, stopped]);
    signal.throwIfAborted();
    return response;
  } finally {
    signal.removeEventListener('abort', abort!);
    if (signal.aborted) void pending.then(discard, () => undefined);
  }
}

/** Release the reader on shutdown even for a custom body that never closes. */
export async function readResponseText(response: Response, signal: AbortSignal): Promise<string> {
  if (!response.body) return '';
  const reader = response.body.getReader();
  const abort = () => {
    void reader.cancel(signal.reason).catch(() => undefined);
  };
  signal.addEventListener('abort', abort, { once: true });
  try {
    if (signal.aborted) abort();
    const decoder = new TextDecoder();
    let text = '';
    for (;;) {
      const { done, value } = await reader.read();
      signal.throwIfAborted();
      if (done) return text + decoder.decode();
      text += decoder.decode(value, { stream: true });
    }
  } finally {
    signal.removeEventListener('abort', abort);
    reader.releaseLock();
  }
}

/** Follow redirects only within the configured origin, including requests with custom credentials. */
export async function fetchSameOrigin(fetcher: typeof fetch, url: URL, init: RequestInit): Promise<Response> {
  const origin = url.origin;
  let current = url;
  let request = { ...init, redirect: 'manual' as const };
  for (let redirects = 0; ; redirects += 1) {
    const response = await fetchResponse(fetcher, current, request);
    if (![301, 302, 303, 307, 308].includes(response.status)) return response;
    const location = response.headers.get('location');
    if (!location) return response;
    discard(response);
    let next: URL;
    try {
      next = new URL(location, current);
    } catch {
      throw new HttpRedirectError('HTTP redirect has an invalid location');
    }
    if (redirects >= 5 || next.origin !== origin || next.username || next.password) {
      throw new HttpRedirectError('HTTP redirect must stay within the configured origin and redirect limit');
    }
    const method = (request.method ?? 'GET').toUpperCase();
    if (
      ((response.status === 301 || response.status === 302) && method === 'POST') ||
      (response.status === 303 && method !== 'GET' && method !== 'HEAD')
    ) {
      const headers = new Headers(request.headers);
      headers.delete('content-type');
      headers.delete('content-length');
      request = { ...request, method: 'GET', headers };
      delete request.body;
    }
    current = next;
  }
}

export function resourceSegment(value: string): string {
  if (value === '.' || value === '..') throw new TypeError('Resource identifier cannot be a dot segment');
  return encodeURIComponent(value);
}
