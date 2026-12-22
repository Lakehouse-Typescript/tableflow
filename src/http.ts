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

/** Follow redirects only within the configured origin, including requests with custom credentials. */
export async function fetchSameOrigin(fetcher: typeof fetch, url: URL, init: RequestInit): Promise<Response> {
  const origin = url.origin;
  let current = url;
  let request = { ...init, redirect: 'manual' as const };
  for (let redirects = 0; ; redirects += 1) {
    const response = await fetcher(current, request);
    if (![301, 302, 303, 307, 308].includes(response.status)) return response;
    const location = response.headers.get('location');
    if (!location) return response;
    await response.body?.cancel();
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
