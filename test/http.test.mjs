import assert from 'node:assert/strict';
import test from 'node:test';
import {
  fetchSameOrigin,
  HttpRedirectError,
  isPermanentConnectionFailure,
  resourceSegment,
} from '../dist/http.js';

test('follows redirects with the appropriate request method and body', async () => {
  for (const [status, method, expected] of [
    [301, 'POST', 'GET'],
    [302, 'POST', 'GET'],
    [303, 'PUT', 'GET'],
    [307, 'POST', 'POST'],
    [308, 'PUT', 'PUT'],
  ]) {
    const requests = [];
    const response = await fetchSameOrigin(
      async (url, init) => {
        requests.push({ url: url.href, init });
        return requests.length === 1
          ? new Response('redirect', { status, headers: { location: '/next' } })
          : new Response('done');
      },
      new URL('https://example.test/start'),
      { method, body: 'payload', headers: { 'content-type': 'text/plain' } },
    );
    assert.equal(await response.text(), 'done');
    assert.equal(requests[1].url, 'https://example.test/next');
    assert.equal(requests[1].init.method, expected);
    assert.equal(requests[1].init.body, expected === 'GET' ? undefined : 'payload');
    if (expected === 'GET') assert.equal(requests[1].init.headers.has('content-type'), false);
  }
});

test('reports unusable redirects and returns responses without a location', async () => {
  const url = new URL('https://example.test/start');
  const response = await fetchSameOrigin(async () => new Response(null, { status: 302 }), url, {});
  assert.equal(response.status, 302);
  for (const location of ['http://[', 'https://other.test/next']) {
    await assert.rejects(
      fetchSameOrigin(async () => new Response(null, { status: 302, headers: { location } }), url, {}),
      HttpRedirectError,
    );
  }
  await assert.rejects(
    fetchSameOrigin(
      async () => new Response(null, { status: 302, headers: { location: '/start' } }),
      url,
      {},
    ),
    HttpRedirectError,
  );
});

test('classifies connection failures through error causes and encodes resource names', () => {
  const cause = Object.assign(new Error('certificate expired'), { code: 'CERT_HAS_EXPIRED' });
  assert.equal(isPermanentConnectionFailure(new Error('request failed', { cause })), true);
  const circular = new Error('temporary failure');
  circular.cause = circular;
  assert.equal(isPermanentConnectionFailure(circular), false);
  assert.equal(resourceSegment('orders/value'), 'orders%2Fvalue');
  assert.throws(() => resourceSegment('..'), TypeError);
});
