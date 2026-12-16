import test from 'node:test';
import assert from 'node:assert/strict';
import { createStagingFetch } from './staging-access-fetch.mjs';

const credentials = () => ({ id: 'ID', secret: 'SECRET' });
const redirect = (status, location) => () => new Response(null, { status, headers: { location } });
const tokenOf = request => [request.headers.get('cf-access-client-id'), request.headers.get('cf-access-client-secret')];

// A platform fetch that records what it was given and answers from `replies`.
function platform(...replies) {
  const calls = [];
  const original = async (input, init) => {
    const request = input instanceof Request ? input : new Request(input, init);
    const bodyUsed = request.bodyUsed;
    calls.push({ input, init, request, bodyUsed, body: await request.clone().text() });
    return (replies.shift() ?? (() => new Response('ok')))();
  };
  return { calls, fetch: createStagingFetch(original, credentials) };
}

test('adds both headers for a staging host', async () => {
  const { calls, fetch } = platform();
  const response = await fetch('https://staging-x.lascade.com/api', { headers: { Authorization: 'Bearer app' } });
  assert.equal(await response.text(), 'ok');
  assert.equal(calls.length, 1);
  assert.deepEqual(tokenOf(calls[0].request), ['ID', 'SECRET']);
  assert.equal(calls[0].request.headers.get('authorization'), 'Bearer app');
});

test('accepts a URL and a Request for a staging host', async () => {
  const { calls, fetch } = platform();
  await fetch(new URL('https://staging-x.lascade.com/a'));
  await fetch(new Request('https://staging-x.lascade.com/b', { method: 'POST', body: 'hello' }));
  assert.deepEqual(calls.map(call => tokenOf(call.request)), [['ID', 'SECRET'], ['ID', 'SECRET']]);
  assert.equal(calls[1].body, 'hello');
});

test('passes other hosts through untouched', async () => {
  for (const url of ['https://app.example/', 'https://staging-x.lascade.com.example.com/', 'http://staging-x.lascade.com/', 'https://x.staging-x.lascade.com/']) {
    const { calls, fetch } = platform();
    const init = { headers: { Authorization: 'Bearer app' } };
    await fetch(url, init);
    assert.equal(calls[0].input, url);
    assert.equal(calls[0].init, init);
    assert.deepEqual(tokenOf(calls[0].request), [null, null], url);
  }
});

test("leaves another host's Request body unread", async () => {
  const { calls, fetch } = platform();
  const request = new Request('https://app.example/', { method: 'POST', body: 'hello' });
  await fetch(request);
  assert.equal(calls[0].input, request);
  assert.equal(calls[0].bodyUsed, false);
  assert.equal(calls[0].body, 'hello');
});

test('leaves an invalid URL for the platform to reject', async () => {
  const { calls, fetch } = platform();
  await assert.rejects(() => fetch('/relative'), TypeError);
  assert.equal(calls.length, 0);
});

test('drops the token when a redirect leaves staging', async () => {
  const { calls, fetch } = platform(redirect(302, 'https://other.example/'));
  await fetch('https://staging-x.lascade.com/', { headers: { Authorization: 'Bearer app', Cookie: 'session=1' } });
  assert.equal(calls[1].request.url, 'https://other.example/');
  assert.deepEqual(tokenOf(calls[1].request), [null, null]);
  assert.equal(calls[1].request.headers.get('authorization'), null);
  assert.equal(calls[1].request.headers.get('cookie'), null);
});

test('keeps the token and body on a 307 within staging', async () => {
  const { calls, fetch } = platform(redirect(307, '/next'));
  const response = await fetch('https://staging-x.lascade.com/', { method: 'POST', body: 'hello' });
  assert.equal(await response.text(), 'ok');
  assert.equal(calls[1].request.url, 'https://staging-x.lascade.com/next');
  assert.equal(calls[1].request.method, 'POST');
  assert.equal(calls[1].body, 'hello');
  assert.deepEqual(tokenOf(calls[1].request), ['ID', 'SECRET']);
});

test('turns a redirected POST into a GET on 302 and 303', async () => {
  for (const status of [302, 303]) {
    const { calls, fetch } = platform(redirect(status, '/next'));
    await fetch('https://staging-x.lascade.com/', { method: 'POST', body: '{}', headers: { 'Content-Type': 'application/json' } });
    assert.equal(calls[1].request.method, 'GET');
    assert.equal(calls[1].body, '');
    assert.equal(calls[1].request.headers.get('content-type'), null);
  }
});

test('returns the 3xx when redirect is manual and throws when it is error', async () => {
  const manual = platform(redirect(302, '/next'));
  assert.equal((await manual.fetch('https://staging-x.lascade.com/', { redirect: 'manual' })).status, 302);
  assert.equal(manual.calls.length, 1);
  const error = platform(redirect(302, '/next'));
  await assert.rejects(() => error.fetch('https://staging-x.lascade.com/', { redirect: 'error' }), TypeError);
  assert.equal(error.calls.length, 1);
});

test('stops after 20 redirects', async () => {
  const { calls, fetch } = platform(...Array.from({ length: 30 }, () => redirect(302, '/again')));
  await assert.rejects(() => fetch('https://staging-x.lascade.com/'), { name: 'TypeError', message: 'Too many redirects' });
  assert.equal(calls.length, 21);
});

test('keeps the abort signal after a redirect', async () => {
  const controller = new AbortController();
  const { calls, fetch } = platform(redirect(302, '/next'));
  await fetch('https://staging-x.lascade.com/', { signal: controller.signal });
  controller.abort();
  assert.equal(calls[1].request.signal.aborted, true);
});
