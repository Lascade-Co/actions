import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, readFileSync, statSync } from 'node:fs';
import { main } from './cli.mjs';
import { payload, pkg, scratch, sha, single } from './fixtures.test-helpers.mjs';

// Fake GitHub and Infisical. No test reaches a network.
function api(t, { head = sha, wrangler = `// comment\n${JSON.stringify(single())}`, secrets = [] } = {}) {
  const calls = [];
  const original = globalThis.fetch;
  t.after(() => { globalThis.fetch = original; });
  globalThis.fetch = async (url, options = {}) => {
    const { pathname, search } = new URL(url);
    calls.push({ path: pathname, search, options });
    const reply = body => ({ ok: true, status: 200, json: async () => body });
    const file = text => reply({ type: 'file', encoding: 'base64', size: Buffer.byteLength(text), content: Buffer.from(text).toString('base64') });
    if (pathname.endsWith('/contents/package.json')) return file(JSON.stringify(pkg()));
    if (pathname.endsWith('/contents/wrangler.jsonc')) return file(wrangler);
    if (pathname.endsWith('/commits/heads/main')) return reply({ sha: head });
    if (pathname.endsWith('/universal-auth/login')) return reply({ accessToken: 'x' });
    if (pathname.endsWith('/secrets/raw')) return reply({ secrets });
    if (pathname.includes('/statuses/')) return reply({});
    throw new Error(`Unexpected request ${pathname}`);
  };
  return calls;
}

const env = (box, extra = {}) => ({ PAYLOAD_JSON: JSON.stringify(payload()), GH_TOKEN: 't', GITHUB_OUTPUT: box.path('output'), ...extra });

test('preflight gives the repo for the source token and refuses extra fields', async t => {
  const box = scratch(t);
  await main('preflight', env(box));
  assert.equal(readFileSync(box.path('output'), 'utf8'), 'owner=Lascade-Co\nrepo_name=example-service\n');
  await assert.rejects(main('preflight', env(box, { PAYLOAD_JSON: JSON.stringify({ ...payload(), branch: 'main' }) })), /Unsupported request field: branch/);
});

test('plan reads both files at the commit and checks it is the head of main', async t => {
  const box = scratch(t);
  const calls = api(t);
  await main('plan', env(box));
  assert.equal(readFileSync(box.path('output'), 'utf8'), 'wrangler_version=4.176.0\n');
  assert.ok(calls.filter(call => call.path.includes('/contents/')).every(call => call.search === `?ref=${sha}`));
});

test('plan refuses a commit that is not the head of main', async t => {
  api(t, { head: 'b'.repeat(40) });
  await assert.rejects(main('plan', env(scratch(t))), /not the head of main/);
});

test('version does not check the head, so a superseded deploy can end quietly', async t => {
  const box = scratch(t);
  api(t, { head: 'b'.repeat(40) });
  await main('version', env(box));
  assert.equal(readFileSync(box.path('output'), 'utf8'), 'wrangler_version=4.176.0\n');
});

test('a broken config is named and not quoted', async t => {
  api(t, { wrangler: '{"name": "hidden-text"' });
  await assert.rejects(main('plan', env(scratch(t))), { message: 'Invalid JSONC in wrangler.jsonc' });
});

test('secrets exports the prod values to a private file', async t => {
  const box = scratch(t);
  const calls = api(t, { secrets: [{ secretKey: 'EXAMPLE', secretValue: 'v' }, { secretKey: 'BLANK', secretValue: ' ' }] });
  const request = JSON.stringify({ ...payload(), project_slug: 'example-slug' });
  await main('secrets', env(box, { PAYLOAD_JSON: request, SECRETS_FILE: box.path('s.json'), INFISICAL_DOMAIN: 'https://infisical.example.com', INFISICAL_CLIENT_ID: 'i', INFISICAL_CLIENT_SECRET: 's' }));
  assert.deepEqual(JSON.parse(readFileSync(box.path('s.json'), 'utf8')), { EXAMPLE: 'v' });
  assert.equal(statSync(box.path('s.json')).mode & 0o777, 0o600);
  assert.match(calls.at(-1).search, /environment=prod/);
});

test('without a project slug Infisical is not touched', async t => {
  const box = scratch(t);
  const calls = api(t);
  await main('secrets', env(box, { SECRETS_FILE: box.path('s.json') }));
  assert.equal(calls.length, 0);
  assert.equal(existsSync(box.path('s.json')), false);
});

test('status goes on the commit', async t => {
  const calls = api(t);
  await main('status', env(scratch(t), { STATUS_STATE: 'success', STATUS_URL: 'https://example.com', DEPLOY_STATE: 'superseded' }));
  assert.equal(calls[0].path, `/repos/Lascade-Co/example-service/statuses/${sha}`);
  assert.deepEqual(JSON.parse(calls[0].options.body), { state: 'success', context: 'service-deploy/production', target_url: 'https://example.com', description: 'Superseded by a newer commit' });
});
