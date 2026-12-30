import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createStagingFetch, withStagingKey } from './staging-access-fetch.mjs';
import { prepare, stagingKeyNames } from './config.mjs';
import { projectFromSource } from './source.mjs';
import { deploy } from './deploy.mjs';
import { stagingAccess, stagingAccessNames, wrapEntry } from './staging-access.mjs';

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
  return { calls, original, fetch: createStagingFetch(original, credentials) };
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

// ---- A staging Worker's own key ----

const listed = ['api.example.com', 'staging-ads.example.org'];
function keyed(hosts, replies = [], change = {}) {
  const { calls, original } = platform(...replies);
  const lines = [];
  const fetch = withStagingKey(original, { STAGING_KEY_ID: 'KEY-ID', STAGING_KEY_SECRET: 'KEY-SECRET', STAGING_KEY_HOSTS: typeof hosts === 'string' ? hosts : JSON.stringify(hosts), ...change }, line => lines.push(line));
  return { calls, fetch, original, lines };
}

test('the key goes to https and the listed hosts only', async () => {
  for (const url of ['https://api.example.com/a', 'https://API.example.com/', 'https://staging-ads.example.org:443/']) {
    const { calls, fetch, lines } = keyed(listed);
    await fetch(url);
    assert.deepEqual(tokenOf(calls[0].request), ['KEY-ID', 'KEY-SECRET'], url);
    assert.deepEqual(lines, []);
  }
  for (const url of ['http://api.example.com/', 'https://api.example.com:8443/', 'https://api.example.com./', 'https://x.api.example.com/', 'https://example.com/', 'https://api.example.com.example.net/', 'https://staging-x.lascade.com/']) {
    const { calls, fetch } = keyed(listed);
    const init = { headers: { Authorization: 'Bearer app' } };
    await fetch(url, init);
    assert.deepEqual([calls.length, calls[0].input, calls[0].init === init], [1, url, true], url);
    assert.deepEqual(tokenOf(calls[0].request), [null, null], url);
  }
});

test('every redirect is judged by itself', async () => {
  const { calls, fetch } = keyed(listed, [redirect(302, 'https://staging-ads.example.org/'), redirect(307, 'https://other.example/'), redirect(302, 'https://staging-x.lascade.com/'), redirect(302, 'http://api.example.com/'), redirect(302, 'https://api.example.com/')]);
  await fetch('https://api.example.com/');
  const key = ['KEY-ID', 'KEY-SECRET'], none = [null, null];
  assert.deepEqual(calls.map(call => tokenOf(call.request)), [key, key, none, none, none, key]);
  assert.ok(calls.every(call => call.request.redirect === 'manual'));
});

test('a list that is empty or broken, or half a key, means no key and one line without values', () => {
  const lists = ['', '[]', '{}', 'null', '"api.example.com"', 'api.example.com', '["api.example.com"', [1], [''], [null], ['API.example.com'], ['https://api.example.com'], ['api.example.com/x'], ['api.example.com', '*.example.com/'], ['api.example.com:443'], ['api.example.com:8443'], ['api.example.com', '*.example.com'], ['*'], ['https://api.example.com/'], ['api.example.com?x'], ['api.example.com.'], ['-api.example.com'], ['api..example.com'], ['[::1]'], [' api.example.com'], ['a@api.example.com']];
  for (const [hosts, change] of [...lists.map(list => [list]), [listed, { STAGING_KEY_HOSTS: undefined }], [listed, { STAGING_KEY_ID: '' }], [listed, { STAGING_KEY_SECRET: undefined }]]) {
    const { fetch, original, lines } = keyed(hosts, [], change);
    assert.equal(fetch, original, JSON.stringify([hosts, change]));
    assert.equal(lines.length, 1);
    assert.match(lines[0], /^No staging key is used: /);
    assert.doesNotMatch(lines[0], /KEY-ID|KEY-SECRET|example/);
  }
});

// The files as they are uploaded, with a stand-in for the runtime's own module.
test('the entry with a key signs in with it before the app loads, and one without keeps the shared token', () => withDirectory(async root => {
  const before = globalThis.fetch;
  try {
    for (const [key, url, expected] of [[true, 'https://api.example.com/', ['KEY-ID', 'KEY-SECRET']], [false, 'https://staging-x.lascade.com/', ['ID', 'SECRET']]]) {
      const directory = join(root, String(key));
      mkdirSync(directory);
      writeFileSync(join(directory, 'index.mjs'), `export const early = fetch('${url}'); export default 'app';`);
      const config = wrapEntry(join(directory, 'wrangler.json'), { main: 'index.mjs' }, { key });
      writeFileSync(join(directory, 'runtime.mjs'), `export const env = ${JSON.stringify({ STAGING_KEY_ID: 'KEY-ID', STAGING_KEY_SECRET: 'KEY-SECRET', STAGING_KEY_HOSTS: JSON.stringify(listed), STAGING_ACCESS_CLIENT_ID: 'ID', STAGING_ACCESS_CLIENT_SECRET: 'SECRET' })};`);
      const install = join(directory, 'staging-access-install.mjs'), text = readFileSync(install, 'utf8');
      const names = key ? stagingAccessNames : stagingKeyNames;
      assert.ok(names.every(name => !text.includes(name)));
      writeFileSync(install, text.replace('cloudflare:workers', './runtime.mjs'));
      const { calls, original } = platform();
      globalThis.fetch = original;
      const app = await import(join(directory, config.main));
      await app.early;
      assert.equal(app.default, 'app');
      assert.deepEqual(tokenOf(calls[0].request), expected);
    }
  } finally { globalThis.fetch = before; }
}));

// ---- Adding it to native previews ----

const sha = 'a'.repeat(40);
const repo = 'Lascade-Co/example-web';
const base = { repo, sha, source_run_url: `https://github.com/${repo}/actions/runs/1`, project_slug: 'example-web' };
const payloads = {
  production: { ...base, branch: 'main' },
  staging: { ...base, branch: 'dev' },
  pr: { ...base, branch: 'feat/x', pr_number: 42, pr_action: 'synchronize' },
};
const appSecrets = { APP_SECRET: 'selected' };
const token = { STAGING_ACCESS_CLIENT_ID: 'token-id', STAGING_ACCESS_CLIENT_SECRET: 'token-secret' };

function source({ native = true, bindings = { images: { binding: 'IMAGES' } } } = {}) {
  return {
    pkg: { packageManager: 'pnpm@10.0.0', devDependencies: { wrangler: '4.164.0' }, scripts: { 'check:deploy': 'true', 'build:vinext': 'true' } },
    wrangler: {
      name: 'example-web', account_id: 'b'.repeat(32), ...bindings,
      ...(native ? { previews: bindings } : {}),
      env: { staging: { name: 'example-web', ...bindings }, production: { name: 'example-web', ...bindings } },
    },
    submodule_repos: [],
  };
}
const planFor = (target, options = {}, secrets = appSecrets) => prepare(payloads[target], projectFromSource(payloads[target], source(options), secrets));

async function withDirectory(run) {
  const root = mkdtempSync(join(tmpdir(), 'vinext-staging-access-test-'));
  try { return await run(root); } finally { rmSync(root, { recursive: true, force: true }); }
}

test('stagingAccess gives the token to native stg and PR previews only', () => {
  assert.deepEqual(stagingAccessNames, Object.keys(token));
  assert.deepEqual(stagingAccess(planFor('staging'), token), token);
  assert.deepEqual(stagingAccess(planFor('pr'), token), token);
  assert.equal(stagingAccess(planFor('production'), token), undefined);
  assert.equal(stagingAccess(planFor('staging', { native: false }), token), undefined);
});

test('stagingAccess is off without a token and refuses half of one', () => {
  for (const env of [{}, { STAGING_ACCESS_CLIENT_ID: '', STAGING_ACCESS_CLIENT_SECRET: ' ' }]) assert.equal(stagingAccess(planFor('pr'), env), undefined);
  for (const name of stagingAccessNames) assert.throws(() => stagingAccess(planFor('pr'), { [name]: 'value' }), /incomplete/);
  // Production never looks at it.
  assert.equal(stagingAccess(planFor('production'), { STAGING_ACCESS_CLIENT_ID: 'value' }), undefined);
});

test('stagingAccess refuses a name the app already uses', () => {
  for (const name of stagingAccessNames) {
    assert.throws(() => stagingAccess(planFor('pr', {}, { ...appSecrets, [name]: 'mine' }), token), /already uses/);
    assert.throws(() => stagingAccess(planFor('pr', { bindings: { images: { binding: name } } }), token), /already uses/);
  }
});

test('wrapEntry loads the staging fetch before the built entry', () => withDirectory(root => {
  for (const [main, extension] of [['index.js', 'js'], ['index.mjs', 'mjs']]) {
    const directory = join(root, extension);
    mkdirSync(directory);
    writeFileSync(join(directory, main), 'export default {};');
    const configPath = join(directory, 'wrangler.json');
    const config = wrapEntry(configPath, { name: 'example-web', main });
    assert.deepEqual(config, { name: 'example-web', main: `staging-access-entry.${extension}` });
    assert.deepEqual(readdirSync(directory).toSorted(), [main, `staging-access-entry.${extension}`, `staging-access-fetch.${extension}`, `staging-access-install.${extension}`].toSorted());
    const lines = readFileSync(join(directory, config.main), 'utf8').trim().split('\n');
    assert.deepEqual(lines, [`import './staging-access-install.${extension}';`, `export * from './${main}';`, `export { default } from './${main}';`]);
    assert.throws(() => wrapEntry(configPath, { name: 'example-web', main }), /already contains/);
  }
}));

test('wrapEntry keeps its files beside an entry in a subfolder', () => withDirectory(root => {
  mkdirSync(join(root, 'app'));
  writeFileSync(join(root, 'app', 'index.js'), 'export default {};');
  const config = wrapEntry(join(root, 'wrangler.json'), { main: './app/index.js' });
  assert.equal(config.main, 'app/staging-access-entry.js');
  assert.match(readFileSync(join(root, config.main), 'utf8'), /from '\.\/index\.js'/);
}));

function writeBundle(root, plan) {
  const bundleRoot = join(root, 'bundle');
  mkdirSync(join(bundleRoot, 'server'), { recursive: true });
  mkdirSync(join(bundleRoot, 'client'));
  writeFileSync(join(bundleRoot, 'server', 'index.js'), 'export default { fetch() { return new Response("ok") } };');
  writeFileSync(join(bundleRoot, 'server', 'wrangler.json'), JSON.stringify({
    name: 'example-web', account_id: 'b'.repeat(32), targetEnvironment: plan.target === 'production' ? 'production' : 'staging',
    main: 'index.js', assets: { directory: '../client', binding: 'ASSETS' }, no_bundle: true, workers_dev: true, preview_urls: true,
    images: { binding: 'IMAGES' }, previews: { images: { binding: 'IMAGES' } },
  }));
  writeFileSync(join(bundleRoot, 'vinext-release.json'), JSON.stringify({ repo, sha, target: plan.target, worker: 'example-web' }));
  const envFile = join(root, 'infisical.json');
  writeFileSync(envFile, JSON.stringify(appSecrets));
  return { bundleRoot, envFile };
}

const github = async path => {
  if (path === `/repos/${repo}/pulls/42`) return { state: 'open', draft: false, head: { sha, repo: { full_name: repo } }, base: { ref: 'main', sha: 'd'.repeat(40), repo: { full_name: repo } } };
  if (path.startsWith(`/repos/${repo}/contents/wrangler.jsonc`)) { const text = JSON.stringify(source().wrangler); return { type: 'file', encoding: 'base64', content: Buffer.from(text).toString('base64'), size: Buffer.byteLength(text) }; }
  if (path.startsWith(`/repos/${repo}/commits/`)) return { sha };
  throw new Error(`Unexpected GitHub path: ${path}`);
};

// Runs one deploy and returns what Wrangler was given. Cloudflare reports `reported` as the secrets.
async function runDeploy(root, target, env, reported) {
  const plan = planFor(target);
  const { bundleRoot, envFile } = writeBundle(root, plan);
  const seen = {};
  const secretBindings = reported.map(name => ({ name, type: 'secret_text' }));
  const cloudflare = async path => {
    if (path.endsWith('/deployments/latest')) return { id: 'deployment-id', annotations: { 'workers/tag': seen.tag }, env: Object.fromEntries(secretBindings.map(({ name, type }) => [name, { type }])) };
    if (/\/previews\/[^/]+$/.test(path)) return { id: 'preview-id', name: plan.project.preview_name, urls: ['https://example.workers.dev'] };
    if (path.endsWith('/deployments')) return { deployments: [{ versions: [{ version_id: 'version-1', percentage: 100 }] }] };
    if (path.includes('/versions?')) return { items: path.endsWith('page=1') ? [{ id: 'version-1', metadata: { created_on: '2026-01-01T00:00:00Z' }, annotations: { 'workers/tag': seen.tag } }] : [] };
    if (path.endsWith('/versions/version-1')) return { resources: { bindings: secretBindings } };
    throw new Error(`Unexpected Cloudflare path: ${path}`);
  };
  const execute = (_command, args, options) => {
    seen.tag = args[args.indexOf('--tag') + 1];
    seen.secrets = JSON.parse(readFileSync(args[args.indexOf('--secrets-file') + 1], 'utf8'));
    seen.config = JSON.parse(readFileSync(args[args.indexOf('--config') + 1], 'utf8'));
    seen.env = options.env;
  };
  seen.result = await deploy(plan, { bundleRoot, envFile, wranglerBin: '/wrangler.js', env, github, cloudflare, execute, pause: async () => {} });
  seen.serverFiles = readdirSync(join(bundleRoot, 'server')).toSorted();
  return seen;
}

for (const target of ['staging', 'pr']) test(`a ${target} preview is wrapped and gets the token as secrets`, () => withDirectory(async root => {
  const seen = await runDeploy(root, target, { ...token }, ['APP_SECRET', ...stagingAccessNames]);
  assert.equal(seen.result.state, 'deployed');
  assert.deepEqual(seen.secrets, { ...appSecrets, ...token });
  assert.deepEqual(seen.config.secrets.required, ['APP_SECRET', ...stagingAccessNames]);
  assert.equal(seen.config.main, 'staging-access-entry.js');
  assert(seen.serverFiles.includes('staging-access-entry.js'));
  for (const name of stagingAccessNames) assert.equal(Object.hasOwn(seen.env, name), false);
  assert(!JSON.stringify(seen.config).includes('token-secret'));
}));

test('a preview without its token binding fails verification', () => withDirectory(async root => {
  await assert.rejects(() => runDeploy(root, 'pr', { ...token }, ['APP_SECRET', 'STAGING_ACCESS_CLIENT_ID']), /missing a required secret binding/);
}));

test('a preview deploys as before when no token is configured', () => withDirectory(async root => {
  const seen = await runDeploy(root, 'pr', {}, ['APP_SECRET']);
  assert.equal(seen.result.state, 'deployed');
  assert.deepEqual(seen.secrets, appSecrets);
  assert.equal(seen.config.main, 'index.js');
}));

// Wrangler keeps a Preview's earlier secrets when a later upload leaves them out.
for (const target of ['staging', 'pr']) test(`a ${target} preview still deploys after the token is removed`, () => withDirectory(async root => {
  const seen = await runDeploy(root, target, {}, ['APP_SECRET', ...stagingAccessNames]);
  assert.equal(seen.result.state, 'deployed');
  assert.deepEqual(seen.secrets, appSecrets);
  assert.equal(seen.config.main, 'index.js');
}));

test('a preview still refuses any other unexpected secret', () => withDirectory(async root => {
  await assert.rejects(() => runDeploy(root, 'pr', {}, ['APP_SECRET', 'OTHER_SECRET']), /unexpected secret binding/);
}));

test('production still refuses a token left on its version', () => withDirectory(async root => {
  await assert.rejects(() => runDeploy(root, 'production', {}, ['APP_SECRET', ...stagingAccessNames]), /Unexpected remote secrets/);
}));

test('a production deploy never sees the token', () => withDirectory(async root => {
  const seen = await runDeploy(root, 'production', { ...token }, ['APP_SECRET']);
  assert.equal(seen.result.state, 'deployed');
  assert.deepEqual(seen.secrets, appSecrets);
  assert.deepEqual(seen.config.secrets.required, ['APP_SECRET']);
  assert.equal(seen.config.main, 'index.js');
  assert.deepEqual(seen.serverFiles, ['index.js', 'wrangler.json']);
  for (const name of stagingAccessNames) assert.equal(Object.hasOwn(seen.env, name), false);
}));

test('every job that downloads the controls gets the staging access files', () => {
  const workflow = readFileSync(new URL('../../.github/workflows/vinext-deploy-runner.yml', import.meta.url), 'utf8');
  const lists = [...workflow.matchAll(/scripts\/vinext\/\{([^}]+)\}\.mjs/g)].map(match => match[1].split(','));
  assert.equal(lists.length, 5);
  for (const list of lists) for (const name of ['staging-access', 'staging-access-fetch']) assert(list.includes(name), name);
  // The token reaches the two deploy steps and nothing else.
  for (const name of stagingAccessNames) assert.equal(workflow.split(`${name}: \${{ secrets.${name} }}`).length - 1, 2);
});
