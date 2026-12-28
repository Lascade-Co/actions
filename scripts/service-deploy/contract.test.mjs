import test from 'node:test';
import assert from 'node:assert/strict';
import { entryName, plan, uploadConfig, validatePayload } from './contract.mjs';
import { account, payload, pkg, several, sha, single } from './fixtures.test-helpers.mjs';

const make = (wrangler = single(), source = pkg(), request = payload()) => plan(request, { pkg: source, wrangler });
const refused = (change, pattern, base = single) => {
  const wrangler = base();
  change(wrangler);
  assert.throws(() => make(wrangler), pattern);
};

test('one Worker when the top level has main', () => {
  assert.deepEqual(make(), {
    repo: 'Lascade-Co/example-service', sha, account_id: account,
    deployments: [{ worker: 'example-service', env: null, crons: null }],
    wrangler_version: '4.176.0', infisical_project_slug: '',
  });
});

test('every env in order when the top level has no main', () => {
  assert.deepEqual(make(several()).deployments, [
    { worker: 'example-one', env: 'one', crons: null },
    { worker: 'example-two', env: 'two', crons: ['*/5 * * * *'] },
  ]);
});

test('a project slug is carried', () => {
  assert.equal(make(single(), pkg(), { ...payload(), project_slug: 'example-slug' }).infisical_project_slug, 'example-slug');
});

test('the request names a repo and a commit and nothing else', () => {
  for (const extra of ['worker', 'command', 'branch', 'pr_number', 'environment']) {
    assert.throws(() => validatePayload({ ...payload(), [extra]: 'x' }), new RegExp(`Unsupported request field: ${extra}`));
  }
  for (const [key, value] of [['repo', 'Other-Org/example-service'], ['repo', 'Lascade-Co/..'], ['sha', 'main'], ['source_run_url', 'https://example.com/1'], ['project_slug', 'a b']]) {
    assert.throws(() => validatePayload({ ...payload(), [key]: value }), undefined, `${key}=${value}`);
  }
  assert.equal(validatePayload({ ...payload(), project_slug: '' }).project_slug, '');
});

test('the repo pins pnpm, wrangler and check:deploy', () => {
  const bad = [
    [p => { p.devDependencies.wrangler = '^4.176.0'; }, /exact Wrangler version/],
    [p => { delete p.devDependencies; }, /exact Wrangler version/],
    [p => { p.packageManager = 'npm@11.0.0'; }, /pnpm/],
    [p => { delete p.scripts['check:deploy']; }, /check:deploy/],
  ];
  for (const [change, pattern] of bad) {
    const source = pkg();
    change(source);
    assert.throws(() => make(single(), source), pattern);
  }
});

test('refused settings are named', () => {
  refused(w => { w.routes = []; }, /routes/);
  refused(w => { w.route = 'example.com/*'; }, /route/);
  refused(w => { w.build = { command: 'x' }; }, /build/);
  refused(w => { w.env.two.build = { command: 'x' }; }, /build/, several);
  refused(w => { w.hyperdrive = []; }, /Unsupported key in wrangler\.jsonc: hyperdrive/);
  refused(w => { w.env.one.send_email = []; }, /env\.one\.send_email/, several);
  refused(w => { w.env.one.no_bundle = true; }, /env\.one\.no_bundle/, several);
  refused(w => { w.secrets = { required: [], other: 1 }; }, /secrets\.other/);
  refused(w => { w.assets = { directory: 'public', other: 1 }; }, /assets\.other/);
  refused(w => { w.triggers = { events: [] }; }, /triggers\.events/);
  refused(w => { w.durable_objects = { bindings: [], other: 1 }; }, /durable_objects\.other/);
  refused(w => { w.queues = { other: [] }; }, /queues\.other/);
  refused(w => { w.kv_namespaces = {}; }, /kv_namespaces/);
});

test('workers.dev and preview URLs must be switched off', () => {
  for (const key of ['workers_dev', 'preview_urls']) {
    refused(w => { delete w[key]; }, new RegExp(key));
    refused(w => { w[key] = true; }, new RegExp(key));
    refused(w => { w.env.two[key] = true; }, new RegExp(key), several);
  }
});

test('a var that looks like a secret is refused', () => {
  for (const name of ['API_TOKEN', 'CLIENT_SECRET', 'DB_PASSWORD', 'SIGNING_KEY', 'apiKey', 'PRIVATE_PEM', 'CH_PASS']) {
    refused(w => { w.vars = { [name]: 'x' }; }, new RegExp(`looks like a secret: ${name}`));
  }
  const wrangler = single();
  wrangler.vars = { MODE: 'x', ACCESS_TEAM_DOMAIN: 'x', KEYWORDS: 'x', PASSTHROUGH: 'x' };
  make(wrangler);
});

test('one account, valid and distinct Worker names', () => {
  refused(w => { w.env.two.account_id = '9'.repeat(32); }, /account_id/, several);
  refused(w => { delete w.account_id; }, /account_id/);
  refused(w => { w.env.two.name = 'example-one'; }, /distinct/, several);
  refused(w => { delete w.env.two.name; }, /env\.two needs its own name/, several);
  refused(w => { delete w.env.two.main; }, /main/, several);
  refused(w => { w.env = {}; }, /main/, several);
  refused(w => { w.env = { one: {} }; }, /env/);
});

test('bindings at the top level of a several-Worker config would be dropped, so they are refused', () => {
  refused(w => { w.kv_namespaces = []; }, /kv_namespaces.*each env/, several);
  refused(w => { w.vars = { MODE: 'x' }; }, /vars.*each env/, several);
});

test('D1 migrations are not applied, so migrations_dir is refused', () => {
  refused(w => { w.d1_databases = [{ binding: 'DB', database_name: 'example', database_id: 'x', migrations_dir: 'sql' }]; }, /migrations are not applied/);
});

test('paths stay inside the repo', () => {
  for (const directory of ['../public', '/public', '.', './', 'a/../..', '']) {
    refused(w => { w.assets = { directory }; }, /assets\.directory/);
  }
  refused(w => { w.main = '../worker.ts'; }, /main/);
});

test('the entry follows main', () => {
  assert.equal(entryName('src/worker.ts'), 'worker.js');
  assert.equal(entryName('server.mjs'), 'server.js');
});

test('the upload config is written from scratch for one deployment', () => {
  const wrangler = several();
  wrangler.env.one.assets = { directory: './public', binding: 'ASSETS' };
  wrangler.env.one.secrets = { required: ['EXAMPLE'] };
  const [one, two] = make(wrangler).deployments;
  assert.deepEqual(uploadConfig(wrangler, one), {
    name: 'example-one', account_id: account, main: 'bundle/one.js', no_bundle: true,
    compatibility_date: '2026-10-13', compatibility_flags: ['nodejs_compat'],
    workers_dev: false, preview_urls: false, observability: { enabled: true },
    kv_namespaces: [{ binding: 'CACHE', id: '1'.repeat(32) }],
    secrets: { required: ['EXAMPLE'] },
    assets: { directory: 'assets', binding: 'ASSETS' },
  });
  const upload = uploadConfig(wrangler, two);
  assert.deepEqual(upload.triggers, { crons: ['*/5 * * * *'] });
  assert.equal(upload.kv_namespaces, undefined);
  for (const key of ['build', 'routes', 'route', 'env', '$schema']) assert.equal(Object.hasOwn(upload, key), false, key);
});
