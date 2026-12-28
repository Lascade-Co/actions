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

test('a var naming something public is allowed, nested names are checked', () => {
  const wrangler = single();
  wrangler.vars = { TURNSTILE_PUBLIC_KEY: 'x', publicKey: 'x', SETTINGS: { publicToken: 'x', list: [{ region: 'x' }] } };
  make(wrangler);
  refused(w => { w.vars = { SETTINGS: { list: [{ apiKey: 'x' }] } }; }, /looks like a secret: SETTINGS\.list\.0\.apiKey/);
});

test('every binding entry needs its id or name', () => {
  const cases = [
    ['kv_namespaces', { binding: 'B' }, 'id'], ['r2_buckets', { binding: 'B' }, 'bucket_name'],
    ['d1_databases', { binding: 'B', database_name: 'd' }, 'database_id'], ['services', { binding: 'B' }, 'service'],
    ['vpc_services', { binding: 'B' }, 'service_id'], ['workflows', { binding: 'B' }, 'name'],
    ['vectorize', { binding: 'B' }, 'index_name'], ['analytics_engine_datasets', { binding: 'B' }, 'dataset'],
    ['ratelimits', { name: 'B' }, 'namespace_id'],
  ];
  for (const [key, entry, field] of cases) {
    refused(w => { w[key] = [entry]; }, new RegExp(`${key} B needs ${field}`));
    refused(w => { w[key] = [{ [field]: 'x' }]; }, new RegExp(`${key} has an entry without a binding name`));
  }
  refused(w => { w.durable_objects = { bindings: [{ name: 'B' }] }; }, /durable_objects\.bindings B needs class_name/);
  refused(w => { w.queues = { producers: [{ binding: 'B' }] }; }, /queues\.producers B needs queue/);
  refused(w => { w.queues = { consumers: [{}] }; }, /queues\.consumers.*needs queue/);
  for (const key of ['ai', 'images', 'version_metadata']) refused(w => { w[key] = {}; }, new RegExp(`${key} has an entry without a binding name`));
});

test('class transfers from another script and class deletions are left to an admin', () => {
  refused(w => { w.migrations = [{ tag: 'v1', deleted_classes: ['A'] }]; }, /deleted_classes/);
  refused(w => { w.migrations = [{ tag: 'v1', transferred_classes: [{ from: 'A', from_script: 's', to: 'A' }] }]; }, /transferred_classes/);
  refused(w => { w.migrations = {}; }, /migrations/);
  const wrangler = single();
  wrangler.migrations = [{ tag: 'v1', new_sqlite_classes: ['A'] }, { tag: 'v2', renamed_classes: [{ from: 'A', to: 'B' }] }];
  make(wrangler);
});

test('Wrangler older than the central minimum is refused', () => {
  for (const version of ['4.175.9', '3.200.0']) {
    const source = pkg();
    source.devDependencies.wrangler = version;
    assert.throws(() => make(single(), source), /4\.176\.0 or later/);
  }
  for (const version of ['4.176.1', '4.200.0', '5.0.0']) {
    const source = pkg();
    source.devDependencies.wrangler = version;
    make(single(), source);
  }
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
    refused(w => { w.assets = { directory, run_worker_first: true }; }, /assets\.directory/);
  }
  refused(w => { w.main = '../worker.ts'; }, /main/);
});

test('assets must go through the Worker, or they would skip its sign-in', () => {
  for (const run_worker_first of [undefined, false, 'true', ['/api/*'], 1]) {
    refused(w => { w.assets = { directory: 'public', run_worker_first }; }, /skip the sign-in.*run_worker_first.*true/s);
  }
});

test('the assets folder is a subfolder that holds no source', () => {
  const assets = directory => w => { w.assets = { directory, run_worker_first: true }; };
  for (const directory of ['src', './src/', '.git', 'node_modules', 'node_modules/x/dist', 'web/.cache', '.', '']) {
    refused(assets(directory), /assets\.directory/);
  }
  // Wherever main lives, its folder and any folder above it are source.
  for (const directory of ['app', 'app/worker']) {
    refused(w => { w.main = 'app/worker/index.ts'; assets(directory)(w); }, /assets\.directory/);
  }
  // Another Worker's source is as private as this one's.
  refused(w => { w.env.one.main = 'jobs/one.ts'; w.env.two.assets = { directory: 'jobs', run_worker_first: true }; }, /assets\.directory/, several);
  for (const directory of ['public', 'app/public', 'src/static']) {
    const wrangler = single();
    assets(directory)(wrangler);
    make(wrangler);
  }
});

test('the entry follows main', () => {
  assert.equal(entryName('src/worker.ts'), 'worker.js');
  assert.equal(entryName('server.mjs'), 'server.js');
});

test('the upload config is written from scratch for one deployment', () => {
  const wrangler = several();
  wrangler.env.one.assets = { directory: './public', binding: 'ASSETS', run_worker_first: true };
  wrangler.env.one.secrets = { required: ['EXAMPLE'] };
  const [one, two] = make(wrangler).deployments;
  assert.deepEqual(uploadConfig(wrangler, one), {
    name: 'example-one', account_id: account, main: 'bundle/one.js', no_bundle: true,
    compatibility_date: '2026-10-13', compatibility_flags: ['nodejs_compat'],
    workers_dev: false, preview_urls: false, observability: { enabled: true },
    kv_namespaces: [{ binding: 'CACHE', id: '1'.repeat(32) }],
    secrets: { required: ['EXAMPLE'] },
    assets: { directory: 'assets', binding: 'ASSETS', run_worker_first: true },
  });
  const upload = uploadConfig(wrangler, two);
  assert.deepEqual(upload.triggers, { crons: ['*/5 * * * *'] });
  assert.equal(upload.kv_namespaces, undefined);
  for (const key of ['build', 'routes', 'route', 'env', '$schema']) assert.equal(Object.hasOwn(upload, key), false, key);
});
