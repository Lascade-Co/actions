// The staging Worker's name, whether a site has one, and the config it gets.
import test from 'node:test';
import assert from 'node:assert/strict';
import { hasStagingWorker, shownOnStaging, stagingConfig, stagingWorkerName } from './staging-worker.mjs';

const account = 'b'.repeat(32);
const live = 'example-web';
const plan = { repo: 'Lascade-Co/example-web', project: { account_id: account, worker_name: live } };

// A sanitized bundle config with a production value of every kind in it.
const staging = {
  kv_namespaces: [{ binding: 'KV', id: 'staging-kv' }],
  r2_buckets: [{ binding: 'FILES', bucket_name: 'staging-files' }],
  services: [{ binding: 'API', service: 'staging-api' }, { binding: 'SELF', service: live }],
  queues: { producers: [{ binding: 'JOBS', queue: 'staging-jobs' }], consumers: [{ queue: 'staging-jobs' }] },
  ratelimits: [{ name: 'LIMIT', namespace_id: '2', simple: { limit: 5, period: 60 } }],
  images: { binding: 'IMAGES' },
  vars: { MODE: 'staging-mode' },
  observability: { enabled: true },
  limits: { cpu_ms: 50 },
  cache: { enabled: false },
  compatibility_date: '2026-09-02',
};
const built = () => structuredClone({
  name: live, account_id: account, compatibility_date: '2026-09-01', compatibility_flags: ['nodejs_compat'],
  main: 'entry.mjs', assets: { directory: '../client', binding: 'ASSETS' }, rules: [{ type: 'ESModule', globs: ['**/*.js'] }], no_bundle: true,
  workers_dev: true, preview_urls: true, exports: { default: { type: 'worker' } }, secrets: { required: ['APP_SECRET'] },
  vars: { MODE: 'production-mode' }, observability: { enabled: true, destinations: ['production-logs'] }, limits: { cpu_ms: 9 },
  placement: { mode: 'targeted', host: 'production-db' }, cache: { enabled: true },
  kv_namespaces: [{ binding: 'KV', id: 'production-kv' }], d1_databases: [{ binding: 'DB', database_id: 'production-db' }],
  hyperdrive: [{ binding: 'PG', id: 'production-pg' }], workflows: [{ binding: 'FLOW', name: 'production-flow', class_name: 'Flow' }],
  queues: { producers: [{ binding: 'JOBS', queue: 'production-jobs' }], consumers: [{ queue: 'production-jobs' }] },
  routes: [{ pattern: 'www.example.com', custom_domain: true }], route: 'www.example.com', triggers: { crons: ['* * * * *'] },
  tail_consumers: [{ service: 'production-tail' }], streaming_tail_consumers: [{ service: 'production-tail' }], logpush: true, migrations: [{ tag: 'v1' }],
  previews: { ...staging, tail_consumers: [{ service: 'staging-tail' }], triggers: { crons: ['* * * * *'] } },
});

test('the staging Worker has the live one\'s name and -staging', () => {
  assert.equal(stagingWorkerName(live), 'example-web-staging');
});

test('200 means there is a staging Worker, 403 and 404 that there is none', async () => {
  const asked = [];
  const answer = status => async path => {
    asked.push(path);
    if (status === 200) return { deployments: [] };
    throw new Error(`API request failed (${status}) at ${path}`);
  };
  assert.equal(await hasStagingWorker({ account_id: account, worker: live }, answer(200)), true);
  for (const status of [403, 404]) assert.equal(await hasStagingWorker({ account_id: account, worker: live }, answer(status)), false);
  for (const status of [400, 401, 429, 500, 503]) await assert.rejects(hasStagingWorker({ account_id: account, worker: live }, answer(status)), new RegExp(`\\(${status}\\)`));
  assert.deepEqual([...new Set(asked)], [`/accounts/${account}/workers/scripts/example-web-staging/deployments`]);
  // A name Cloudflare could not hold belongs to no Worker.
  assert.equal(await hasStagingWorker({ account_id: account, worker: 'a'.repeat(56) }, async () => assert.fail('no request')), false);
});

test('staging values stand at the top level and under previews', () => {
  const config = stagingConfig(built(), plan);
  assert.equal(config.name, 'example-web-staging');
  assert.equal(config.account_id, account);
  assert.equal(config.workers_dev, false);
  assert.equal(config.preview_urls, false);
  for (const level of [config, config.previews]) {
    for (const key of ['kv_namespaces', 'r2_buckets', 'ratelimits', 'images', 'vars', 'observability', 'limits', 'cache', 'compatibility_date']) assert.deepEqual(level[key], staging[key], key);
    assert.deepEqual(level.queues, { producers: staging.queues.producers });
    // The Worker's binding to itself stays one to itself.
    assert.deepEqual(level.services, [{ binding: 'API', service: 'staging-api' }, { binding: 'SELF', service: 'example-web-staging' }]);
  }
  for (const key of ['main', 'assets', 'rules', 'no_bundle', 'compatibility_flags', 'exports', 'secrets']) assert.deepEqual(config[key], built()[key], key);
});

test('nothing of production is left, and nothing that would run by itself', () => {
  const config = stagingConfig(built(), plan);
  assert.doesNotMatch(JSON.stringify(config), /production/);
  assert.doesNotMatch(JSON.stringify(config), /"example-web"/);
  for (const level of [config, config.previews]) {
    for (const key of ['routes', 'route', 'triggers', 'workflows', 'tail_consumers', 'streaming_tail_consumers', 'logpush', 'migrations', 'placement', 'd1_databases', 'hyperdrive', 'env']) assert.equal(Object.hasOwn(level, key), false, key);
    assert.equal(Object.hasOwn(level.queues, 'consumers'), false);
  }
});

test('a site with nothing to bind gets a config without bindings', () => {
  const { previews: _, ...bare } = built();
  const config = stagingConfig({ ...bare, secrets: { required: [] }, previews: {} }, plan);
  assert.deepEqual(config.previews, {});
  assert.deepEqual(Object.keys(config).sort(), ['account_id', 'assets', 'compatibility_date', 'compatibility_flags', 'exports', 'main', 'name', 'no_bundle', 'preview_urls', 'previews', 'rules', 'secrets', 'workers_dev']);
  const onlyConsumers = stagingConfig({ ...built(), previews: { queues: { consumers: [{ queue: 'q' }] } } }, plan);
  for (const level of [onlyConsumers, onlyConsumers.previews]) assert.equal(Object.hasOwn(level, 'queues'), false);
});

test('a Workflow or a Durable Object class of its own is refused', () => {
  const config = previews => ({ ...built(), previews });
  assert.throws(() => stagingConfig(config({ workflows: [{ binding: 'FLOW', name: 'staging-flow', class_name: 'Flow' }] }), plan), /Workflow/);
  assert.throws(() => stagingConfig(config({ durable_objects: { bindings: [{ name: 'ROOM', class_name: 'Room' }] } }), plan), /Durable Object/);
  const elsewhere = { bindings: [{ name: 'ROOM', class_name: 'Room', script_name: 'staging-rooms' }] };
  assert.deepEqual(stagingConfig(config({ durable_objects: elsewhere }), plan).durable_objects, elsewhere);
  assert.deepEqual(stagingConfig(config({ workflows: [] }), plan).previews, {});
  assert.throws(() => stagingConfig({ ...built(), name: 'another-web' }, plan), /live Worker/);
  assert.throws(() => stagingConfig({ ...built(), previews: undefined }, plan), /previews block/);
});

// Versions, newest first, as Cloudflare lists them; the first is active.
function worker(versions, bindings = []) {
  const items = versions.map(([message, tag], index) => ({
    id: `v${versions.length - index}`, metadata: { created_on: new Date(1e12 - index * 1000).toISOString() },
    annotations: { ...(message ? { 'workers/message': message } : {}), ...(tag ? { 'workers/tag': tag } : {}) },
  }));
  return async path => {
    if (path.endsWith('/deployments')) return { deployments: items.length ? [{ versions: [{ version_id: items[0].id, percentage: 100 }] }] : [] };
    if (path.includes('/versions?')) return { items: path.endsWith('&page=1') ? items : [] };
    return { ...items.find(item => path.endsWith(`/versions/${item.id}`)), resources: { bindings } };
  };
}
const shown = (...args) => shownOnStaging({ repo: plan.repo, account_id: account, worker: 'example-web-staging' }, worker(...args));
const sha = 'a'.repeat(40);

test('what staging shows is what its active version says', async () => {
  assert.deepEqual((await shown([[`${plan.repo}#7@${sha}`, 'run-50-abc'], [`${plan.repo}#6@${sha}`, 'run-40-abc']])).shown, { number: 7, run: 50 });
  assert.deepEqual((await shown([[`${plan.repo}@${sha}`, 'run-50-abc']])).shown, { number: undefined, run: 50 });
  // Taking a secret away makes a version without a message; the one before it still counts.
  assert.deepEqual((await shown([[], [`${plan.repo}#7@${sha}`, 'run-50-abc']], [{ type: 'secret_text', name: 'A' }])).shown, { number: 7, run: 50 });
});

test('the placeholder shows nothing', async () => {
  for (const versions of [[], [[]], [['Placeholder']]]) assert.equal((await shown(versions)).shown, undefined);
});

test('a Worker that is not this site\'s staging is left alone', async () => {
  for (const [versions, bindings] of [
    [[[`Lascade-Co/another#7@${sha}`, 'run-50-abc']]],
    [[[`Lascade-Co/another@${sha} (main)`, 'main-abc']]],
    [[[], [`Lascade-Co/another@${sha} (main)`, 'main-abc']]],
    // A live Worker of this very repo.
    [[[`${plan.repo}@${sha} (main)`, 'main-abc']]],
    [[[]], [{ type: 'kv_namespace', name: 'KV' }]],
  ]) await assert.rejects(shown(versions, bindings), /left alone/, JSON.stringify(versions));
});

test('the names of the secrets it holds are read, on the active and the latest version', async () => {
  const { secrets } = await shown([[`${plan.repo}#7@${sha}`, 'run-50-abc']], [{ type: 'secret_text', name: 'B' }, { type: 'secret_key', name: 'A' }, { type: 'plain_text', name: 'C' }]);
  assert.deepEqual(secrets, ['A', 'B']);
});
