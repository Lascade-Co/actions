// The staging Worker's name, whether a site has one, and the config it gets.
import test from 'node:test';
import assert from 'node:assert/strict';
import { stagingKeyNames } from './config.mjs';
import { hasStagingWorker, provenStagingWorker, shownOnStaging, stagingConfig, stagingKey, stagingWorkerName } from './staging-worker.mjs';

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

const site = { repo: plan.repo, account_id: account, worker: live };
const serving = { deployments: [{ versions: [{ version_id: 'v1', percentage: 100 }] }] };
// Answers with each of `results` in turn, the last one again and again: a status that
// fails, an error, or a result.
function answers(...results) {
  const asked = [];
  const cloudflare = async path => {
    const result = results[Math.min(asked.push(path), results.length) - 1];
    if (typeof result === 'number') throw new Error(`API request failed (${result}) at ${path}`);
    if (result instanceof Error) throw result;
    return result;
  };
  return { asked, cloudflare };
}
const pauses = () => { const waited = []; return { waited, pause: async ms => { waited.push(ms); } }; };

test('a served version means there is a staging Worker, a refusal that there is none', async () => {
  const there = answers(serving);
  assert.equal(await hasStagingWorker(site, there.cloudflare), true);
  assert.deepEqual(there.asked, [`/accounts/${account}/workers/scripts/example-web-staging/deployments`]);
  for (const status of [400, 401, 403, 404]) {
    const none = answers(status), { waited, pause } = pauses();
    assert.equal(await hasStagingWorker(site, none.cloudflare, { pause }), false);
    assert.deepEqual([none.asked.length, waited], [1, []], 'asked once');
  }
  // A name Cloudflare could not hold belongs to no Worker.
  assert.equal(await hasStagingWorker({ ...site, worker: 'a'.repeat(56) }, async () => assert.fail('no request')), false);
});

const network = new TypeError('fetch failed');
const oddAnswers = [undefined, null, {}, [], { deployments: null }, { deployments: {} }, { deployments: [] }, { deployments: [{}] }, { deployments: [{ versions: [] }] }];

test('an answer that proves nothing is not taken for a staging Worker', async () => {
  for (const odd of oddAnswers) await assert.rejects(hasStagingWorker(site, answers(odd).cloudflare), /unexpected answer/, JSON.stringify(odd));
});

test('only an error that may pass is asked again, a few times', async () => {
  for (const failure of [429, 500, 503, network, Object.assign(new Error('timed out'), { name: 'TimeoutError' })]) {
    const { waited, pause } = pauses();
    const passing = answers(failure, failure, serving);
    assert.equal(await hasStagingWorker(site, passing.cloudflare, { pause }), true);
    assert.equal(waited.length, 2);
    const lasting = answers(failure);
    await assert.rejects(hasStagingWorker(site, lasting.cloudflare, { pause }));
    assert.equal(lasting.asked.length, 3);
  }
  for (const failure of [409, 422, new SyntaxError('not JSON')]) {
    const once = answers(failure);
    await assert.rejects(hasStagingWorker(site, once.cloudflare, pauses()));
    assert.equal(once.asked.length, 1, String(failure));
  }
});

test('a production deploy takes only a proven staging Worker, and never fails for want of an answer', async () => {
  const lines = [], log = line => lines.push(line);
  const prove = (cloudflare, options) => provenStagingWorker(site, cloudflare, { pause: async () => {}, log, ...options });
  assert.equal(await prove(worker([[`${plan.repo}#7@${sha}`, 'run-50-abc']])), true);
  assert.equal(await prove(worker([[]])), true, 'the placeholder');
  assert.deepEqual(lines, []);
  const unproven = {
    ...Object.fromEntries([400, 401, 403, 404, 409, 429, 500, 503].map(status => [status, answers(status).cloudflare])),
    network: answers(network).cloudflare, 'not JSON': answers(new SyntaxError('x')).cloudflare,
    'another repo\'s': worker([[`Lascade-Co/another@${sha} (main)`, 'main-abc']]), 'nobody\'s': worker([[]], [{ type: 'kv_namespace', name: 'KV' }]),
    ...Object.fromEntries(oddAnswers.map((odd, index) => [`odd ${index}`, answers(odd).cloudflare])),
  };
  for (const [name, cloudflare] of Object.entries(unproven)) {
    lines.length = 0;
    assert.equal(await prove(cloudflare), false, name);
    assert.equal(lines.length, 1, name);
    assert.match(lines[0], /keeps the addresses wrangler\.jsonc gives it/, name);
  }
});

test('a production deploy does not wait long for the answer', async () => {
  const started = Date.now();
  const lines = [];
  assert.equal(await provenStagingWorker(site, () => new Promise(() => {}), { limit: 40, log: line => lines.push(line) }), false);
  assert.ok(Date.now() - started < 2000);
  assert.match(lines[0], /no answer in time/);
  // The request that hangs is given up, not left open.
  let signal;
  await provenStagingWorker(site, (_path, options) => new Promise((_, reject) => { signal = options.signal; signal.addEventListener('abort', () => reject(signal.reason)); }), { limit: 20, log() {} });
  assert.equal(signal.aborted, true);
  // Nothing is asked once the time is up.
  let asked = 0;
  await provenStagingWorker(site, async () => { asked++; throw network; }, { limit: 20, log() {}, pause: () => new Promise(resolve => setTimeout(resolve, 60)) });
  await new Promise(resolve => setTimeout(resolve, 100));
  assert.equal(asked, 1);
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
  // Naming this site's own Worker is the same thing.
  for (const script_name of [live, stagingWorkerName(live)]) assert.throws(() => stagingConfig(config({ durable_objects: { bindings: [{ name: 'ROOM', class_name: 'Room', script_name }] } }), plan), /Durable Object/, script_name);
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

test('a placeholder with only the staging key on it is still the placeholder, for production too', async () => {
  const cloudflare = bindings => async path => (path.endsWith('/deployments') ? serving : path.includes('/versions?') ? { items: path.endsWith('&page=1') ? [{ id: 'v1', metadata: { created_on: '2026-01-01T00:00:00Z' } }] : [] } : { resources: { bindings } });
  const key = stagingKeyNames.map(name => ({ type: 'secret_text', name }));
  // Half a key is no reason either: production does not judge it.
  for (const bindings of [key, key.slice(1)]) assert.equal(await provenStagingWorker(site, cloudflare(bindings), { log: () => {} }), true);
  await assert.rejects(shownOnStaging({ ...site, worker: 'example-web-staging' }, cloudflare([...key, { type: 'kv_namespace', name: 'KV' }])), { code: 'not-ours' });
});

test('a staging Worker that was never deployed to is ours when infra put the key on it, in a version of its own', async () => {
  const secret = name => ({ type: 'secret_text', name }), key = stagingKeyNames.map(secret);
  // Newest first: every secret `infra` writes makes a version, without our message.
  const world = (versions, base = { env: Object.fromEntries(stagingKeyNames.map(name => [name, { type: 'secret_text' }])) }) => async path => {
    const listed = versions.map(({ message }, index) => ({ id: `v${index}`, metadata: { created_on: new Date(1e12 - index * 1000).toISOString() }, annotations: message ? { 'workers/message': message, 'workers/tag': 'run-5-x' } : {} }));
    if (path.endsWith('/deployments')) return { deployments: [{ versions: [{ version_id: 'v0', percentage: 100 }] }] };
    if (path.includes('/versions?')) return { items: path.endsWith('&page=1') ? listed : [] };
    if (path.includes('/versions/')) return { resources: { bindings: versions[Number(path.at(-1))].bindings } };
    return { id: 'w', previews_base_config: base };
  };
  const stage = { ...site, worker: 'example-web-staging' };
  const written = [{ bindings: key }, { bindings: key.slice(0, 2) }, { bindings: key.slice(0, 1) }, { bindings: [] }];
  assert.deepEqual(await shownOnStaging(stage, world(written)), { shown: undefined, secrets: [...stagingKeyNames].sort() });
  assert.equal(await stagingKey(plan, { cloudflare: world(written) }), true);
  // On top of a deploy of ours it still shows what that one did.
  const deployed = [{ bindings: [...key, secret('APP_SECRET')] }, { bindings: [secret('APP_SECRET')], message: `${site.repo}#7@${'a'.repeat(40)}` }];
  assert.deepEqual((await shownOnStaging(stage, world(deployed))).shown, { number: 7, run: 5 });
  assert.equal(await stagingKey(plan, { cloudflare: world(deployed) }), true);
  for (const from of [1, 2]) await assert.rejects(stagingKey(plan, { cloudflare: world(written.slice(from)) }), /staging key of example-web-staging is incomplete.*infra/);
  for (const bindings of [[...key, secret('OTHER')], [secret('OTHER')], [...key, { type: 'r2_bucket', name: 'FILES' }], [...key.slice(1), { type: 'plain_text', name: stagingKeyNames[0] }]]) {
    await assert.rejects(stagingKey(plan, { cloudflare: world([{ bindings }]) }), { code: 'not-ours' });
  }
});

test('an answer about the key that says nothing stops the run, and a passing fault is asked again', async t => {
  t.mock.method(console, 'log', () => {});
  const seen = [];
  let held = [];
  const cloudflare = (...results) => async path => {
    if (path.endsWith('/deployments')) return serving;
    if (path.includes('/versions?')) return { items: path.endsWith('&page=1') ? [{ id: 'v1', metadata: { created_on: '2026-01-01T00:00:00Z' } }] : [] };
    if (path.includes('/versions/')) return { resources: { bindings: held.map(name => ({ type: 'secret_text', name })) } };
    seen.push(path);
    const result = results.length > 1 ? results.shift() : results[0];
    if (typeof result === 'number') throw new Error(`API request failed (${result}) at ${path}`);
    return result;
  };
  const { waited, pause } = pauses();
  for (const odd of [null, undefined, [], 'x']) await assert.rejects(stagingKey(plan, { cloudflare: cloudflare(odd), pause }), /unexpected answer/);
  // Today's deploys go on with a token that may not read this, unless there is a key.
  for (const status of [400, 401, 403, 404]) assert.equal(await stagingKey(plan, { cloudflare: cloudflare(status), pause }), false);
  held = stagingKeyNames.slice(0, 1);
  await assert.rejects(stagingKey(plan, { cloudflare: cloudflare(403), pause }), /deploy token may not read the Preview base settings of example-web-staging \(403\).*Workers Admin.*whole account/);
  for (const status of [400, 401, 404]) await assert.rejects(stagingKey(plan, { cloudflare: cloudflare(status), pause }), new RegExp(`failed \\(${status}\\)`));
  held = [];
  assert.deepEqual(waited, []);
  assert.equal(await stagingKey(plan, { cloudflare: cloudflare(503, { id: 'w', previews_base_config: null }), pause }), false);
  assert.deepEqual([waited, seen.at(-1)], [[500], `/accounts/${account}/workers/workers/example-web-staging`]);
});
