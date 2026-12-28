import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdirSync, readFileSync, readdirSync, rmSync, symlinkSync, unlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { build } from './build.mjs';
import { plan } from './contract.mjs';
import { deploy, verify } from './deploy.mjs';
import { writeMeta, fakeBundler, payload, pkg, scratch, several, sha, single } from './fixtures.test-helpers.mjs';

const account = '0'.repeat(32);
const mine = `Lascade-Co/example-service@${'c'.repeat(40)}`;
const secretBindings = names => names.map(name => ({ type: 'secret_text', name }));
const version = (id, { message = mine, secrets = ['ALPHA_SECRET', 'person@example.com'], bindings = [], at = 1, tag, trigger = 'version_upload' } = {}) => ({
  id,
  number: at,
  metadata: { source: 'wrangler', created_on: new Date(at * 1000).toISOString() },
  annotations: { ...(message ? { 'workers/message': message } : {}), ...(tag ? { 'workers/tag': tag } : {}), 'workers/triggered_by': trigger },
  resources: { script: {}, script_runtime: {}, bindings: [...secretBindings(secrets), ...bindings] },
});
// What `wrangler secret put` leaves behind: a version with the same bindings and no message.
const secretPuts = (count, { from = 2, ...change } = {}) => Array.from({ length: count }, (_, i) => version(`s${i}`, { ...change, message: null, trigger: 'secret', at: from + i })).reverse();
const secretsOf = record => record.versions.find(v => v.id === record.active).resources.bindings.filter(b => b.type === 'secret_text').map(b => b.name);
const worker = ({ versions = [version('v0')], active = versions[0].id, schedules = [], listed, percentages, deployedFrom = 'wrangler' } = {}) => ({ versions, active, schedules, listed, percentages, deployedFrom });

// One record per Worker; `upload` changes it the way a successful `wrangler deploy` would.
function world(t, { wrangler = single(), workers, upload, head = sha, secrets, adopt, accountId = account, bundler = fakeBundler(), fault } = {}) {
  const box = scratch(t);
  box.write('app/wrangler.jsonc', '{}');
  box.write('app/public/index.html', 'hi');
  const deployPlan = plan(payload(), { pkg: pkg(), wrangler });
  build(deployPlan, wrangler, { appRoot: box.path('app'), bundleRoot: box.path('bundle'), execute: bundler, env: {} });
  const state = workers ?? Object.fromEntries(deployPlan.deployments.map(d => [d.worker, worker()]));
  const uploads = [];
  const requests = [];
  const cloudflare = async path => {
    requests.push(path);
    fault?.(path, uploads.length);
    const service = /\/workers\/services\/([^/?]+)$/.exec(path)?.[1];
    if (service) {
      if (!state[service]) throw new Error(`API request failed (404) at ${path}`);
      return { id: service, default_environment: { environment: 'production', script: { id: service, last_deployed_from: state[service].deployedFrom } } };
    }
    const [, name, what, id] = /\/workers\/scripts\/([^/]+)\/([a-z]+)(?:\/([^?]+))?/.exec(path);
    const record = state[name];
    if (!record) throw new Error(`API request failed (404) at ${path}`);
    if (what === 'deployments') {
      const active = record.percentages ?? [[record.active, 100]];
      const { annotations } = record.versions.find(v => v.id === active[0][0]);
      return { deployments: [{
        source: 'wrangler', strategy: 'percentage', versions: active.map(([version_id, percentage]) => ({ version_id, percentage })),
        annotations: { ...(annotations['workers/message'] ? { 'workers/message': annotations['workers/message'] } : {}), 'workers/triggered_by': annotations['workers/triggered_by'] === 'secret' ? 'secret' : 'deployment' },
      }] };
    }
    if (what === 'secrets') return (record.listed ?? secretsOf(record)).map(secret => ({ name: secret, type: 'secret_text' }));
    if (what === 'schedules') return { schedules: record.schedules.map(cron => ({ cron, created_on: '2026-01-01T00:00:00Z', modified_on: '2026-01-01T00:00:00Z' })) };
    if (id) return record.versions.find(v => v.id === id);
    // Newest first, as Cloudflare lists them.
    return { items: path.endsWith('&page=1') ? record.versions.map(({ resources, ...item }) => item) : [] };
  };
  const execute = (command, args, options) => {
    const config = JSON.parse(readFileSync(join(options.cwd, 'wrangler.json'), 'utf8'));
    const option = flag => args.includes(flag) ? args[args.indexOf(flag) + 1] : undefined;
    const secretsAt = option('--secrets-file');
    const call = {
      command, args, options, config,
      files: readdirSync(options.cwd, { recursive: true }).map(String).sort(),
      secretsAt, secrets: secretsAt && JSON.parse(readFileSync(secretsAt, 'utf8')),
    };
    uploads.push(call);
    const record = state[config.name];
    const id = `v${uploads.length}`;
    const apply = ({ drop = false } = {}) => {
      const names = drop ? [] : [...new Set([...secretsOf(record), ...Object.keys(call.secrets ?? {})])];
      record.versions = [version(id, { message: option('--message'), tag: option('--tag'), secrets: names, at: 1000 + uploads.length }), ...record.versions];
      record.active = id;
      delete record.listed;
      if (config.triggers) record.schedules = config.triggers.crons;
    };
    if (upload) upload(config.name, record, apply, box);
    else apply();
  };
  const env = { PATH: '/bin', HOME: '/home/x', CLOUDFLARE_API_TOKEN: 'token', CLOUDFLARE_ACCOUNT_ID: accountId, SERVICE_ADOPT: adopt, GH_TOKEN: 'x', INFISICAL_CLIENT_SECRET: 'x', CLOUDFLARE_API_BASE_URL: 'https://example.com' };
  let secretsFile;
  if (secrets) {
    box.write('secrets.json', JSON.stringify(secrets));
    secretsFile = box.path('secrets.json');
  }
  const refs = [];
  const run = () => deploy(deployPlan, wrangler, {
    bundleRoot: box.path('bundle'), secretsFile, wranglerBin: '/tools/wrangler.js', env, execute,
    github: async path => { refs.push(path); return { sha: head }; }, cloudflare, pause: async () => {},
  });
  return { box, run, state, uploads, requests, refs };
}

// Refused before the first upload.
async function refusedBeforeUpload(options, pattern) {
  const made = world(...options);
  await assert.rejects(made.run(), pattern);
  assert.equal(made.uploads.length, 0);
  return made;
}

test('uploads the built bundle with a generated config and nothing else', async t => {
  const { box, run, uploads } = world(t, { wrangler: { ...single(), assets: { directory: 'public', run_worker_first: true } } });
  assert.deepEqual(await run(), { state: 'deployed' });
  const [call] = uploads;
  assert.deepEqual(call.args.slice(0, 6), ['/tools/wrangler.js', 'deploy', '--config', 'wrangler.json', '--no-bundle', '--strict']);
  assert.equal(call.args[call.args.indexOf('--message') + 1], `Lascade-Co/example-service@${sha}`);
  assert.deepEqual(call.files, ['assets', 'assets/index.html', 'bundle', 'bundle/worker.js', 'bundle/worker.js.map', 'wrangler.json']);
  assert.equal(call.config.main, 'bundle/worker.js');
  assert.deepEqual(call.options.env, { PATH: '/bin', HOME: '/home/x', CLOUDFLARE_API_TOKEN: 'token', CLOUDFLARE_ACCOUNT_ID: '0'.repeat(32), WRANGLER_SEND_METRICS: 'false', CI: 'true' });
  assert.equal(call.secretsAt, undefined);
  assert.equal(existsSync(call.options.cwd), false);
  assert.equal(existsSync(box.path('bundle')), true);
});

test('Infisical values go up in a secrets file outside the upload folder', async t => {
  const { run, uploads, state } = world(t, { secrets: { NEW_VALUE: 'n' } });
  await run();
  const [call] = uploads;
  assert.deepEqual(call.secrets, { NEW_VALUE: 'n' });
  assert.equal(call.secretsAt.startsWith(call.options.cwd), false);
  assert.equal(existsSync(call.secretsAt), false);
  assert.equal(state['example-service'].versions[0].resources.bindings.length, 3);
});

test('an empty set of values sends no secrets file', async t => {
  const { run, uploads } = world(t, { secrets: {} });
  await run();
  assert.equal(uploads[0].secretsAt, undefined);
});

test('a value named like a binding or var stops everything before the first upload', async t => {
  for (const name of ['CACHE', 'MODE']) {
    const { run, uploads } = world(t, { wrangler: several(), secrets: { [name]: 'x' } });
    await assert.rejects(run(), error => /also a binding or var/.test(error.message) && !error.message.includes(name));
    assert.equal(uploads.length, 0);
  }
});

test('a superseded commit uploads nothing', async t => {
  const { run, uploads } = world(t, { head: 'b'.repeat(40) });
  assert.deepEqual(await run(), { state: 'superseded' });
  assert.equal(uploads.length, 0);
});

test('every Worker must exist before anything is uploaded', async t => {
  const { run, uploads } = world(t, { wrangler: several(), workers: { 'example-one': worker() } });
  await assert.rejects(run(), /example-two.*admin creates it first/s);
  assert.equal(uploads.length, 0);
});

test('leftover schedules with no triggers in the config are refused before uploading', async t => {
  const { run, uploads } = world(t, { workers: { 'example-service': worker({ schedules: ['0 * * * *'] }) } });
  await assert.rejects(run(), /schedules/);
  assert.equal(uploads.length, 0);
});

test('a changed artifact is refused', async t => {
  const changes = {
    'changed file': box => writeFileSync(box.path('bundle/0/bundle/worker.js'), 'other'),
    'extra file': box => box.write('bundle/0/bundle/extra.js', 'x'),
    'missing file': box => unlinkSync(box.path('bundle/0/bundle/worker.js.map')),
    'extra config': box => box.write('bundle/wrangler.json', '{}'),
    symlink: box => symlinkSync(box.path('app/wrangler.jsonc'), box.path('bundle/0/bundle/link')),
  };
  for (const [label, change] of Object.entries(changes)) {
    const { box, run, uploads } = world(t);
    change(box);
    await assert.rejects(run(), /artifact/i, label);
    assert.equal(uploads.length, 0, label);
  }
});

test('config and env files in the bundle are refused even when the manifest lists them', async t => {
  for (const name of ['.env', '.dev.vars', 'wrangler.json', '.hidden/x.js']) {
    const { box, run, uploads } = world(t);
    box.write(`bundle/0/bundle/${name}`, '');
    const manifest = JSON.parse(readFileSync(box.path('bundle/manifest.json'), 'utf8'));
    manifest.files[`0/bundle/${name}`] = 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855';
    writeFileSync(box.path('bundle/manifest.json'), JSON.stringify(manifest));
    await assert.rejects(run(), /artifact/i, name);
    assert.equal(uploads.length, 0, name);
  }
});

test('a lost secret fails with a count and no names', async t => {
  const { run } = world(t, { upload: (name, record, apply) => apply({ drop: true }) });
  await assert.rejects(run(), error => {
    assert.match(error.message, /2 secrets/);
    assert.doesNotMatch(error.message, /ALPHA|person@/);
    return true;
  });
});

test('a failure says which Workers went live and which did not, and rolls nothing back', async t => {
  const failed = world(t, { wrangler: several(), upload: (name, record, apply) => { if (name === 'example-two') throw new Error('upload failed'); apply(); } });
  await assert.rejects(failed.run(), /Live: example-one\..*Not deployed: example-two\..*upload failed/s);
  assert.equal(failed.uploads.length, 2);
  assert.equal(failed.state['example-one'].active, 'v1');

  const late = world(t, { wrangler: several(), upload: (name, record, apply) => { apply(); if (name === 'example-one') throw new Error('schedules failed'); } });
  await assert.rejects(late.run(), /Live but failed checks: example-one\..*Not deployed: example-two\./s);
  assert.equal(late.uploads.length, 1);
});

const other = `Lascade-Co/other-service@${'d'.repeat(40)}`;

test('a Worker that another repo deployed is refused, whether that is the latest or an active version', async t => {
  for (const versions of [
    [version('v0', { message: other })],
    [version('v1', { at: 2 }), version('v0', { message: other })],
    [version('v1', { at: 2, message: other }), version('v0')],
  ]) {
    const workers = { 'example-service': worker({ versions, active: 'v0' }) };
    await refusedBeforeUpload([t, { workers, adopt: 'Lascade-Co/example-service:example-service' }], /example-service belongs to Lascade-Co\/other-service/);
  }
});

test('an upload that cannot be found afterwards says so, and nothing about secrets', async t => {
  const made = world(t, { upload: () => {} });
  await assert.rejects(made.run(), error => {
    assert.match(error.message, /State unknown: example-service\..*uploaded version of example-service was not found/s);
    assert.doesNotMatch(error.message, /secret/);
    return true;
  });
});

test('a Vinext style message names its repo too', async t => {
  await refusedBeforeUpload([t, { workers: { 'example-service': worker({ versions: [version('v0', { message: `${other} (main)` })] }) } }], /belongs to Lascade-Co\/other-service/);
});

test('ownership is checked for every Worker before the first upload', async t => {
  const workers = { 'example-one': worker(), 'example-two': worker({ versions: [version('v0', { message: other })] }) };
  await refusedBeforeUpload([t, { wrangler: several(), workers }], /example-two belongs to/);
});

test('a first deploy needs the Worker to carry the repo\'s name, or an adoption entry', async t => {
  const fresh = () => worker({ versions: [version('v0', { message: null })] });
  assert.deepEqual(await world(t, { workers: { 'example-service': fresh() } }).run(), { state: 'deployed' });

  const workers = () => ({ 'example-one': fresh(), 'example-two': fresh() });
  const refusal = /Lascade-Co\/example-service:example-one to the actions variable SERVICE_ADOPT/;
  for (const adopt of [undefined, '', 'Lascade-Co/example-service:example-on', 'Lascade-Co/other-service:example-one']) {
    await refusedBeforeUpload([t, { wrangler: several(), workers: workers(), adopt }], refusal);
  }
  const adopt = ' Lascade-Co/example-service:example-one  Lascade-Co/example-service:example-two ';
  assert.deepEqual(await world(t, { wrangler: several(), workers: workers(), adopt }).run(), { state: 'deployed' });
});

test('the config\'s account must be the runner\'s', async t => {
  for (const accountId of ['9'.repeat(32), undefined]) {
    const made = await refusedBeforeUpload([t, { accountId: accountId ?? '' }], /account_id/);
    assert.equal(made.requests.length, 0);
  }
});

test('a binding or var named like a secret already on the Worker is refused with a count', async t => {
  for (const name of ['CACHE', 'MODE']) {
    const workers = { 'example-one': worker({ versions: [version('v0', { secrets: ['CACHE', 'MODE'].filter(x => x === name) })] }), 'example-two': worker({ versions: [version('v0', { secrets: [name] })] }) };
    await refusedBeforeUpload([t, { wrangler: several(), workers }], error => /^1 binding/.test(error.message) && !error.message.includes(name));
  }
});

test('an active version with a secret the latest lacks is refused', async t => {
  const versions = [version('v1', { at: 2, secrets: [] }), version('v0')];
  await refusedBeforeUpload([t, { workers: { 'example-service': worker({ versions, active: 'v0' }) } }], error => /2 secrets/.test(error.message) && !/ALPHA|person@/.test(error.message));
  const listed = worker({ listed: ['ALPHA_SECRET', 'person@example.com', 'ONLY_LISTED'] });
  await refusedBeforeUpload([t, { workers: { 'example-service': listed } }], /1 secret/);
});

test('a traffic split is refused', async t => {
  const versions = [version('v1', { at: 2 }), version('v0')];
  const split = worker({ versions, percentages: [['v1', 50], ['v0', 50]] });
  await refusedBeforeUpload([t, { workers: { 'example-service': split } }], /traffic split/);
});

test('secrets only the version bindings know still count as lost', async t => {
  const workers = { 'example-service': worker({ listed: [] }) };
  await assert.rejects(world(t, { workers, upload: (name, record, apply) => apply({ drop: true }) }).run(), /2 secrets/);
});

// A repo upload, then a change made by hand on top of it.
const byHand = (uploaded, added) => worker({ versions: [
  version('v1', { at: 2, message: null, trigger: 'secret', bindings: [...uploaded, ...added] }),
  version('v0', { bindings: uploaded }),
] });
const logged = t => {
  const lines = [];
  t.mock.method(console, 'log', line => lines.push(line));
  return lines;
};

test('a binding or var added by hand since the repo\'s last upload is refused by name', async t => {
  const cases = [
    [{ type: 'kv_namespace', name: 'OLD_CACHE' }, /kv_namespace OLD_CACHE/],
    [{ type: 'plain_text', name: 'OLD_MODE' }, /var OLD_MODE/],
    [{ type: 'r2_bucket', name: 'CACHE' }, /r2_bucket CACHE/],
    [{ type: 'something_new', name: 'X' }, /something_new X/],
  ];
  for (const [binding, pattern] of cases) {
    const workers = { 'example-one': byHand([], [binding]), 'example-two': worker() };
    await refusedBeforeUpload([t, { wrangler: several(), workers }], pattern);
  }
  const workers = { 'example-service': byHand([{ type: 'plain_text', name: 'GONE' }], [{ type: 'plain_text', name: 'ADDED' }]) };
  await refusedBeforeUpload([t, { workers }], error => /var ADDED/.test(error.message) && !error.message.includes('GONE'));
});

test('a binding or var the repo removed from its config is dropped and named', async t => {
  const uploaded = [{ type: 'kv_namespace', name: 'OLD_CACHE' }, { type: 'plain_text', name: 'OLD_MODE' }];
  for (const versions of [
    [version('v0', { bindings: uploaded })],
    [...secretPuts(3, { bindings: uploaded }), version('v0', { bindings: uploaded })],
  ]) {
    const lines = logged(t);
    assert.deepEqual(await world(t, { workers: { 'example-service': worker({ versions }) } }).run(), { state: 'deployed' });
    assert.ok(lines.some(line => /example-service.*kv_namespace OLD_CACHE.*var OLD_MODE/.test(line)), lines.join('\n'));
  }
});

test('without an upload from this repo, anything only in Cloudflare is refused', async t => {
  const versions = [version('v0', { message: null, bindings: [{ type: 'plain_text', name: 'OLD_MODE' }] })];
  await refusedBeforeUpload([t, { workers: { 'example-service': worker({ versions }) } }], /var OLD_MODE/);
});

test('secret changes do not hide the owner', async t => {
  const other = `Lascade-Co/other-service@${'d'.repeat(40)}`;
  const behind = message => ({ 'example-one': worker({ versions: [...secretPuts(5), version('v0', { message })] }), 'example-two': worker() });
  assert.deepEqual(await world(t, { wrangler: several(), workers: behind(mine) }).run(), { state: 'deployed' });
  await refusedBeforeUpload([t, { wrangler: several(), workers: behind(other), adopt: 'Lascade-Co/example-service:example-one' }], /example-one belongs to Lascade-Co\/other-service/);
});

test('a message that names no repo is walked past', async t => {
  const versions = [version('v1', { at: 2, message: 'hotfix' }), version('v0', { message: `Lascade-Co/other-service@${'d'.repeat(40)}` })];
  await refusedBeforeUpload([t, { workers: { 'example-service': worker({ versions }) } }], /belongs to Lascade-Co\/other-service/);
});

test('the owner is read without case and from a short commit', async t => {
  const workers = message => ({ 'example-one': worker({ versions: [version('v0', { message })] }), 'example-two': worker() });
  for (const message of [`lascade-co/Example-Service@${'c'.repeat(40)}`, 'Lascade-Co/example-service@abc1234', `Lascade-Co/example-service@${'ABCDEF1'} by hand`]) {
    assert.deepEqual(await world(t, { wrangler: several(), workers: workers(message) }).run(), { state: 'deployed' }, message);
  }
  await refusedBeforeUpload([t, { wrangler: several(), workers: workers('lascade-co/other-service@abc1234') }], /example-one belongs to/);
  for (const message of ['Lascade-Co/example-service@abc123', `Lascade-Co/example-service@${'a'.repeat(41)}`]) {
    await refusedBeforeUpload([t, { wrangler: several(), workers: workers(message) }], /no deploy from a repo yet/);
  }
});

test('after a rollback, what the serving version of this repo has does not block its removal', async t => {
  const bindings = [{ type: 'plain_text', name: 'OLD_MODE' }];
  const versions = [version('new', { at: 2 }), version('old', { bindings })];
  assert.deepEqual(await world(t, { workers: { 'example-service': worker({ versions, active: 'old' }) } }).run(), { state: 'deployed' });
});

test('a Worker last changed through the API stops the run before the first upload', async t => {
  const workers = { 'example-one': worker(), 'example-two': worker({ deployedFrom: 'api' }) };
  await refusedBeforeUpload([t, { wrangler: several(), workers }], /example-two was last changed through the API.*without --strict.*service-deployment\.md/s);
  // Dashboard changes are Wrangler's to judge: --strict compares them.
  assert.deepEqual(await world(t, { workers: { 'example-service': worker({ deployedFrom: 'dash' }) } }).run(), { state: 'deployed' });
});

test('a secret the latest version lacks comes with the two ways out', async t => {
  const versions = [version('v1', { at: 2, secrets: [] }), version('v0')];
  await refusedBeforeUpload([t, { workers: { 'example-service': worker({ versions, active: 'v0' }) } }], /wrangler versions secret put.*wrangler versions deploy/s);
});

test('the walk for the owner stops after 100 versions', async t => {
  const workers = puts => ({ 'example-one': worker({ versions: [...secretPuts(puts), version('v0')] }), 'example-two': worker() });
  assert.deepEqual(await world(t, { wrangler: several(), workers: workers(99) }).run(), { state: 'deployed' });
  await refusedBeforeUpload([t, { wrangler: several(), workers: workers(100) }], /example-one has no deploy from a repo yet/);
});

test('bindings the config still declares are fine, whatever a var\'s JSON type', async t => {
  const wrangler = single();
  Object.assign(wrangler, {
    vars: { MODE: 'x', LIMITS: { a: 1 } },
    assets: { directory: 'public', binding: 'ASSETS', run_worker_first: true },
    kv_namespaces: [{ binding: 'KV', id: 'i' }], r2_buckets: [{ binding: 'R2', bucket_name: 'b' }],
    d1_databases: [{ binding: 'D1', database_name: 'd', database_id: 'i' }],
    services: [{ binding: 'SVC', service: 's' }], vpc_services: [{ binding: 'VPC', service_id: 'i' }],
    workflows: [{ binding: 'FLOW', name: 'n', class_name: 'C' }], vectorize: [{ binding: 'VEC', index_name: 'i' }],
    analytics_engine_datasets: [{ binding: 'AE', dataset: 'd' }],
    ratelimits: [{ name: 'RL', namespace_id: '1', simple: { limit: 1, period: 60 } }],
    durable_objects: { bindings: [{ name: 'DO', class_name: 'C' }] }, queues: { producers: [{ binding: 'Q', queue: 'q' }] },
    ai: { binding: 'AI' }, images: { binding: 'IMG' }, version_metadata: { binding: 'VM' },
  });
  const remote = [
    ['json', 'MODE'], ['plain_text', 'LIMITS'], ['assets', 'ASSETS'], ['kv_namespace', 'KV'], ['r2_bucket', 'R2'], ['d1', 'D1'],
    ['service', 'SVC'], ['vpc_service', 'VPC'], ['workflow', 'FLOW'], ['vectorize', 'VEC'], ['analytics_engine', 'AE'], ['ratelimit', 'RL'],
    ['durable_object_namespace', 'DO'], ['queue', 'Q'], ['ai', 'AI'], ['images', 'IMG'], ['version_metadata', 'VM'],
  ].map(([type, name]) => ({ type, name }));
  const workers = { 'example-service': worker({ versions: [version('v0', { bindings: remote })] }) };
  assert.deepEqual(await world(t, { wrangler, workers }).run(), { state: 'deployed' });
});

test('the head of main is asked for as a branch', async t => {
  const made = world(t);
  await made.run();
  assert.deepEqual(made.refs, ['/repos/Lascade-Co/example-service/commits/heads/main']);
});

test('a source map comment must name a listed file of the bundle', async t => {
  const bundler = url => (command, args) => {
    const out = args[args.indexOf('--outdir') + 1];
    mkdirSync(out, { recursive: true });
    writeFileSync(join(out, 'worker.js'), `export default {};\n//# sourceMappingURL=${url}\n`);
    writeFileSync(join(out, 'worker.js.map'), '{}');
    writeMeta(args, ['worker.js', 'worker.js.map']);
  };
  for (const url of ['../../secrets.json', '/etc/hosts', 'missing.map', 'data:application/json;base64,e30=', '../assets/index.html']) {
    await refusedBeforeUpload([t, { bundler: bundler(url) }], /source map/);
  }
  assert.deepEqual(await world(t, { bundler: bundler('worker.js.map') }).run(), { state: 'deployed' });
});

test('a module that is not the entry is checked for source map comments too', async t => {
  const bundler = (command, args, options) => {
    fakeBundler()(command, args, options);
    writeFileSync(join(args[args.indexOf('--outdir') + 1], 'note.txt'), '//# sourceMappingURL=../../secrets.json');
    writeMeta(args, ['worker.js', 'worker.js.map', 'note.txt']);
  };
  await refusedBeforeUpload([t, { bundler }], /source map/);
});

test('a failure while preparing the second Worker is summarised too', async t => {
  const made = world(t, { wrangler: several(), upload: (name, record, apply, box) => { apply(); rmSync(box.path('bundle/1'), { recursive: true }); } });
  await assert.rejects(made.run(), /Live: example-one\..*Not deployed: example-two\./s);
});

test('the final read is retried for a short while, but not after a 4xx', async t => {
  const failing = status => {
    let left = 2;
    return (path, uploaded) => {
      if (uploaded && path.endsWith('/schedules') && left-- > 0) throw new Error(`API request failed (${status}) at ${path}`);
    };
  };
  assert.deepEqual(await world(t, { fault: failing(503) }).run(), { state: 'deployed' });
  await assert.rejects(world(t, { fault: failing(403) }).run(), /API request failed \(403\)/);
  // Anything that is neither a failed check nor a 5xx is not asked again.
  let timeouts = 0;
  const hang = (path, uploaded) => {
    if (uploaded && path.endsWith('/schedules') && timeouts++ === 0) throw new Error('The operation was aborted due to timeout');
  };
  await assert.rejects(world(t, { fault: hang }).run(), /aborted due to timeout/);
  let stale;
  const late = world(t, {
    upload: (name, record, apply) => { apply(); stale = 2; record.fresh = record.active; },
    fault: (path, uploaded) => {
      const record = late.state['example-service'];
      if (uploaded && path.endsWith('/deployments') && record.fresh) record.active = stale-- > 0 ? 'v0' : record.fresh;
    },
  });
  assert.deepEqual(await late.run(), { state: 'deployed' });
});

test('verify', async () => {
  const deployment = { worker: 'example-service', env: null, crons: ['1 * * * *', '2 * * * *'] };
  const before = { secrets: ['A', 'B'] };
  const after = { secrets: ['B', 'A', 'C'], uploaded: 'v1', versions: [{ version_id: 'v1', percentage: 100 }], schedules: ['2 * * * *', '1 * * * *'] };
  await verify({ before, after, deployment });
  await assert.rejects(verify({ before, after: { ...after, secrets: ['A'] }, deployment }), /1 secret /);
  await assert.rejects(verify({ before, after: { ...after, uploaded: undefined }, deployment }), /100%/);
  await assert.rejects(verify({ before, after: { ...after, versions: [{ version_id: 'v0', percentage: 100 }] }, deployment }), /100%/);
  await assert.rejects(verify({ before, after: { ...after, versions: [{ version_id: 'v1', percentage: 50 }, { version_id: 'v0', percentage: 50 }] }, deployment }), /100%/);
  await assert.rejects(verify({ before, after: { ...after, schedules: ['1 * * * *'] }, deployment }), /schedules/);
  await verify({ before, after: { ...after, schedules: [] }, deployment: { ...deployment, crons: null } });
});
