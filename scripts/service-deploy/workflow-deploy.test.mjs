// A Worker with `workflows`: the deploy token may not call the Workflows API, so
// the runner uploads a version and then puts it live.
import test from 'node:test';
import assert from 'node:assert/strict';
import { appendFileSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { build } from './build.mjs';
import { plan, previewConfig, uploadConfig } from './contract.mjs';
import { deploy } from './deploy.mjs';
import { account, fakeBundler, payload, pkg, scratch, sha, single } from './fixtures.test-helpers.mjs';

const old = 'c'.repeat(40);
const worker = 'example-service';
const entry = () => ({ binding: 'ORDERS', name: 'example-orders', class_name: 'Orders' });
const config = change => ({ ...single(), workflows: [entry()], ...change });
// A Workflow binding as the versions API reports it.
const bound = (change = {}) => ({ type: 'workflow', name: 'ORDERS', workflow_name: 'example-orders', class_name: 'Orders', ...change });
const secret = { type: 'secret_text', name: 'ALPHA' };
const version = (id, { at = 1, bindings = [bound(), secret], message = `Lascade-Co/example-service@${old}`, tag } = {}) => ({
  id, number: at,
  metadata: { source: 'wrangler', created_on: new Date(at * 1000).toISOString() },
  annotations: { 'workers/message': message, ...(tag ? { 'workers/tag': tag } : {}), 'workers/triggered_by': 'version_upload' },
  resources: { bindings },
});

// `previous` is wrangler.jsonc at the commit that is serving. `uploaded` changes
// the new version's bindings; `fail` names the Wrangler command that fails.
function world(t, { wrangler = config(), previous = config(), serving = [bound(), secret], message, schedules = [], subdomain = { enabled: false, previews_enabled: false },
  migrationTag, uploaded, fail, secrets, meanwhile, fault, writeFault, reports = 'v1', folder, lag = 0 } = {}) {
  const box = scratch(t);
  box.write(`app/${folder ? `${folder}/` : ''}wrangler.jsonc`, '{}');
  const deployPlan = plan({ ...payload(), ...(folder ? { folder } : {}) }, { pkg: pkg(), wrangler });
  build(deployPlan, wrangler, { appRoot: box.path('app'), bundleRoot: box.path('bundle'), execute: fakeBundler(), env: {} });
  message ??= `Lascade-Co/example-service@${old}${folder ? ` folder=${folder}` : ''}`;
  const state = { versions: [version('v0', { bindings: serving, message })], active: 'v0', schedules, subdomain };
  const calls = [];
  const writes = [];
  const reads = [];
  const cloudflare = async (path, options) => {
    if (options?.method) {
      writes.push({ path, method: options.method, body: JSON.parse(options.body), live: state.active });
      writeFault?.(path);
      if (path.endsWith('/schedules')) state.schedules = JSON.parse(options.body).map(item => item.cron);
      if (path.endsWith('/subdomain')) state.subdomain = JSON.parse(options.body);
      return {};
    }
    reads.push(path);
    fault?.(path, calls);
    if (/\/workflows\//.test(path)) throw new Error(`API request failed (403) at ${path}`);
    if (path.includes('/workers/services/')) return { default_environment: { script: { last_deployed_from: 'wrangler', ...(migrationTag ? { migration_tag: migrationTag } : {}) } } };
    const [, what, id] = /\/workers\/scripts\/[^/]+\/([a-z]+)(?:\/([^?]+))?/.exec(path);
    if (what === 'deployments') return { deployments: [{ versions: [{ version_id: state.active, percentage: 100 }] }] };
    if (what === 'secrets') return [{ name: 'ALPHA' }];
    if (what === 'schedules') return { schedules: state.schedules.map(cron => ({ cron })) };
    if (what === 'subdomain') return state.subdomain;
    // A new version may be neither listed nor readable for a moment.
    const unseen = v => v.id === 'v1' && lag > 0;
    if (id) {
      const found = state.versions.find(v => v.id === id && !unseen(v));
      if (!found) throw new Error(`API request failed (404) at ${path}`);
      return found;
    }
    const items = state.versions.filter(v => !unseen(v)).map(({ resources, ...item }) => item);
    if (path.endsWith('&page=1') && state.versions.some(v => v.id === 'v1')) lag--;
    return { items: path.endsWith('&page=1') ? items : [] };
  };
  const execute = (command, args, options) => {
    const kind = args[1] === 'versions' ? `versions ${args[2]}` : args[1];
    const option = flag => args.includes(flag) ? args[args.indexOf(flag) + 1] : undefined;
    const settings = JSON.parse(readFileSync(join(options.cwd, 'wrangler.json'), 'utf8'));
    calls.push({ kind, args, settings, env: options.env });
    if (fail === kind) throw new Error(`wrangler ${kind} failed`);
    if (kind === 'versions deploy') {
      state.active = args[3].split('@')[0];
      return;
    }
    const at = option('--secrets-file');
    const sent = at ? Object.keys(JSON.parse(readFileSync(at, 'utf8'))).map(name => ({ type: 'secret_text', name })) : [];
    const next = [...(settings.unsafe?.bindings ?? []), secret, ...sent];
    state.versions = [version('v1', { at: 100, bindings: uploaded ? uploaded(next) : next, message: option('--message'), tag: option('--tag') }), ...state.versions];
    if (kind === 'deploy') state.active = 'v1';
    if (kind === 'versions upload') {
      appendFileSync(options.env.WRANGLER_OUTPUT_FILE_PATH, `${JSON.stringify({ type: 'wrangler-session', version: 1 })}\n${JSON.stringify({ type: 'version-upload', version: 1, worker_name: worker, version_id: reports })}\n`);
      meanwhile?.(state);
    }
  };
  const github = async path => {
    if (path.includes('/contents/')) {
      assert.equal(path, `/repos/Lascade-Co/example-service/contents/${folder ? `${folder}/` : ''}wrangler.jsonc?ref=${old}`);
      return { type: 'file', encoding: 'base64', size: 10, content: Buffer.from(`// as deployed\n${JSON.stringify(previous)}`).toString('base64') };
    }
    if (path.includes('/statuses')) return [];
    return { sha };
  };
  let secretsFile;
  if (secrets) {
    box.write('secrets.json', JSON.stringify(secrets));
    secretsFile = box.path('secrets.json');
  }
  const env = { PATH: '/bin', HOME: '/home/x', CLOUDFLARE_API_TOKEN: 'token', CLOUDFLARE_ACCOUNT_ID: account };
  const run = () => deploy(deployPlan, wrangler, { bundleRoot: box.path('bundle'), secretsFile, wranglerBin: '/tools/wrangler.js', env, execute, github, cloudflare, pause: async () => {} });
  return { run, state, calls, writes, reads };
}
const kinds = made => made.calls.map(call => call.kind);
const last = path => path.split('/').at(-1);

async function refused(t, options, pattern) {
  const made = world(t, options);
  await assert.rejects(made.run(), pattern);
  assert.deepEqual(made.calls, []);
  assert.deepEqual(made.writes, []);
}

test('the generated config binds the Workflow without naming it as one', () => {
  const upload = uploadConfig(config(), { env: null });
  assert.equal('workflows' in upload, false);
  assert.deepEqual(upload.unsafe, { bindings: [{ type: 'workflow', name: 'ORDERS', workflow_name: 'example-orders', class_name: 'Orders' }] });
  const own = config({ workflows: [{ ...entry(), script_name: worker, limits: { steps: 5 } }] });
  assert.deepEqual(uploadConfig(own, { env: null }).unsafe.bindings, [{ type: 'workflow', name: 'ORDERS', workflow_name: 'example-orders', class_name: 'Orders', script_name: worker }]);
});

test('observability left out is switched off, as `wrangler deploy` does', () => {
  const { observability, ...without } = config();
  assert.deepEqual(uploadConfig(without, { env: null }).observability, { enabled: false });
  const { observability: kept, workflows, ...plain } = config();
  assert.equal('observability' in uploadConfig(plain, { env: null }), false);
  assert.equal('unsafe' in uploadConfig(plain, { env: null }), false);
});

test('a repo cannot write unsafe itself', () => {
  assert.throws(() => plan(payload(), { pkg: pkg(), wrangler: config({ unsafe: { bindings: [] } }) }), /Unsupported key in wrangler.jsonc: unsafe/);
});

test('a Workflow Worker cannot declare queue consumers or unknown workflow settings', () => {
  for (const [change, pattern] of [
    [{ queues: { consumers: [{ queue: 'example-queue' }] } }, /queues\.consumers/],
    [{ workflows: [{ ...entry(), retries: 3 }] }, /workflows\.retries/],
    [{ workflows: [{ binding: 'ORDERS', name: 'example-orders' }] }, /class_name/],
  ]) assert.throws(() => plan(payload(), { pkg: pkg(), wrangler: config(change) }), pattern);
});

test('uploads a version, reads it back, then puts it live', async t => {
  // Cloudflare may name the Worker's own script on the binding.
  const made = world(t, { secrets: { NEW: 'n' }, serving: [bound({ script_name: worker }), secret] });
  assert.deepEqual(await made.run(), { state: 'deployed' });
  assert.deepEqual(kinds(made), ['versions upload', 'versions deploy']);
  const [upload, live] = made.calls;
  assert.deepEqual(upload.args.slice(1, 7), ['versions', 'upload', '--config', 'wrangler.json', '--no-bundle', '--strict']);
  assert.equal(upload.args[upload.args.indexOf('--message') + 1], `Lascade-Co/example-service@${sha}`);
  assert.match(upload.args[upload.args.indexOf('--tag') + 1], /^svc-a{12}-/);
  assert.ok(upload.args.includes('--secrets-file'));
  assert.deepEqual(live.args.slice(1), ['versions', 'deploy', 'v1@100', '-y', '--config', 'wrangler.json', '--message', `Lascade-Co/example-service@${sha}`]);
  assert.equal(made.state.active, 'v1');
  assert.deepEqual(made.writes, []);
  assert.equal(made.reads.some(path => path.includes('/workflows/')), false);
});

test('a Worker without workflows is deployed as before', async t => {
  const { workflows, ...plain } = config();
  const made = world(t, { wrangler: plain, serving: [secret] });
  await made.run();
  assert.deepEqual(kinds(made), ['deploy']);
  assert.equal(made.calls[0].env.WRANGLER_OUTPUT_FILE_PATH, undefined);
});

test('a new, renamed, re-classed or foreign Workflow is refused with the command for an admin', async t => {
  const command = /pnpm exec wrangler deploy --message "Lascade-Co\/example-service@\$\(git rev-parse HEAD\)"/;
  for (const options of [
    { serving: [secret] },
    { wrangler: config({ workflows: [entry(), { binding: 'MORE', name: 'example-more', class_name: 'More' }] }) },
    { wrangler: config({ workflows: [{ ...entry(), name: 'example-renamed' }] }) },
    { wrangler: config({ workflows: [{ ...entry(), class_name: 'Other' }] }) },
    { wrangler: config({ workflows: [{ ...entry(), binding: 'OTHER' }] }) },
    { wrangler: config({ workflows: [{ ...entry(), script_name: 'example-other' }] }) },
    { serving: [bound({ script_name: 'example-other' }), secret] },
  ]) await refused(t, options, command);
});

test('the command of a folder names its config and message', async t => {
  await refused(t, { serving: [secret], folder: 'helper' },
    /wrangler deploy --config helper\/wrangler\.jsonc --message "Lascade-Co\/example-service@\$\(git rev-parse HEAD\) folder=helper"/);
  const made = world(t, { folder: 'helper' });
  await made.run();
  assert.equal(made.state.active, 'v1');
});

test('a changed registration setting is refused', async t => {
  for (const [key, value] of [['limits', { steps: 5 }], ['schedules', ['0 * * * *']], ['concurrency', 2], ['default_retention', '3 days'], ['jurisdiction', 'eu']]) {
    const changed = config({ workflows: [{ ...entry(), [key]: value }] });
    const pattern = new RegExp(`${key} of the Workflow example-orders.*wrangler deploy`, 's');
    await refused(t, { wrangler: changed }, pattern);
    await refused(t, { previous: changed }, pattern);
    const same = world(t, { wrangler: changed, previous: changed });
    await same.run();
    assert.equal(same.state.active, 'v1');
  }
});

test('a registration setting that cannot be compared is refused; none is no obstacle', async t => {
  const limited = config({ workflows: [{ ...entry(), limits: { steps: 5 } }] });
  await refused(t, { wrangler: limited, previous: limited, message: 'by hand' }, /cannot be compared.*wrangler deploy/s);
  const made = world(t, { message: 'by hand' });
  // Past the owner check: an older version of this repo, not serving.
  made.state.versions.push(version('before', { at: 0 }));
  await made.run();
  assert.equal(made.state.active, 'v1');
});

test('a pending Durable Object migration is refused before the upload', async t => {
  const wrangler = config({ migrations: [{ tag: 'v1', new_sqlite_classes: ['Store'] }, { tag: 'v2', new_sqlite_classes: ['More'] }] });
  await refused(t, { wrangler, migrationTag: 'v1' }, /pending Durable Object migration/);
  await refused(t, { wrangler }, /pending Durable Object migration/);
  const applied = world(t, { wrangler, migrationTag: 'v2' });
  await applied.run();
  assert.equal(applied.state.active, 'v1');
});

test('a version whose Workflow bindings differ is not put live', async t => {
  const others = bindings => bindings.filter(binding => binding.type !== 'workflow');
  for (const uploaded of [
    others,
    bindings => [bound({ class_name: 'Other' }), ...others(bindings)],
    bindings => [...bindings, bound({ name: 'EXTRA', workflow_name: 'example-extra' })],
  ]) {
    const made = world(t, { uploaded });
    await assert.rejects(made.run(), /Uploaded but not serving.*old version of example-service keeps serving.*Workflow bindings of the uploaded version/s);
    assert.deepEqual(kinds(made), ['versions upload']);
    assert.equal(made.state.active, 'v0');
  }
});

test('a Workflow taken out of the config is dropped, the others kept', async t => {
  const made = world(t, { serving: [bound(), bound({ name: 'GONE', workflow_name: 'example-gone' }), secret] });
  await made.run();
  assert.equal(made.state.active, 'v1');
});

test('a version that lost a secret is not put live', async t => {
  const made = world(t, { uploaded: bindings => bindings.filter(binding => binding.type !== 'secret_text') });
  await assert.rejects(made.run(), /1 secret that should exist is missing/);
  assert.equal(made.state.active, 'v0');
});

test('a change made while uploading stops it from going live', async t => {
  for (const meanwhile of [
    state => { state.versions = [version('x', { at: 200 }), ...state.versions]; },
    state => { state.versions.push(version('x', { at: 0 })); state.active = 'x'; },
  ]) {
    const made = world(t, { meanwhile });
    await assert.rejects(made.run(), /changed while/);
    assert.deepEqual(kinds(made), ['versions upload']);
  }
});

test('a failure to put it live says the old version keeps serving', async t => {
  const made = world(t, { fail: 'versions deploy', wrangler: config({ triggers: { crons: ['1 * * * *'] } }) });
  await assert.rejects(made.run(), /Uploaded but not serving: example-service\..*old version of example-service keeps serving.*versions deploy failed/s);
  assert.equal(made.state.active, 'v0');
  assert.deepEqual(made.writes, []);
});

test('a failed upload deploys nothing', async t => {
  const made = world(t, { fail: 'versions upload' });
  await assert.rejects(made.run(), /Not deployed: example-service\./);
  assert.deepEqual(kinds(made), ['versions upload']);
});

test('differing schedules are set once the version is live', async t => {
  const wrangler = config({ triggers: { crons: ['1 * * * *'] } });
  const made = world(t, { wrangler, schedules: ['2 * * * *'] });
  await made.run();
  assert.deepEqual(made.writes.map(write => [write.method, last(write.path), write.body, write.live]),
    [['PUT', 'schedules', [{ cron: '1 * * * *' }], 'v1']]);
  const same = world(t, { wrangler, schedules: ['1 * * * *'] });
  await same.run();
  assert.deepEqual(same.writes, []);
});

test('a workers.dev address switched on by hand is switched off again', async t => {
  const made = world(t, { subdomain: { enabled: true, previews_enabled: false } });
  await made.run();
  assert.deepEqual(made.writes.map(write => [write.method, last(write.path), write.body]),
    [['POST', 'subdomain', { enabled: false, previews_enabled: false }]]);
});

test('reading the new version back retries a server error only', async t => {
  const reading = (path, calls) => calls.length === 1 && path.endsWith('/versions/v1');
  let failures = 2;
  const made = world(t, { fault: (path, calls) => { if (reading(path, calls) && failures-- > 0) throw new Error('API request failed (502) at x'); } });
  await made.run();
  assert.equal(made.state.active, 'v1');
  let tries = 0;
  const missing = world(t, { fault: (path, calls) => { if (reading(path, calls)) { tries++; throw new Error('API request failed (404) at x'); } } });
  await assert.rejects(missing.run(), /404/);
  assert.equal(tries, 1);
  assert.equal(missing.state.active, 'v0');
});

test('a version not yet listed is waited for, within limits', async t => {
  const made = world(t, { lag: 2 });
  assert.deepEqual(await made.run(), { state: 'deployed' });
  const never = world(t, { lag: 100 });
  await assert.rejects(never.run(), /is not listed/);
  assert.deepEqual(kinds(never), ['versions upload']);
  assert.equal(never.state.active, 'v0');
});

test('the serving version is what a Workflow is compared with, not the latest', async t => {
  // As a failed run leaves it: a newer version that serves nobody.
  const newer = bindings => version('later', { at: 50, bindings: [...bindings, secret] });
  const fine = world(t);
  fine.state.versions.unshift(newer([bound({ class_name: 'Other' })]));
  await fine.run();
  assert.equal(fine.state.active, 'v1');
  const missing = world(t, { serving: [secret] });
  missing.state.versions.unshift(newer([bound()]));
  await assert.rejects(missing.run(), /does not bind the Workflow example-orders/);
  assert.deepEqual(missing.calls, []);
});

test('only the version Wrangler reported is put live', async t => {
  const made = world(t, { reports: 'v0' });
  await assert.rejects(made.run(), /version v0 of example-service is not listed/);
  assert.deepEqual(kinds(made), ['versions upload']);
});

test('preview addresses alone are switched off too', async t => {
  const made = world(t, { subdomain: { enabled: false, previews_enabled: true } });
  await made.run();
  assert.deepEqual(made.writes.map(write => [write.method, last(write.path), write.body]),
    [['POST', 'subdomain', { enabled: false, previews_enabled: false }]]);
});

// What Node and the API client throw: a server error, a lost connection, a refusal.
const failures = {
  server: () => new Error('API request failed (503) at x'),
  lost: () => new TypeError('fetch failed'),
  slow: () => new DOMException('The operation was aborted due to timeout', 'TimeoutError'),
  cut: () => new TypeError('terminated'),
};
const once = (suffix, error) => {
  let failed = false;
  return (path, calls) => {
    // Only after going live.
    if (path.endsWith(suffix) && !failed && (!calls || calls.length === 2)) { failed = true; throw error(); }
  };
};

test('a passing error after going live is tried again', async t => {
  const wrangler = config({ triggers: { crons: ['1 * * * *'] } });
  for (const [label, error] of Object.entries(failures)) {
    for (const options of [{ fault: once('/subdomain', error) }, { fault: once('/schedules', error) }, { writeFault: once('/schedules', error) }, { writeFault: once('/subdomain', error) }]) {
      const made = world(t, { wrangler, schedules: ['2 * * * *'], subdomain: { enabled: true, previews_enabled: false }, ...options });
      assert.deepEqual(await made.run(), { state: 'deployed' }, label);
      assert.deepEqual(made.state.schedules, ['1 * * * *'], label);
      assert.equal(made.state.subdomain.enabled, false, label);
    }
  }
});

test('a refusal after going live is not tried again', async t => {
  let tries = 0;
  const made = world(t, { wrangler: config({ triggers: { crons: ['1 * * * *'] } }), writeFault: () => { tries++; throw new Error('API request failed (403) at x'); } });
  await assert.rejects(made.run(), /Live but failed checks.*403/s);
  assert.equal(tries, 1);
});

test('a Preview is given the previews block alone', () => {
  const previews = { workflows: [{ binding: 'ORDERS', name: 'example-orders-staging', class_name: 'Orders' }] };
  const preview = previewConfig(config({ previews }), { env: null });
  assert.equal('workflows' in preview || 'unsafe' in preview, false);
  assert.deepEqual(preview.previews, previews);
});
