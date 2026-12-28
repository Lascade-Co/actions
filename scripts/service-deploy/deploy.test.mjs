import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, readFileSync, readdirSync, symlinkSync, unlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { build } from './build.mjs';
import { plan } from './contract.mjs';
import { deploy, verify } from './deploy.mjs';
import { fakeBundler, payload, pkg, scratch, several, sha, single } from './fixtures.test-helpers.mjs';

const oldVersion = { id: 'v0', annotations: {} };
const worker = (change = {}) => ({ secrets: ['ALPHA_SECRET', 'person@example.com'], schedules: [], versions: [oldVersion], active: 'v0', ...change });

// One record per Worker; `upload` changes it the way a successful `wrangler deploy` would.
function world(t, { wrangler = single(), workers, upload, head = sha, secrets } = {}) {
  const box = scratch(t);
  box.write('app/wrangler.jsonc', '{}');
  box.write('app/public/index.html', 'hi');
  const deployPlan = plan(payload(), { pkg: pkg(), wrangler });
  build(deployPlan, wrangler, { appRoot: box.path('app'), bundleRoot: box.path('bundle'), execute: fakeBundler(), env: {} });
  const state = workers ?? Object.fromEntries(deployPlan.deployments.map(d => [d.worker, worker()]));
  const uploads = [];
  const cloudflare = async path => {
    const [, name, what] = /\/workers\/scripts\/([^/]+)\/([a-z]+)/.exec(path);
    const record = state[name];
    if (!record) throw new Error(`API request failed (404) at ${path}`);
    if (what === 'deployments') return { deployments: [{ versions: [{ version_id: record.active, percentage: 100 }] }] };
    if (what === 'secrets') return record.secrets.map(secret => ({ name: secret, type: 'secret_text' }));
    if (what === 'schedules') return { schedules: record.schedules.map(cron => ({ cron })) };
    return { items: path.endsWith('&page=1') ? record.versions : [] };
  };
  const execute = (command, args, options) => {
    const config = JSON.parse(readFileSync(join(options.cwd, 'wrangler.json'), 'utf8'));
    const secretsAt = args.includes('--secrets-file') ? args[args.indexOf('--secrets-file') + 1] : undefined;
    const call = {
      command, args, options, config,
      files: readdirSync(options.cwd, { recursive: true }).map(String).sort(),
      secretsAt, secrets: secretsAt && JSON.parse(readFileSync(secretsAt, 'utf8')),
    };
    uploads.push(call);
    const record = state[config.name];
    const id = `v${uploads.length}`;
    const apply = () => {
      record.versions = [{ id, annotations: { 'workers/tag': args[args.indexOf('--tag') + 1] } }, ...record.versions];
      record.active = id;
      record.secrets = [...new Set([...record.secrets, ...Object.keys(call.secrets ?? {})])];
      if (config.triggers) record.schedules = config.triggers.crons;
    };
    if (upload) upload(config.name, record, apply);
    else apply();
  };
  const env = { PATH: '/bin', HOME: '/home/x', CLOUDFLARE_API_TOKEN: 'token', GH_TOKEN: 'x', INFISICAL_CLIENT_SECRET: 'x', CLOUDFLARE_API_BASE_URL: 'https://example.com' };
  let secretsFile;
  if (secrets) {
    box.write('secrets.json', JSON.stringify(secrets));
    secretsFile = box.path('secrets.json');
  }
  const run = () => deploy(deployPlan, wrangler, {
    bundleRoot: box.path('bundle'), secretsFile, wranglerBin: '/tools/wrangler.js', env, execute,
    github: async () => ({ sha: head }), cloudflare, pause: async () => {},
  });
  return { box, run, state, uploads };
}

test('uploads the built bundle with a generated config and nothing else', async t => {
  const { box, run, uploads } = world(t, { wrangler: { ...single(), assets: { directory: 'public' } } });
  assert.deepEqual(await run(), { state: 'deployed' });
  const [call] = uploads;
  assert.deepEqual(call.args.slice(0, 5), ['/tools/wrangler.js', 'deploy', '--config', 'wrangler.json', '--no-bundle']);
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
  assert.equal(state['example-service'].secrets.length, 3);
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
  const { run } = world(t, { upload: (name, record, apply) => { apply(); record.secrets = []; } });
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
