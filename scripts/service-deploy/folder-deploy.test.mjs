import test from 'node:test';
import assert from 'node:assert/strict';
import { appendFileSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { build } from './build.mjs';
import { main } from './cli.mjs';
import { plan } from './contract.mjs';
import { deploy } from './deploy.mjs';
import { account, pkg, scratch, single, writeMeta } from './fixtures.test-helpers.mjs';
import { folderConfig, folderPayload } from './folder.test-helpers.mjs';

const sha = 'a'.repeat(40);
const live = 'c'.repeat(40);
const mine = `Lascade-Co/example-service@${live} folder=example-helper`;
const context = 'service-deploy/production/example-helper';
const bindings = [{ type: 'ai', name: 'AI' }, { type: 'vectorize', name: 'INDEX' }, { type: 'workflow', name: 'JOB', workflow_name: 'example-helper', class_name: 'Job' }, { type: 'd1', name: 'DB' }];
const version = (id, at, { message = mine, trigger = 'version_upload' } = {}) => ({
  id, number: at, metadata: { source: 'wrangler', created_on: new Date(at * 1000).toISOString() },
  annotations: { ...(message ? { 'workers/message': message } : {}), 'workers/triggered_by': trigger },
  resources: { bindings },
});
const secretPut = (id, at) => version(id, at, { message: null, trigger: 'secret' });

function world(t, {
  versions = [version('v1', 1)], active, percentages, schedules = ['15 * * * *'], deployedFrom = 'wrangler',
  compare = { status: 'ahead', files: [{ filename: 'app/page.tsx' }] }, statuses = [{ context, state: 'success', description: 'Service deploy: success' }],
  head = sha, worker = 'example-helper', adopt, request = folderPayload(), wrangler = folderConfig(), inputs = ['index.ts'], workers, secrets,
} = {}) {
  const box = scratch(t);
  for (const path of ['app/example-helper/wrangler.jsonc', 'app/example-helper/index.ts', 'app/shared/auth.js', 'app/lib/other.js']) box.write(path, 'x');
  const deployPlan = plan(request, { pkg: pkg(), wrangler });
  build(deployPlan, wrangler, {
    appRoot: box.path('app'), bundleRoot: box.path('bundle'), env: {},
    execute: (command, args) => {
      const out = args[args.indexOf('--outdir') + 1];
      mkdirSync(out, { recursive: true });
      writeFileSync(join(out, 'index.js'), 'export default {};');
      writeMeta(args, ['index.js'], inputs);
    },
  });
  const record = ({ versions: own = versions, schedules: crons = schedules } = {}) => {
    const history = [...own].sort((a, b) => b.number - a.number);
    return { history, serving: active ?? history[0].id, schedules: crons };
  };
  const state = Object.fromEntries(Object.entries(workers ?? { [worker]: {} }).map(([name, own]) => [name, record(own)]));
  const uploads = [];
  const asked = [];
  const cloudflare = async (path, options) => {
    if (options?.method) return void (state[/\/scripts\/([^/]+)\//.exec(path)[1]].schedules = JSON.parse(options.body).map(item => item.cron));
    if (path.endsWith('/subdomain')) return { enabled: false, previews_enabled: false };
    if (path.includes('/services/')) return { default_environment: { script: { last_deployed_from: deployedFrom } } };
    const name = /\/scripts\/([^/]+)\//.exec(path)?.[1];
    const own = state[name];
    assert.ok(own, path);
    if (path.endsWith('/deployments')) return { deployments: [{ versions: (percentages ?? [[own.serving, 100]]).map(([version_id, percentage]) => ({ version_id, percentage })) }] };
    if (path.endsWith('/secrets')) return [{ name: 'EXAMPLE_API_KEY', type: 'secret_text' }];
    if (path.endsWith('/schedules')) return { schedules: own.schedules.map(cron => ({ cron })) };
    if (path.includes('/versions?')) return { items: path.endsWith('&page=1') ? own.history.map(({ resources, ...item }) => item) : [] };
    const found = own.history.find(item => path.endsWith(`/${item.id}`));
    return { ...found, resources: { bindings: [...found.resources.bindings, { type: 'secret_text', name: 'EXAMPLE_API_KEY' }] } };
  };
  const github = async path => {
    asked.push(path);
    const repo = '/repos/Lascade-Co/example-service';
    if (path === `${repo}/commits/heads/main`) return { sha: head };
    if (path === `${repo}/commits/${live}/statuses?per_page=100`) { if (statuses instanceof Error) throw statuses; return statuses; }
    if (path === `${repo}/compare/${live}...${sha}`) { if (compare instanceof Error) throw compare; return compare; }
    throw new Error(`Unexpected ${path}`);
  };
  const execute = (command, args, options) => {
    const config = JSON.parse(readFileSync(join(options.cwd, 'wrangler.json'), 'utf8'));
    // A Worker with workflows is put live by a second command.
    if (args[1] === 'versions' && args[2] === 'deploy') return void (state[config.name].serving = args[3].split('@')[0]);
    const message = args[args.indexOf('--message') + 1];
    const at = args.indexOf('--secrets-file');
    uploads.push({ config, message, secrets: at < 0 ? undefined : JSON.parse(readFileSync(args[at + 1], 'utf8')) });
    const next = version('new', 1000, { message });
    next.annotations['workers/tag'] = args[args.indexOf('--tag') + 1];
    const own = state[config.name];
    own.history = [next, ...own.history];
    if (args[1] === 'versions') return void appendFileSync(options.env.WRANGLER_OUTPUT_FILE_PATH, `${JSON.stringify({ type: 'version-upload', version_id: 'new' })}\n`);
    own.serving = 'new';
    own.schedules = config.triggers?.crons ?? own.schedules;
  };
  if (secrets) box.write('secrets.json', JSON.stringify(secrets));
  const run = () => deploy(deployPlan, wrangler, {
    secretsFile: secrets && box.path('secrets.json'),
    bundleRoot: box.path('bundle'), wranglerBin: '/tools/wrangler.js', execute, github, cloudflare, pause: async () => {},
    env: { PATH: '/bin', HOME: '/home/x', CLOUDFLARE_API_TOKEN: 't', CLOUDFLARE_ACCOUNT_ID: account, SERVICE_ADOPT: adopt },
  });
  return { run, uploads, asked };
}

const skipped = async (t, options) => {
  const made = world(t, options);
  assert.deepEqual(await made.run(), { state: 'unchanged', since: live });
  assert.equal(made.uploads.length, 0);
  return made;
};
const deployed = async (t, options, label) => {
  const made = world(t, options);
  assert.deepEqual(await made.run(), { state: 'deployed' }, label);
  assert.equal(made.uploads.length, 1, label);
  return made;
};
const changed = (...names) => ({ status: 'ahead', files: names.map(name => (typeof name === 'string' ? { filename: name } : name)) });

test('nothing relevant changed since the live commit: the Worker is not touched', async t => {
  const made = await skipped(t);
  assert.ok(made.asked.includes(`/repos/Lascade-Co/example-service/compare/${live}...${sha}`));
  // A sibling folder that only shares a prefix is not this folder.
  await skipped(t, { compare: changed('example-helper-two/x.ts', 'sharedness.md', 'docs/package.json') });
  await skipped(t, { compare: { status: 'identical', files: [] } });
});

test('a change in the folder, a watched path, a root build file or a bundled file deploys', async t => {
  for (const name of ['example-helper/index.ts', 'example-helper/wrangler.jsonc', 'shared/auth.js', 'package.json', 'pnpm-lock.yaml',
    'pnpm-workspace.yaml', 'tsconfig.json', { filename: 'moved/x.ts', previous_filename: 'example-helper/x.ts' }]) {
    await deployed(t, { compare: changed(name) }, JSON.stringify(name));
  }
  // Imported from outside folder and watch.
  await deployed(t, { compare: changed('lib/other.js'), inputs: ['index.ts', '../lib/other.js'] });
});

test('any doubt deploys', async t => {
  const many = changed(...Array.from({ length: 300 }, (_, i) => `app/${i}.ts`));
  for (const [label, options] of Object.entries({
    'a cut-off comparison': { compare: many },
    'no file list': { compare: { status: 'ahead' } },
    'a live commit that is not an ancestor': { compare: { status: 'diverged', files: [] } },
    'behind': { compare: { status: 'behind', files: [] } },
    'an unknown commit': { compare: new Error('API request failed (404) at /compare') },
    'a comparison that fails': { compare: new Error('API request failed (502) at /compare') },
    'the live commit\'s deploy failed': { statuses: [{ context, state: 'failure' }] },
    'it never reported': { statuses: [{ context: 'service-deploy/production/other', state: 'success' }] },
    'statuses unreadable': { statuses: new Error('API request failed (403) at /statuses') },
    'schedules not as configured': { schedules: [] },
    'a hand upload on top': { versions: [version('v2', 2, { message: null }), version('v1', 1)] },
    'a dashboard change on top': { versions: [version('v2', 2, { message: null, trigger: 'deployment' }), version('v1', 1)] },
  })) await deployed(t, options, label);
});

test('a folder that is deployed says why it was not skipped', async t => {
  const cases = {
    'no serving commit': { versions: [version('v1', 1, { message: null })], adopt: 'Lascade-Co/example-service:example-helper' },
    'schedules differ': { schedules: [] },
    'status of cccccccccccc is failure': { statuses: [{ context, state: 'failure' }] },
    'status of cccccccccccc is missing': { statuses: [] },
    'comparison is diverged': { compare: { status: 'diverged', files: [] } },
    'comparison is cut off': { compare: { status: 'ahead' } },
    'changed: shared/auth.js': { compare: changed('app/x.ts', 'shared/auth.js') },
    'API request failed (502) at /compare': { compare: new Error('API request failed (502) at /compare') },
  };
  for (const [why, options] of Object.entries(cases)) {
    const lines = [];
    t.mock.method(console, 'log', line => lines.push(line));
    await deployed(t, options, why);
    assert.ok(lines.includes(`example-helper: deploying, ${why}`), `${why}: ${lines.join(' | ')}`);
  }
});

test('the live commit is found past secret changes, from the serving version down', async t => {
  await skipped(t, { versions: [secretPut('s2', 3), secretPut('s1', 2), version('v1', 1)] });
  // Rolled back: the serving version is the older one, so its commit counts.
  const newer = `Lascade-Co/example-service@${'d'.repeat(40)} folder=example-helper`;
  const made = await skipped(t, { versions: [version('v2', 2, { message: newer }), version('v1', 1)], active: 'v1' });
  assert.ok(made.asked.some(path => path.includes(`/compare/${live}...`)));
});

test('only a status that says the Worker was deployed or unchanged counts', async t => {
  await skipped(t, { statuses: [{ context, state: 'success', description: `Unchanged since ${'b'.repeat(12)}; not deployed` }] });
  for (const description of ['Superseded by a newer commit', 'Service deploy: pending', 'Unchanged since then', '', undefined]) {
    await deployed(t, { statuses: [{ context, state: 'success', description }, { context, state: 'failure', description: 'Service deploy: failure' }] }, String(description));
  }
});

// A goes live but fails its checks, main moves on, someone re-runs A: that run
// ends superseded and posts success on A. The next request must still deploy.
test('a superseded re-run of a commit that failed does not make it skippable', async t => {
  const posted = [];
  const original = globalThis.fetch;
  globalThis.fetch = async (url, options) => { posted.push(JSON.parse(options.body)); return { ok: true, status: 200, json: async () => ({}) }; };
  t.after(() => { globalThis.fetch = original; });
  const box = scratch(t);
  for (const [state, result] of [['failure', ''], ['success', 'superseded']]) {
    await main('status', { PAYLOAD_JSON: JSON.stringify(folderPayload({ sha: live })), GH_TOKEN: 't', STATUS_STATE: state, DEPLOY_STATE: result, STATUS_URL: 'https://example.com', GITHUB_OUTPUT: box.path('o') });
  }
  await deployed(t, { statuses: posted.reverse() });
});

test('a Worker with a traffic split is refused, never skipped', async t => {
  const made = world(t, { versions: [version('v2', 2), version('v1', 1)], percentages: [['v2', 50], ['v1', 50]] });
  await assert.rejects(made.run(), /traffic split/);
  assert.equal(made.uploads.length, 0);
});

test('the shortcut for a Worker named like the repo is for root runs only', async t => {
  const wrangler = folderConfig();
  wrangler.env.production.name = 'example-service';
  const made = world(t, { wrangler, worker: 'example-service', versions: [version('v1', 1, { message: null })] });
  await assert.rejects(made.run(), /SERVICE_ADOPT/);
  assert.equal(made.uploads.length, 0);
});

test('several Workers are skipped only when every one is unchanged', async t => {
  const wrangler = folderConfig();
  delete wrangler.main;
  delete wrangler.name;
  for (const key of ['ai', 'd1_databases', 'triggers']) delete wrangler[key];
  const { production } = wrangler.env;
  wrangler.env = { one: { ...production, name: 'example-one', main: 'index.ts' }, two: { ...production, name: 'example-two', main: 'index.ts' } };
  const inStep = { versions: [version('v1', 1)] };
  const byHand = { versions: [version('v1', 1)], schedules: [] };
  const all = world(t, { wrangler, workers: { 'example-one': inStep, 'example-two': inStep } });
  assert.deepEqual(await all.run(), { state: 'unchanged', since: live });
  const one = world(t, { wrangler, workers: { 'example-one': inStep, 'example-two': byHand } });
  assert.deepEqual(await one.run(), { state: 'deployed' });
  assert.equal(one.uploads.length, 2);
});

test('the first deploy of a Worker deployed by hand needs the adoption entry and runs', async t => {
  const byHand = { versions: [version('v1', 1, { message: null })] };
  const refused = world(t, byHand);
  await assert.rejects(refused.run(), /SERVICE_ADOPT/);
  assert.equal(refused.uploads.length, 0);
  const made = await deployed(t, { ...byHand, adopt: 'Lascade-Co/example-service:example-helper' });
  assert.equal(made.uploads[0].message, `Lascade-Co/example-service@${sha} folder=example-helper`);
});

test('a folder cannot take over a Worker of the same repo that is deployed from elsewhere', async t => {
  for (const [message, from] of [[`Lascade-Co/example-service@${live} (main)`, /the repo root/], [`Lascade-Co/example-service@${live} folder=other-helper`, /folder other-helper/]]) {
    const made = world(t, { versions: [version('v1', 1, { message })] });
    await assert.rejects(made.run(), error => from.test(error.message) && /example-helper belongs|example-helper was last deployed/.test(error.message));
    assert.equal(made.uploads.length, 0);
  }
  // An admin can move a Worker.
  await deployed(t, { versions: [version('v1', 1, { message: `Lascade-Co/example-service@${live}` })], adopt: 'Lascade-Co/example-service:example-helper' });
});

test('and the repo root cannot take over a folder\'s Worker', async t => {
  const { folder, watch, ...request } = folderPayload();
  const made = world(t, { request, wrangler: { ...single(), name: 'example-helper', main: 'index.ts' }, inputs: [] });
  await assert.rejects(made.run(), /folder example-helper/);
  assert.equal(made.uploads.length, 0);
});

test('a folder request that main has moved past is superseded before anything is read', async t => {
  const made = world(t, { head: 'b'.repeat(40) });
  assert.deepEqual(await made.run(), { state: 'superseded' });
  assert.equal(made.uploads.length, 0);
});

test('a folder sends only the required names, and a project slug always deploys', async t => {
  const request = folderPayload({ project_slug: 'example-slug' });
  // Secrets can change without any commit, so the files say nothing.
  const made = await deployed(t, { request, secrets: { EXAMPLE_API_KEY: 'k', UNRELATED: 'x', CACHE: 'y' } });
  assert.deepEqual(made.uploads[0].secrets, { EXAMPLE_API_KEY: 'k' });
});

test('an unchanged Worker is skipped even where an upload would be refused', async t => {
  await skipped(t, { deployedFrom: 'api' });
});

// ---- commands

function api(t, { head = sha } = {}) {
  const calls = [];
  const original = globalThis.fetch;
  t.after(() => { globalThis.fetch = original; });
  globalThis.fetch = async (url, options = {}) => {
    const { pathname } = new URL(url);
    calls.push({ path: pathname, options });
    const reply = body => ({ ok: true, status: 200, json: async () => body });
    const file = text => reply({ type: 'file', encoding: 'base64', size: Buffer.byteLength(text), content: Buffer.from(text).toString('base64') });
    if (pathname.endsWith('/contents/package.json')) return file(JSON.stringify(pkg()));
    if (pathname.endsWith('/contents/example-helper/wrangler.jsonc')) return file(JSON.stringify(folderConfig()));
    if (pathname.endsWith('/commits/heads/main')) return reply({ sha: head });
    if (pathname.includes('/statuses/')) return reply({});
    throw new Error(`Unexpected request ${pathname}`);
  };
  return calls;
}
const env = (box, extra = {}) => ({ PAYLOAD_JSON: JSON.stringify(folderPayload()), GH_TOKEN: 't', GITHUB_OUTPUT: box.path('output'), ...extra });

test('plan reads the folder\'s config at the head of main', async t => {
  const box = scratch(t);
  api(t);
  await main('plan', env(box));
  assert.equal(readFileSync(box.path('output'), 'utf8'), 'wrangler_version=4.176.0\n');
});

// Only main's head is ever checked out and built.
test('plan ends a commit main has left as superseded, before reading any of it', async t => {
  const box = scratch(t);
  const calls = api(t, { head: 'b'.repeat(40) });
  await main('plan', env(box));
  assert.equal(readFileSync(box.path('output'), 'utf8'), 'superseded=true\n');
  assert.equal(calls.some(call => call.path.includes('/contents/')), false);
});

test('each folder has its own commit status, and a skip says so', async t => {
  const calls = api(t);
  await main('status', env(scratch(t), { STATUS_STATE: 'success', STATUS_URL: 'https://example.com', DEPLOY_STATE: 'unchanged', DEPLOY_SINCE: live }));
  assert.deepEqual(JSON.parse(calls[0].options.body), {
    state: 'success', context, target_url: 'https://example.com', description: `Unchanged since ${live.slice(0, 12)}; not deployed`,
  });
});

// ---- workflows

const read = path => readFileSync(new URL(`../../${path}`, import.meta.url), 'utf8');

test('a root caller sends exactly the request it sent before', () => {
  const trigger = read('.github/workflows/service-deploy-trigger.yml');
  const before = `          client-payload: >-
            {
              "repo": \${{ toJSON(github.repository) }},
              "sha": \${{ toJSON(github.sha) }},
              "source_run_url": \${{ toJSON(format('{0}/{1}/actions/runs/{2}', github.server_url, github.repository, github.run_id)) }},
              "project_slug": \${{ toJSON(inputs.project_slug) }}
            }
`;
  const steps = trigger.split(/^ {6}- /m).slice(1);
  const root = steps.find(step => /if: \$\{\{ !inputs\.folder \}\}/.test(step));
  assert.ok(root.includes(before));
  assert.match(trigger, /folder:\n(?: {8}.*\n)*? {8}default: ''/);
  assert.match(trigger, /watch:\n(?: {8}.*\n)*? {8}default: ''/);
});

test('a folder request can follow a successful commit status, at that commit', () => {
  const trigger = read('.github/workflows/service-deploy-trigger.yml');
  assert.match(trigger, /inputs\.folder && github\.event_name == 'status' && github\.event\.state == 'success'/);
  assert.match(trigger, /"sha": \$\{\{ toJSON\(github\.event_name == 'status' && github\.event\.sha \|\| github\.sha\) \}\},/);
  assert.match(trigger, /inputs\.project_slug && format\(', "project_slug": \{0\}', toJSON\(inputs\.project_slug\)\)/);
});

test('the runner\'s own status never asks for another deploy', () => {
  const trigger = read('.github/workflows/service-deploy-trigger.yml');
  const condition = trigger.split('\n    if: >-\n')[1].split('\n    runs-on')[0];
  assert.match(condition, /github\.event\.state == 'success' && !startsWith\(github\.event\.context, 'service-deploy\/'\)\)/);
});

test('a superseded folder run starts no build and no deploy, and says so', () => {
  const runner = read('.github/workflows/service-deploy-runner.yml');
  const job = name => runner.split(`\n  ${name}:\n`)[1].split(/\n {2}[a-z]+:\n/)[0];
  assert.match(job('plan'), /superseded: \$\{\{ steps\.plan\.outputs\.superseded \}\}/);
  assert.match(job('build'), /\n {4}if: needs\.plan\.outputs\.superseded != 'true' &&/);
  assert.match(job('deploy'), /needs: \[plan, build\]/);
  assert.match(job('report'), /STATUS_STATE: \$\{\{ \(needs\.plan\.outputs\.superseded == 'true' \|\| needs\.deploy\.result == 'success'\) && 'success' \|\| 'failure' \}\}/);
  assert.match(job('report'), /DEPLOY_STATE: \$\{\{ needs\.plan\.outputs\.superseded == 'true' && 'superseded' \|\| needs\.deploy\.outputs\.state \}\}/);
});

test('the runner passes the skip on, and only a folder run may read statuses', () => {
  const runner = read('.github/workflows/service-deploy-runner.yml');
  assert.match(runner, /since: \$\{\{ steps\.deploy\.outputs\.since \}\}/);
  assert.match(runner, /DEPLOY_SINCE: \$\{\{ needs\.deploy\.outputs\.since \}\}/);
  assert.match(runner, /permission-statuses: \$\{\{ github\.event\.client_payload\.folder && 'read' \|\| '' \}\}/);
});
