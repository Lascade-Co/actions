// A site with a staging Worker: what each run does to it, and that the live Worker
// only ever changes with main's own deploy.
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { applyStagingChoice, prepare, sanitizeConfig, stagingChoice, stagingKeyNames } from './config.mjs';
import { projectFromSource } from './source.mjs';
import { deploy, previewCommentBody } from './deploy.mjs';
import { deletePreviews, deployThroughStaging, stagingKey } from './staging-worker.mjs';

const repo = 'Lascade-Co/example-web';
const live = 'example-web', stage = 'example-web-staging';
const [sha, older, mainSha, baseSha] = ['a', 'b', 'c', 'd'].map(letter => letter.repeat(40));
const account = 'e'.repeat(32);
const base = { repo, project_slug: 'example-web', source_run_url: `https://github.com/${repo}/actions/runs/1` };
const bindings = place => ({ r2_buckets: [{ binding: 'FILES', bucket_name: `${place}-files` }], images: { binding: 'IMAGES' } });
const wrangler = (change = {}) => ({
  name: live, account_id: account, ...bindings('production'), previews: bindings('staging'),
  env: { staging: { name: live, ...bindings('staging') }, production: { name: live, ...bindings('production') }, static: { name: 'example-assets' } }, ...change,
});
const planFor = (payload, config = wrangler(), values = { APP_SECRET: 's' }) => prepare(payload, projectFromSource(payload, {
  pkg: { packageManager: 'pnpm@10.0.0', devDependencies: { wrangler: '4.177.0' }, scripts: { 'check:deploy': 'x', 'build:vinext': 'x' } },
  wrangler: config, submodule_repos: [],
}, values));
const prPayload = { ...base, branch: 'feat/x', sha, pr_number: 42, pr_action: 'synchronize' };
const forPull = change => planFor({ ...prPayload, ...change });
const refresh = { ...base, branch: 'main', sha: baseSha, staging: true };
const showMain = () => planFor(applyStagingChoice(refresh, stagingChoice(mainSha)));
const showPull = (number = 42, commit = sha) => planFor(applyStagingChoice(refresh, stagingChoice(commit, number)));
const production = () => planFor({ ...base, branch: 'main', sha: mainSha });
const dev = () => planFor({ ...base, branch: 'dev', sha });

const pull = (number, change = {}) => ({
  number, state: 'open', draft: false, user: { login: 'someone' }, head: { sha, repo: { full_name: repo } },
  base: { ref: 'main', sha: baseSha, repo: { full_name: repo } }, ...change,
});
const file = value => { const text = JSON.stringify(value); return { type: 'file', encoding: 'base64', content: Buffer.from(text).toString('base64'), size: Buffer.byteLength(text) }; };
const label = (number, commit = older) => `${repo}${number ? `#${number}` : ''}@${commit}`;
const token = { STAGING_ACCESS_CLIENT_ID: 'access-id', STAGING_ACCESS_CLIENT_SECRET: 'access-secret' };

// One account: the live Worker and its staging Worker, with versions (newest
// first) and Previews. `calls` are the Wrangler commands that ran, in order.
function world(t, { shown, secrets = ['APP_SECRET'], pulls = [pull(42)], head = mainSha, urls, base, held = [], schedules = [], queues = [], main = wrangler(), on = () => {} } = {}) {
  let clock = 1e12, serial = 0;
  const version = (message, tag, names, extra = {}) => ({
    id: `v${++serial}`, metadata: { created_on: new Date(clock += 1000).toISOString() },
    annotations: { ...(message ? { 'workers/message': message } : {}), ...(tag ? { 'workers/tag': tag } : {}) },
    resources: { bindings: names.map(name => ({ type: 'secret_text', name })) }, ...extra,
  });
  const workers = {
    [live]: { versions: [version(`${repo}@${older} (main)`, 'main-x', ['APP_SECRET'])], previews: {} },
    [stage]: { versions: [], previews: {} },
  };
  // Made by the other tool: no message, no binding.
  workers[stage].versions = [version(undefined, undefined, [])];
  if (shown) workers[stage].versions.unshift(version(shown.message ?? label(shown.number), shown.tag ?? `run-${shown.run}-x`, secrets));
  // Written by the other tool, which gives the version no message.
  if (held.length) workers[stage].versions.unshift(version(undefined, undefined, [...workers[stage].versions[0].resources.bindings.map(item => item.name), ...held]));
  if (base) workers[stage].base = base;
  const state = { workers, pulls, head, calls: [], configs: [], sent: [], args: [], root: mkdtempSync(join(tmpdir(), 'vinext-staging-worker-')) };
  t.after(() => rmSync(state.root, { recursive: true, force: true }));
  const missing = path => { throw new Error(`API request failed (404) at ${path}`); };
  state.cloudflare = async path => {
    on({ path, state });
    if (path.includes('/queues?')) return typeof queues === 'number' ? Promise.reject(new Error(`API request failed (${queues}) at ${path}`)) : path.endsWith('page=1') ? queues : [];
    const whole = /\/workers\/workers\/([a-z0-9-]+)$/.exec(path)?.[1];
    if (whole) return { id: 'w', name: whole, ...(workers[whole].base ? { previews_base_config: workers[whole].base } : {}) };
    const [, worker, rest] = /\/workers\/(?:scripts|workers)\/([a-z0-9-]+)\/(.+)$/.exec(path) ?? assert.fail(path);
    const found = workers[worker] ?? missing(path);
    if (rest === 'deployments') return { deployments: [{ versions: [{ version_id: found.versions[0].id, percentage: 100 }] }] };
    if (rest === 'schedules') return { schedules: schedules.map(cron => ({ cron })) };
    if (rest.startsWith('versions?')) return { items: rest.endsWith('&page=1') ? found.versions : [] };
    if (rest.startsWith('versions/')) return found.versions.find(item => rest.endsWith(item.id)) ?? missing(path);
    const [, name, latest] = /^previews\/([a-z0-9-]+)(\/deployments\/latest)?$/.exec(rest) ?? assert.fail(path);
    const preview = found.previews[name] ?? missing(path);
    return latest ? preview : { id: 'p', name, urls: urls ?? (worker === stage ? [`https://${name}.staging.example.com`] : [`https://${name}-${live}.example.workers.dev`]) };
  };
  state.github = async path => {
    const number = /\/pulls\/(\d+)$/.exec(path)?.[1];
    if (number) return state.pulls.find(item => item.number === Number(number)) ?? assert.fail(path);
    if (/\/commits\/(main|dev)$/.test(path)) return { sha: path.endsWith('/dev') ? sha : state.head };
    if (path.startsWith(`/repos/${repo}/contents/wrangler.jsonc?ref=`)) return file(main);
    return assert.fail(path);
  };
  state.execute = (_node, args, options) => {
    const command = args.slice(1), value = flag => args[args.indexOf(flag) + 1];
    for (const key of ['GH_TOKEN', 'CLOUDFLARE_ENV', ...Object.keys(token)]) assert.equal(options.env[key], undefined, key);
    if (command[1] === 'delete') {
      const worker = value('--worker-name') === '--worker-name' || !args.includes('--worker-name') ? value('--name') : value('--worker-name');
      state.calls.push(`${command[0]} delete ${command[0] === 'secret' ? command[2] : value('--name')} on ${worker}`);
      if (command[0] === 'preview') delete workers[worker].previews[value('--name')];
      else workers[worker].versions.unshift(version(undefined, undefined, workers[worker].versions[0].resources.bindings.map(item => item.name).filter(name => name !== command[2])));
      on({ command, state });
      return;
    }
    // The static companion Worker, which only main's own deploy has.
    if (!args.includes('--secrets-file')) { state.calls.push('deploy the companion'); return; }
    const config = JSON.parse(readFileSync(value('--config'), 'utf8')), sent = JSON.parse(readFileSync(value('--secrets-file'), 'utf8'));
    state.calls.push(`${command[0]}${command[0] === 'preview' ? ` ${value('--name')}` : ''} to ${config.name}`);
    state.configs.push(config);
    state.sent.push(sent);
    state.args.push(command);
    const target = workers[config.name] ?? assert.fail(config.name);
    const kept = command[0] === 'deploy' ? target.versions[0].resources.bindings.map(item => item.name) : [];
    const made = version(value('--message'), value('--tag'), [...new Set([...Object.keys(sent), ...kept])]);
    if (command[0] === 'deploy') target.versions.unshift(made);
    else {
      // As Wrangler and Cloudflare do: a new Preview takes the base settings, unless the
      // flag says no, and an existing one keeps its own secrets, whatever the flag.
      const earlier = target.previews[value('--name')]?.env ?? (args.includes('--ignore-base-config') ? {} : target.base?.env ?? {});
      target.previews[value('--name')] = { ...made, env: { ...earlier, ...Object.fromEntries(Object.keys(sent).map(name => [name, { type: 'secret_text' }])) } };
    }
    on({ command, state });
  };
  return state;
}

let bundles = 0;
async function run(state, plan, { runId = 500, env = {}, staging = true, generated = {}, config = wrangler(), values = { APP_SECRET: 's' } } = {}) {
  const root = join(state.root, String(++bundles)), bundleRoot = join(root, 'bundle'), envFile = join(root, 'infisical.json');
  for (const name of ['server', 'client', 'static-worker']) mkdirSync(join(bundleRoot, name), { recursive: true });
  writeFileSync(join(bundleRoot, 'static-worker/a.txt'), 'x');
  writeFileSync(join(bundleRoot, 'server/index.mjs'), 'export default {};');
  const place = plan.target === 'production' ? 'production' : 'staging';
  writeFileSync(join(bundleRoot, 'server/wrangler.json'), JSON.stringify({
    ...config.env[place], name: config.name, account_id: account, previews: config.previews, targetEnvironment: place, main: 'index.mjs', compatibility_date: '2026-09-01',
    assets: { directory: '../client', binding: 'ASSETS' }, no_bundle: true, workers_dev: true, preview_urls: true, ...generated,
  }));
  writeFileSync(join(bundleRoot, 'vinext-release.json'), JSON.stringify({ repo, sha: plan.sha, target: plan.target, worker: plan.project.worker_name }));
  writeFileSync(envFile, JSON.stringify(values));
  const { github, cloudflare, execute } = state;
  return deploy(plan, { bundleRoot, envFile, wranglerBin: '/wrangler.js', env, github, cloudflare, execute, runId, pause: async () => {}, ...(staging ? { stagingDeploy: deployThroughStaging, stagingKey } : {}) })
    .catch(error => ({ error: error.message }));
}
const quiet = t => { const lines = []; t.mock.method(console, 'error', line => lines.push(line)); return lines; };
const onStage = state => state.workers[stage].versions.find(item => item.annotations['workers/message'])?.annotations['workers/message'];

test('a pull request gets its own address and then staging, on the staging Worker only', async t => {
  const state = world(t), before = structuredClone(state.workers[live]);
  const result = await run(state, forPull());
  assert.deepEqual(state.calls, [`preview pr-42 to ${stage}`, `deploy to ${stage}`]);
  assert.deepEqual(state.workers[live], before);
  assert.equal(result.state, 'deployed');
  assert.equal(result.preview_url, 'https://pr-42.staging.example.com');
  assert.equal(result.staging_state, 'deployed');
  assert.equal(result.staging_url, 'https://staging.example.com');
  assert.equal(onStage(state), label(42, sha));
  assert.match(state.workers[stage].versions[0].annotations['workers/tag'], /^run-500-/);
});

test('both uploads carry the staging values and the staging token, and nothing of production\'s', async t => {
  const state = world(t);
  await run(state, forPull(), { env: token, generated: { triggers: { crons: ['* * * * *'] }, routes: ['www.example.com'], workflows: [] } });
  assert.deepEqual(state.sent, [{ APP_SECRET: 's', ...token }, { APP_SECRET: 's', ...token }]);
  assert.deepEqual(state.configs[0], state.configs[1]);
  const [config] = state.configs;
  assert.equal(config.main, 'staging-access-entry.mjs');
  assert.deepEqual(config.secrets.required, ['APP_SECRET', ...Object.keys(token)]);
  for (const level of [config, config.previews]) assert.deepEqual(level.r2_buckets, [{ binding: 'FILES', bucket_name: 'staging-files' }]);
  assert.doesNotMatch(JSON.stringify(config), /production|triggers|routes|workflows/);
  assert.deepEqual([config.workers_dev, config.preview_urls], [false, false]);
});

test('it does so whether or not the caller says staging: true', async t => {
  const [plain, asked] = [world(t), world(t)];
  await run(plain, forPull());
  await run(asked, forPull({ staging: true }));
  assert.deepEqual(asked.calls, plain.calls);
});

test('two pull requests that finish out of order leave the newer one on staging', async t => {
  const pulls = [pull(42), pull(7)];
  const state = world(t, { pulls });
  assert.equal((await run(state, forPull({ pr_number: 7 }), { runId: 501 })).staging_state, 'deployed');
  const late = await run(state, forPull(), { runId: 500 });
  assert.deepEqual([late.state, late.preview_url, late.staging_state, late.staging_shown], ['deployed', 'https://pr-42.staging.example.com', 'superseded', 7]);
  assert.equal(onStage(state), label(7, sha));
  // The older run may even be started again: its number stays the same.
  await run(state, forPull(), { runId: 500 });
  assert.equal(onStage(state), label(7, sha));
  // In order, the newer one takes over.
  assert.equal((await run(state, forPull(), { runId: 502 })).staging_state, 'deployed');
  assert.equal(onStage(state), label(42, sha));
});

test('a run that is overtaken between its two uploads leaves staging alone', async t => {
  const events = {
    'a newer run of another pull request': state => state.workers[stage].versions.unshift({ id: 'newer', metadata: { created_on: '2033-01-01T00:00:00Z' }, annotations: { 'workers/message': label(7), 'workers/tag': 'run-900-x' }, resources: { bindings: [] } }),
    'the pull request closed': state => { state.pulls = [pull(42, { state: 'closed' }), pull(7)]; },
    'a newer push to it': state => { state.pulls = [pull(42, { head: { sha: older, repo: { full_name: repo } } }), pull(7)]; },
  };
  for (const [name, happen] of Object.entries(events)) {
    const state = world(t, { pulls: [pull(42), pull(7)], on: ({ path, state: now }) => { if (now.calls.length && path?.endsWith('/previews/pr-42/deployments/latest')) happen(now); } });
    const result = await run(state, forPull());
    assert.deepEqual([result.state, result.staging_state], ['deployed', 'superseded'], name);
    assert.deepEqual(state.calls, [`preview pr-42 to ${stage}`], name);
  }
});

test('a pull request replaces main, a closed one and the placeholder, whatever their run', async t => {
  for (const shown of [undefined, { run: 900 }, { number: 7, run: 900 }]) {
    const state = world(t, { shown, pulls: [pull(42), pull(7, { state: 'closed' })] });
    assert.equal((await run(state, forPull())).staging_state, 'deployed', JSON.stringify(shown));
  }
});

test('main fills in only when no open pull request is shown', async t => {
  for (const [shown, pulls] of [[undefined, []], [{ run: 900 }, []], [{ number: 7, run: 900 }, [pull(7, { state: 'closed' })]], [{ number: 7, run: 900 }, [pull(7, { draft: true })]]]) {
    const state = world(t, { shown, pulls });
    const result = await run(state, showMain());
    assert.equal(result.state, 'deployed', JSON.stringify(shown));
    assert.deepEqual(state.calls, [`deploy to ${stage}`]);
    assert.equal(onStage(state), label(undefined, mainSha));
  }
  const kept = world(t, { shown: { number: 7, run: 1 }, pulls: [pull(7)] });
  assert.deepEqual([(await run(kept, showMain())).state, kept.calls], ['kept', []]);
});

test('the next pull request takes the place of a closed one, or the run says it could not', async t => {
  const pulls = [pull(42), pull(7, { state: 'closed' })];
  const state = world(t, { shown: { number: 7, run: 900 }, pulls });
  assert.equal((await run(state, showPull())).state, 'deployed');
  assert.equal(onStage(state), label(42, sha));
  const changed = world(t, { shown: { number: 7, run: 900 }, pulls: [pull(42, { draft: true }), pulls[1]] });
  assert.match((await run(changed, showPull())).error, /#42 changed .* by hand on main/);
  const moved = world(t, { head: older });
  assert.deepEqual([(await run(moved, showMain())).state, moved.calls], ['superseded', []]);
});

test('the first deploy replaces the placeholder; a secret no longer sent is taken away first', async t => {
  const state = world(t, { shown: { number: 42, run: 1 }, secrets: ['APP_SECRET', 'OLD_SECRET'] });
  assert.equal((await run(state, forPull())).staging_state, 'deployed');
  assert.deepEqual(state.calls, [`preview pr-42 to ${stage}`, `secret delete OLD_SECRET on ${stage}`, `deploy to ${stage}`]);
  assert.deepEqual(state.workers[stage].versions[0].resources.bindings.map(item => item.name), ['APP_SECRET']);
  // If the deploy after it fails, what was shown is still known.
  const errors = quiet(t);
  const half = world(t, { shown: { number: 7, run: 900 }, secrets: ['OLD_SECRET'], pulls: [pull(42), pull(7, { state: 'closed' })], on: ({ command }) => { if (command?.[0] === 'deploy') throw new Error('no upload'); } });
  assert.equal((await run(half, forPull())).staging_state, 'failed');
  assert.match(errors.join('\n'), /no upload/);
  half.pulls = [pull(42), pull(7)];
  assert.equal((await run(half, showMain())).state, 'kept');
});

test('a pull request that is gone takes no secret away, and one that goes meanwhile is not deployed', async t => {
  const secrets = ['OLD_SECRET'], shown = { number: 42, run: 1 };
  const close = state => { state.pulls = [pull(42, { state: 'closed' })]; };
  const gone = world(t, { shown, secrets, on: ({ path, state }) => { if (path?.endsWith('/schedules')) close(state); } });
  assert.equal((await run(gone, forPull())).staging_state, 'superseded');
  assert.deepEqual(gone.calls, [`preview pr-42 to ${stage}`]);
  const going = world(t, { shown, secrets, on: ({ command, state }) => { if (command?.[0] === 'secret') close(state); } });
  assert.equal((await run(going, forPull())).staging_state, 'superseded');
  assert.deepEqual(going.calls, [`preview pr-42 to ${stage}`, `secret delete OLD_SECRET on ${stage}`]);
});

test('a Preview that holds a secret no longer sent is made again', async t => {
  for (const [plan, name] of [[forPull(), 'pr-42'], [dev(), 'stg']]) {
    const state = world(t);
    const held = (...names) => Object.fromEntries(names.map(key => [key, { type: 'secret_text' }]));
    state.workers[stage].previews[name] = { id: 'x', annotations: {}, env: held('APP_SECRET', 'GONE_SECRET') };
    assert.equal((await run(state, plan)).state, 'deployed');
    assert.deepEqual(state.calls.slice(0, 2), [`preview delete ${name} on ${stage}`, `preview ${name} to ${stage}`]);
    // The staging token is not one of them, and a pull request that is gone deletes nothing.
    const kept = world(t);
    kept.workers[stage].previews[name] = { id: 'x', annotations: {}, env: held('APP_SECRET', ...Object.keys(token)) };
    await run(kept, plan);
    assert.equal(kept.calls[0], `preview ${name} to ${stage}`);
  }
  // It closes after the run's first look.
  const gone = world(t, { on: ({ path, state }) => { if (path?.endsWith('/previews/pr-42/deployments/latest')) state.pulls = [pull(42, { state: 'closed' })]; } });
  gone.workers[stage].previews['pr-42'] = { id: 'x', annotations: {}, env: { GONE_SECRET: { type: 'secret_text' } } };
  await run(gone, forPull());
  assert.deepEqual(gone.calls, []);
});

test('without an Infisical project there is nothing secret to send', async t => {
  const plan = planFor({ ...prPayload, project_slug: '' }, wrangler({ previews: {}, env: { staging: { name: live }, production: { name: live } }, r2_buckets: undefined, images: undefined }), {});
  const bare = { name: live, account_id: account, previews: {}, env: { staging: {}, production: {} } };
  const state = world(t, { main: bare });
  const result = await run(state, plan, { values: {}, config: bare });
  assert.equal(result.staging_state, 'deployed', result.error);
  assert.deepEqual(state.sent, [{}, {}]);
  assert.deepEqual(state.configs[0].previews, {});
});

test('a schedule on the staging Worker stops the deploy to it', async t => {
  const errors = quiet(t);
  const state = world(t, { schedules: ['* * * * *'] });
  assert.equal((await run(state, forPull())).staging_state, 'failed');
  assert.match(errors.join('\n'), /schedule/);
  assert.deepEqual(state.calls, [`preview pr-42 to ${stage}`]);
});

test('a queue consumer on the staging Worker stops the deploy to it', async t => {
  const errors = quiet(t);
  for (const key of ['script', 'script_name', 'service']) {
    const state = world(t, { queues: [{ queue_name: 'a', consumers: [{ [key]: live }] }, { queue_name: 'b', consumers: [{ type: 'worker', [key]: stage }] }] });
    assert.equal((await run(state, forPull())).staging_state, 'failed', key);
    assert.match(errors.at(-1), /consumes the queue b/);
    assert.deepEqual(state.calls, [`preview pr-42 to ${stage}`]);
  }
  const other = world(t, { queues: [{ queue_name: 'a', consumers: [{ script: live }] }, { queue_name: 'c' }] });
  assert.equal((await run(other, forPull())).staging_state, 'deployed');
  // The token need not reach queues; anything else unclear stops it.
  const lines = [];
  t.mock.method(console, 'log', line => lines.push(line));
  assert.equal((await run(world(t, { queues: 403 }), forPull())).staging_state, 'deployed');
  assert.match(lines.join('\n'), /could not look for queue consumers/);
  assert.equal((await run(world(t, { queues: 500 }), forPull())).staging_state, 'failed');
});

test('staging counts as updated only when the new version serves alone, with its secrets', async t => {
  const errors = quiet(t);
  const twist = change => world(t, { on: ({ command, state }) => { if (command?.[0] === 'deploy') change(state.workers[stage].versions[0], state); } });
  const lacking = twist(version => { version.resources.bindings = []; });
  assert.equal((await run(lacking, forPull())).staging_state, 'failed');
  assert.match(errors.at(-1), /missing a required runtime secret/);
  // Cloudflare may list it a little later.
  for (const [late, expected] of [[3, 'deployed'], [99, 'failed']]) {
    const state = world(t);
    const { cloudflare } = state;
    let reads = 0;
    state.cloudflare = async path => {
      const deployed = state.calls.includes(`deploy to ${stage}`);
      if (!deployed || !path.includes(`/scripts/${stage}/`)) return cloudflare(path);
      if (path.endsWith('/deployments') && ++reads < late) return { deployments: [{ versions: [{ version_id: state.workers[stage].versions[1].id, percentage: 100 }] }] };
      return cloudflare(path);
    };
    assert.equal((await run(state, forPull())).staging_state, expected, String(late));
  }
  const split = world(t), original = split.cloudflare;
  split.cloudflare = async path => {
    const answer = await original(path);
    if (split.calls.includes(`deploy to ${stage}`) && path.endsWith(`/scripts/${stage}/deployments`)) answer.deployments[0].versions[0].percentage = 50;
    return answer;
  };
  assert.equal((await run(split, forPull())).staging_state, 'failed');
  assert.match(errors.at(-1), /does not serve what was just uploaded/);
});

test('a change of the live Worker fails the run', async t => {
  for (const command of ['preview', 'deploy']) {
    const state = world(t, { on: event => { if (event.command?.[0] === command) event.state.workers[live].versions.unshift({ ...event.state.workers[live].versions[0], id: 'changed' }); } });
    assert.match((await run(state, forPull())).error, /live Worker changed/, command);
  }
  const state = world(t, { on: event => { if (event.command?.[0] === 'deploy') event.state.workers[live].versions.unshift({ ...event.state.workers[live].versions[0], id: 'changed' }); } });
  assert.match((await run(state, showMain())).error, /live Worker changed/);
});

test('only an address below staging counts', async t => {
  for (const urls of [[], ['https://pr-42-example-web.example.workers.dev'], ['https://pr-42.www.example.com'], ['https://pr-4.staging.example.com'], ['https://pr-42.staging.example.com/x) [y](https://z']]) {
    const state = world(t, { urls });
    assert.match((await run(state, forPull())).error, /pr-42\.staging\.<domain>/, urls[0]);
    assert.deepEqual(state.calls, [`preview pr-42 to ${stage}`]);
  }
  const several = world(t, { urls: ['https://pr-42-example-web.example.workers.dev', 'pr-42.staging.example.com/'] });
  assert.equal((await run(several, forPull())).preview_url, 'https://pr-42.staging.example.com');
});

test('a Worker of that name that is not this site\'s staging gets no upload', async t => {
  const state = world(t, { shown: { message: `Lascade-Co/another@${older} (main)`, tag: 'main-x' } });
  for (const plan of [forPull(), showMain(), dev()]) assert.match((await run(state, plan)).error, /left alone/);
  assert.deepEqual(state.calls, []);
});

test('a pull request that names another Worker, or a binding main lacks, is refused before the staging name is made', async t => {
  const renamed = world(t, { main: wrangler({ name: 'another-web' }) });
  assert.match((await run(renamed, forPull())).error, /base branch deploys to/);
  const beyond = world(t, { main: wrangler({ previews: { images: { binding: 'IMAGES' } } }) });
  assert.match((await run(beyond, forPull())).error, /FILES \(r2_buckets\)/);
  assert.deepEqual([...renamed.calls, ...beyond.calls], []);
});

test('dev is a Preview of the staging Worker, and staging keeps what it shows', async t => {
  const state = world(t, { shown: { number: 7, run: 1 } });
  assert.equal((await run(state, dev())).state, 'deployed');
  assert.deepEqual(state.calls, [`preview stg to ${stage}`]);
});

test('main deploys the live Worker with workers.dev off, and leaves staging to its own run', async t => {
  for (const [name, generated] of Object.entries({ on: {}, off: { workers_dev: false, preview_urls: false } })) {
    const state = world(t, { shown: { number: 7, run: 1 } });
    assert.equal((await run(state, production(), { generated })).state, 'deployed', name);
    assert.deepEqual(state.calls, ['deploy the companion', `deploy to ${live}`], name);
    const config = state.configs.at(-1);
    assert.deepEqual([config.workers_dev, config.preview_urls], [false, false], name);
    assert.deepEqual(config.r2_buckets, [{ binding: 'FILES', bucket_name: 'production-files' }]);
  }
});

test('without a staging Worker nothing changes: old Previews need preview_urls, main deploys as written', async t => {
  const state = world(t);
  const result = await run(state, forPull(), { staging: false });
  assert.deepEqual(state.calls, [`preview pr-42 to ${live}`]);
  assert.equal(result.preview_url, `https://pr-42-${live}.example.workers.dev`);
  assert.equal(Object.hasOwn(result, 'staging_worker'), false);
  assert.match((await run(state, forPull(), { staging: false, generated: { preview_urls: false } })).error, /enable preview_urls/);
  for (const on of [true, false]) {
    const main = world(t);
    assert.equal((await run(main, production(), { staging: false, generated: { workers_dev: on, preview_urls: on } })).state, 'deployed');
    assert.deepEqual([main.configs.at(-1).workers_dev, main.configs.at(-1).preview_urls], [on, on]);
  }
});

test('the config check demands preview_urls only where old Previews need it', () => {
  const generated = place => ({ ...bindings(place), name: live, account_id: account, previews: bindings('staging'), targetEnvironment: place, main: 'index.mjs', assets: { directory: '../client', binding: 'ASSETS' }, no_bundle: true, workers_dev: false, preview_urls: false });
  assert.throws(() => sanitizeConfig(generated('staging'), forPull()), /enable preview_urls/);
  assert.equal(sanitizeConfig(generated('staging'), { ...forPull(), staging_worker: true }).preview_urls, false);
  assert.equal(sanitizeConfig(generated('production'), production()).preview_urls, false);
  assert.throws(() => sanitizeConfig({ ...generated('staging'), preview_urls: undefined }, { ...forPull(), staging_worker: true }), /preview_urls/);
});

test('closing a pull request deletes its Preview on both Workers', async t => {
  const closed = { repo, sha, target: 'pr', pr_number: 42, project: { account_id: account, worker_name: live, preview_mode: 'native', preview_name: 'pr-42', runtime_secrets: [] } };
  const make = previews => { const state = world(t); for (const name of previews) state.workers[name].previews = { 'pr-42': {}, 'pr-7': {}, staging: {} }; return state; };
  const remove = state => deletePreviews(closed, { wranglerBin: '/w', env: {}, execute: state.execute, cloudflare: state.cloudflare, pause: async () => {} });
  const both = make([live, stage]);
  assert.equal((await remove(both)).state, 'deleted');
  for (const name of [live, stage]) assert.deepEqual(Object.keys(both.workers[name].previews), ['pr-7', 'staging'], name);
  for (const name of [live, stage]) assert.equal((await remove(make([name]))).state, 'deleted');
  assert.equal((await remove(make([]))).state, 'absent');
  // One that fails does not keep the other from being deleted.
  const broken = make([live, stage]);
  const { execute } = broken;
  broken.execute = (node, args, options) => { if (args.includes(stage)) throw new Error('refused'); execute(node, args, options); };
  await assert.rejects(remove(broken), /refused/);
  assert.deepEqual(Object.keys(broken.workers[live].previews), ['pr-7', 'staging']);
});

test('the comment links both addresses and says how to open them', () => {
  const plan = { repo, sha, target: 'pr', pr_number: 42 };
  const options = { result: 'deployed', previewUrl: 'https://pr-42.staging.example.com', runUrl: 'https://ci.lascade.com/?repo=actions&run=1&attempt=1' };
  const body = previewCommentBody(plan, { ...options, stagingWorker: true, staging: { state: 'deployed', url: 'https://staging.example.com' } });
  for (const text of ['https://pr-42.staging.example.com', '**Staging:** https://staging.example.com shows this pull request now.', 'Open it on a device with our WARP. Sign-in and payments work only on staging.', 'certificate']) assert.ok(body.includes(text), text);
  assert.doesNotMatch(body, /Cloudflare Access/);
  assert.match(previewCommentBody(plan, options), /Staff only \(Cloudflare Access\)/);
  for (const result of ['failed', 'superseded', 'removed', 'absent']) assert.equal(previewCommentBody(plan, { ...options, result, stagingWorker: true }), previewCommentBody(plan, { ...options, result }));
});

// ---- A key of the staging Worker's own ----

const [keyId, keySecret, keyHosts] = stagingKeyNames;
const baseWith = (names = stagingKeyNames, extra = {}, settings = {}) => ({ env: { ...Object.fromEntries(names.map(name => [name, { type: 'secret_text' }])), ...extra }, ...settings });
const withKey = change => ({ held: stagingKeyNames, base: baseWith(), ...change });
const bound = version => (version.env ? Object.keys(version.env) : version.resources.bindings.map(item => item.name)).sort();
const sorted = (...names) => [...names, ...stagingKeyNames].sort();
const flagged = state => state.args.map(args => args.includes('--ignore-base-config'));

test('a staging Worker keeps its own key on every deploy, and its Previews get it; the shared token is not sent', async t => {
  for (const shown of [undefined, { run: 1 }]) {
    const state = world(t, withKey({ shown }));
    const result = await run(state, forPull(), { env: token });
    assert.deepEqual([result.state, result.staging_state], ['deployed', 'deployed'], result.error);
    assert.deepEqual(state.calls, [`preview pr-42 to ${stage}`, `deploy to ${stage}`]);
    assert.deepEqual(state.sent, [{ APP_SECRET: 's' }, { APP_SECRET: 's' }]);
    assert.deepEqual(flagged(state), [false, false]);
    assert.deepEqual(state.configs[0], state.configs[1]);
    assert.equal(state.configs[0].main, 'staging-access-entry.mjs');
    assert.deepEqual(state.configs[0].secrets.required, ['APP_SECRET']);
    assert.doesNotMatch(JSON.stringify([state.configs, state.args]), /STAGING_/);
    assert.deepEqual(bound(state.workers[stage].versions[0]), sorted('APP_SECRET'));
    assert.deepEqual(bound(state.workers[stage].previews['pr-42']), sorted('APP_SECRET'));
  }
});

test('main on staging and dev keep the key too, with or without the shared token in the runner', async t => {
  for (const env of [token, {}, { STAGING_ACCESS_CLIENT_ID: 'half' }]) {
    const state = world(t, withKey({ pulls: [] }));
    assert.equal((await run(state, showMain(), { env })).state, 'deployed');
    assert.deepEqual(bound(state.workers[stage].versions[0]), sorted('APP_SECRET'));
    const stg = world(t, withKey());
    assert.equal((await run(stg, dev(), { env })).state, 'deployed');
    assert.deepEqual(bound(stg.workers[stage].previews.stg), sorted('APP_SECRET'));
  }
});

test('the shared token goes from a staging Worker and a Preview that get a key', async t => {
  const state = world(t, { shown: { run: 1 } });
  await run(state, forPull(), { env: token });
  assert.ok(bound(state.workers[stage].versions[0]).includes('STAGING_ACCESS_CLIENT_ID'));
  state.workers[stage].base = baseWith();
  state.workers[stage].versions[0].resources.bindings.push(...stagingKeyNames.map(name => ({ type: 'secret_text', name })));
  state.calls.length = 0;
  assert.equal((await run(state, forPull(), { env: token, runId: 501 })).staging_state, 'deployed');
  assert.deepEqual(state.calls, [`preview delete pr-42 on ${stage}`, `preview pr-42 to ${stage}`, `secret delete STAGING_ACCESS_CLIENT_ID on ${stage}`, `secret delete STAGING_ACCESS_CLIENT_SECRET on ${stage}`, `deploy to ${stage}`]);
  for (const place of [state.workers[stage].versions[0], state.workers[stage].previews['pr-42']]) assert.deepEqual(bound(place), sorted('APP_SECRET'));
  // And back, once the key is gone from both places.
  delete state.workers[stage].base;
  state.workers[stage].versions[0].resources.bindings = [{ type: 'secret_text', name: 'APP_SECRET' }];
  assert.equal((await run(state, forPull(), { env: token, runId: 502 })).staging_state, 'deployed');
  assert.deepEqual(bound(state.workers[stage].previews['pr-42']), ['APP_SECRET', ...Object.keys(token)].sort());
  assert.equal(state.args.at(-2).includes('--ignore-base-config'), true);
});

test('with a key a Preview is made anew each time, so that it has the host list of today', async t => {
  const state = world(t, withKey());
  await run(state, forPull());
  state.calls.length = 0;
  assert.equal((await run(state, forPull(), { runId: 501 })).state, 'deployed');
  assert.deepEqual(state.calls, [`preview delete pr-42 on ${stage}`, `preview pr-42 to ${stage}`, `deploy to ${stage}`]);
  // A run that is out of date deletes nothing.
  state.calls.length = 0;
  let looks = 0;
  const github = state.github;
  state.github = async path => (/\/pulls\/42$/.test(path) && ++looks > 1 ? pull(42, { state: 'closed' }) : github(path));
  assert.equal((await run(state, forPull(), { runId: 502 })).state, 'superseded');
  assert.deepEqual(state.calls, []);
});

test('an incomplete key stops staging and pull requests before anything is written, and names infra', async t => {
  const part = [keyId, keySecret];
  const cases = [
    [{ held: part, base: baseWith() }, /STAGING_KEY_HOSTS missing on the Worker/],
    [{ held: stagingKeyNames }, /STAGING_KEY_ID, STAGING_KEY_SECRET, STAGING_KEY_HOSTS missing in its Preview base settings/],
    [{ base: baseWith() }, /missing on the Worker/],
    [{ held: part, base: baseWith(part) }, /missing on the Worker; STAGING_KEY_HOSTS missing in its Preview/],
    [{ held: [keyHosts] }, /STAGING_KEY_ID, STAGING_KEY_SECRET missing on the Worker/],
    [{ held: stagingKeyNames, base: baseWith(part, { [keyHosts]: { type: 'plain_text', text: 'hidden' } }) }, /STAGING_KEY_HOSTS missing in its Preview/],
  ];
  for (const [options, pattern] of cases) for (const plan of [forPull(), dev(), showMain()]) {
    const state = world(t, { pulls: plan.target === 'pr' ? [pull(42)] : [], ...options });
    const { error } = await run(state, plan, { env: token });
    assert.match(error, pattern, plan.target);
    assert.match(error, /infra/);
    assert.doesNotMatch(error, /hidden/);
    assert.deepEqual(state.calls, []);
  }
});

test('with a key, the Preview base settings may hold nothing else', async t => {
  for (const [base, name] of [[baseWith(undefined, { OTHER: { type: 'plain_text', text: 'hidden' } }), 'OTHER'], [baseWith(undefined, {}, { limits: { cpu_ms: 5 } }), 'limits'], [baseWith(undefined, {}, { observability: { enabled: true } }), 'observability'], [baseWith(undefined, {}, { tail_consumers: [{ name: 'x' }] }), 'tail_consumers']]) {
    const state = world(t, withKey({ base }));
    const { error } = await run(state, forPull());
    assert.match(error, new RegExp(`also hold ${name},`));
    assert.doesNotMatch(error, /hidden/);
    assert.deepEqual(state.calls, []);
  }
  // Settings that do nothing are fine, and without a key nobody minds.
  const idle = world(t, withKey({ base: baseWith(undefined, { OLD: null }, { logpush: false, limits: {}, tail_consumers: [], placement: null, observability: { enabled: false, head_sampling_rate: 1 } }) }));
  assert.equal((await run(idle, forPull())).staging_state, 'deployed');
  const keyless = world(t, { base: baseWith([], { OTHER: { type: 'plain_text' } }) });
  assert.equal((await run(keyless, forPull())).staging_state, 'deployed');
  assert.equal(keyless.args[0].includes('--ignore-base-config'), true);
});

test('a key that comes or goes during a run is not touched, and the run says so', async t => {
  const coming = world(t, { shown: { run: 1 }, on: ({ command, state }) => {
    if (command?.[0] !== 'preview') return;
    state.workers[stage].base = baseWith();
    state.workers[stage].versions[0].resources.bindings.push(...stagingKeyNames.map(name => ({ type: 'secret_text', name })));
  } });
  const lines = quiet(t);
  assert.equal((await run(coming, forPull(), { env: token })).staging_state, 'failed');
  assert.deepEqual(coming.calls, [`preview pr-42 to ${stage}`]);
  assert.match(lines.join(), /infra gave a staging key to example-web-staging during this run/);
});

test('a Preview or a deploy that ends up without the whole key fails', async t => {
  const preview = world(t, withKey({ on: ({ command, state }) => { if (command?.[0] === 'preview') delete state.workers[stage].previews['pr-42'].env[keyHosts]; } }));
  assert.match((await run(preview, forPull())).error, /did not get the staging Worker's key.*infra/);
  const own = world(t, withKey({ pulls: [], on: ({ command, state }) => { if (command?.[0] === 'deploy') state.workers[stage].versions[0].resources.bindings = [{ type: 'secret_text', name: 'APP_SECRET' }]; } }));
  assert.match((await run(own, showMain())).error, /infra.*run it again/);
});

test('a key that changes during the staging deploy itself names infra, not a removal', async t => {
  const bind = names => ({ command, state }) => { if (command?.[0] === 'deploy') state.workers[stage].versions[0].resources.bindings = names.map(name => ({ type: 'secret_text', name })); };
  for (const options of [{ on: bind(['APP_SECRET', ...stagingKeyNames]) }, { on: bind(['APP_SECRET', keyId]) }, withKey({ on: bind(['APP_SECRET', keyId]) })]) {
    const { error } = await run(world(t, { pulls: [], ...options }), showMain());
    assert.match(error, /infra changed the staging key of example-web-staging during this run: run it again/);
    assert.doesNotMatch(error, /review their removal/);
  }
  // Any other secret is still what it was.
  const { error } = await run(world(t, withKey({ pulls: [], on: bind(['APP_SECRET', 'ELSE', ...stagingKeyNames]) })), showMain());
  assert.match(error, /review their removal/);
  const preview = world(t, withKey({ on: ({ command, state }) => { if (command?.[0] === 'preview') delete state.workers[stage].previews['pr-42'].env[keyHosts]; } }));
  assert.match((await run(preview, forPull())).error, /infra.*run it again/);
});

test('generated variables may not use the names of the key either', () => {
  const config = { ...bindings('production'), name: live, account_id: account, previews: bindings('staging'), targetEnvironment: 'production', main: 'index.mjs', assets: { directory: '../client', binding: 'ASSETS' }, no_bundle: true, workers_dev: false, preview_urls: false };
  assert.ok(sanitizeConfig(config, production()));
  for (const name of stagingKeyNames) for (const change of [{ vars: { [name]: 'hidden' } }, { previews: { ...bindings('staging'), vars: { [name]: 'hidden' } } }]) {
    assert.throws(() => sanitizeConfig({ ...config, ...change }, production()), error => error.message.startsWith(`${name} is reserved`) && !/hidden/.test(error.message));
  }
});

test('production never looks at the key, whatever its state', async t => {
  for (const options of [withKey(), { held: [keyId] }, { base: baseWith() }]) {
    const state = world(t, { ...options, on: ({ path }) => { if (path?.includes(stage)) assert.fail(path); } });
    assert.equal((await run(state, production(), { env: token })).state, 'deployed');
    assert.deepEqual(state.sent, [{ APP_SECRET: 's' }]);
  }
});

test('a project may not use the names of the key', () => {
  for (const name of stagingKeyNames) {
    const bucket = { r2_buckets: [{ binding: name, bucket_name: 'files' }] };
    for (const payload of [prPayload, { ...base, branch: 'main', sha: mainSha }]) {
      assert.throws(() => planFor(payload, wrangler(), { [name]: 'hidden' }), error => /reserved for the staging Worker's own key, which infra sets/.test(error.message) && !/hidden/.test(error.message));
      assert.throws(() => planFor(payload, wrangler({ previews: bucket, env: { staging: { name: live, ...bucket }, production: { name: live, ...bindings('production') } } })), /reserved/);
    }
  }
});

test('the address of a Preview made anew may be listed a little later', async t => {
  const urls = [];
  let looks = 0;
  const state = world(t, withKey({ urls, on: ({ path, state: now }) => { if (now.calls.length && path?.endsWith('/previews/pr-42') && ++looks === 9) urls.push('https://pr-42.staging.example.com'); } }));
  assert.equal((await run(state, forPull())).preview_url, 'https://pr-42.staging.example.com');
});
