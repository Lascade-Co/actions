// The shared staging Preview of a site: a pull request's run puts itself on it
// beside its own Preview, and main fills in when no open pull request is shown.
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { applyStagingChoice, dispatchTarget, prepare, stagingChoice, validateDispatch } from './config.mjs';
import { projectFromSource } from './source.mjs';
import { deploy, deploymentArgs, isCurrent, previewCommentBody } from './deploy.mjs';
import { nextDeployedPull, readPreview } from './shared-preview.mjs';
import { stagingAccess, usesStagingAccess } from './staging-access.mjs';

const repo = 'Lascade-Co/example-web';
const sha = 'a'.repeat(40), other = 'b'.repeat(40), mainSha = 'c'.repeat(40), baseSha = 'd'.repeat(40);
const account = 'e'.repeat(32);
const base = { repo, project_slug: 'example-web', source_run_url: `https://github.com/${repo}/actions/runs/1` };
const prPayload = { ...base, branch: 'feat/x', sha, pr_number: 42, pr_action: 'synchronize', staging: true };
const refresh = { ...base, branch: 'main', sha: baseSha, staging: true };
const wrangler = {
  name: 'example-web', account_id: account, images: { binding: 'IMAGES' }, previews: { images: { binding: 'IMAGES' } },
  env: { staging: { name: 'example-web', images: { binding: 'IMAGES' } }, production: { name: 'example-web', images: { binding: 'IMAGES' } } },
};
const source = (config = wrangler) => ({
  pkg: { packageManager: 'pnpm@10.0.0', devDependencies: { wrangler: '4.176.0' }, scripts: { 'check:deploy': 'true', 'build:vinext': 'true' } },
  wrangler: config, submodule_repos: [],
});
const planFor = (payload, config) => prepare(payload, projectFromSource(payload, source(config), { APP_SECRET: 's' }));
const showMain = () => planFor(applyStagingChoice(refresh, stagingChoice(mainSha)));
const showPull = (number = 42, head = sha) => planFor(applyStagingChoice(refresh, stagingChoice(head, number)));

const pull = (number, change = {}) => ({
  number, state: 'open', draft: false, user: { login: 'someone' }, head: { sha, repo: { full_name: repo } },
  base: { ref: 'main', sha: baseSha, repo: { full_name: repo } }, ...change,
});
const file = text => ({ type: 'file', encoding: 'base64', content: Buffer.from(text).toString('base64'), size: Buffer.byteLength(text) });
const caller = 'jobs:\n  deploy:\n    uses: Lascade-Co/actions/.github/workflows/vinext-deploy-trigger.yml@main\n    with:\n      staging: true\n';
const showing = (number, run, { secrets = ['APP_SECRET'], message = `${repo}${number ? `#${number}` : ''}@${other}` } = {}) => ({
  id: 'd0', annotations: { 'workers/message': message, 'workers/tag': `run-${run}-x` },
  env: Object.fromEntries(secrets.map(name => [name, { type: 'secret_text' }])),
});

// GitHub, Cloudflare and Wrangler for one deploy. `latest`: what staging shows before.
async function runDeploy(t, plan, { pulls = [pull(42)], latest, workflow = caller, urls = ['https://staging-example-web.example.workers.dev', 'https://staging.www.example.com'], runId = 500, head = mainSha, baseWrangler = wrangler, onUpload = () => {} } = {}) {
  const root = mkdtempSync(join(tmpdir(), 'vinext-shared-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const bundleRoot = join(root, 'bundle'), envFile = join(root, 'infisical.json');
  for (const name of ['server', 'client']) mkdirSync(join(bundleRoot, name), { recursive: true });
  writeFileSync(join(bundleRoot, 'server/index.mjs'), 'export default {};');
  writeFileSync(join(bundleRoot, 'server/wrangler.json'), JSON.stringify({
    ...wrangler, env: undefined, targetEnvironment: 'staging', main: 'index.mjs', assets: { directory: '../client', binding: 'ASSETS' },
    no_bundle: true, workers_dev: true, preview_urls: true,
  }));
  writeFileSync(join(bundleRoot, 'vinext-release.json'), JSON.stringify({ repo, sha: plan.sha, target: plan.target, worker: 'example-web' }));
  writeFileSync(envFile, JSON.stringify({ APP_SECRET: 's' }));
  const world = { production: 'v1', previews: latest ? { staging: latest } : {} };
  const calls = [], secrets = [];
  const missing = path => { throw new Error(`API request failed (404) at ${path}`); };
  const cloudflare = async path => {
    if (path.endsWith('/scripts/example-web/deployments')) return { deployments: [{ versions: [{ version_id: world.production, percentage: 100 }] }] };
    const [, name, rest] = /\/previews\/([a-z0-9-]+)(\/deployments\/latest)?$/.exec(path) ?? assert.fail(path);
    if (!world.previews[name]) missing(path);
    return rest ? world.previews[name] : { id: 'p', name, urls: name === 'staging' ? urls : [`https://${name}.www.example.com`] };
  };
  const github = async path => {
    const number = /\/pulls\/(\d+)$/.exec(path)?.[1];
    if (number) return pulls.find(item => item.number === Number(number)) ?? assert.fail(path);
    if (path === `/repos/${repo}/commits/main`) return { sha: head };
    if (path === `/repos/${repo}/contents/wrangler.jsonc?ref=${baseSha}`) return file(JSON.stringify(baseWrangler));
    if (path === `/repos/${repo}/contents/wrangler.jsonc?ref=${head}`) return file(JSON.stringify(wrangler));
    if (path === `/repos/${repo}/contents/.github/workflows?ref=${head}`) return [{ type: 'file', name: 'deploy.yml' }];
    if (path === `/repos/${repo}/contents/.github/workflows/deploy.yml?ref=${head}`) return file(workflow);
    return assert.fail(`Unexpected GitHub path: ${path}`);
  };
  const execute = (_command, args) => {
    const name = args[args.indexOf('--name') + 1];
    if (args[2] === 'delete') { calls.push(`delete ${name}`); delete world.previews[name]; return; }
    assert.equal(args[1], 'preview');
    calls.push(`upload ${name}`);
    secrets.push(JSON.parse(readFileSync(args[args.indexOf('--secrets-file') + 1], 'utf8')));
    onUpload(name, world);
    world.previews[name] = {
      id: `d-${calls.length}`, env: { APP_SECRET: { type: 'secret_text' } },
      annotations: { 'workers/tag': args[args.indexOf('--tag') + 1], 'workers/message': args[args.indexOf('--message') + 1] },
    };
  };
  const result = await deploy(plan, { bundleRoot, envFile, wranglerBin: '/wrangler.js', env: {}, github, cloudflare, execute, runId, pause: async () => {} })
    .catch(error => ({ error: error.message }));
  return { result, calls, secrets, world };
}
const quiet = t => { const lines = []; t.mock.method(console, 'error', line => lines.push(line)); return lines; };

test('staging is only for a pull request or main, and the choice is the runner\'s', () => {
  assert.equal(dispatchTarget(prPayload), 'pr');
  assert.equal(dispatchTarget(refresh), 'shared');
  for (const bad of [{ ...refresh, branch: 'dev' }, { ...refresh, staging: false }, { ...refresh, staging: 'true' }, { ...prPayload, shown_pr: 3 }, { ...refresh, shown_pr: 0 }, { ...base, branch: 'main', sha, shown_pr: 3 }]) {
    assert.throws(() => validateDispatch(bad), /staging must be true|Invalid shown_pr/, JSON.stringify(bad));
  }
  assert.deepEqual(applyStagingChoice(refresh, stagingChoice(mainSha)), { ...refresh, sha: mainSha });
  assert.deepEqual(applyStagingChoice(refresh, stagingChoice(sha, 42)), { ...refresh, sha, shown_pr: 42 });
  // A pull request number in the request itself counts for nothing.
  assert.deepEqual(applyStagingChoice({ ...refresh, shown_pr: 7 }, stagingChoice(mainSha)), { ...refresh, sha: mainSha });
  for (const bad of [undefined, '', '0', `x-${sha}`, `0-${sha}0`]) assert.throws(() => applyStagingChoice(refresh, bad), /not decided/);
  assert.throws(() => applyStagingChoice(prPayload, stagingChoice(sha)), /not decided/);
});

test('main is planned with staging values for the staging Preview, never as production', () => {
  for (const [plan, shown] of [[showMain(), undefined], [showPull(), 42]]) {
    assert.equal(plan.target, 'shared');
    assert.equal(plan.infisical_env, 'staging');
    assert.equal(plan.project.preview_name, 'staging');
    assert.equal(plan.shown_pr, shown);
    const args = deploymentArgs(plan, '/config', '/secrets', 'tag');
    assert.deepEqual(args.slice(0, 3), ['preview', '--name', 'staging']);
    assert.equal(args.includes('deploy'), false);
    assert.equal(args[args.indexOf('--message') + 1], shown ? `${repo}#42@${sha}` : `${repo}@${mainSha}`);
  }
  assert.throws(() => deploymentArgs({ ...showMain(), project: { preview_mode: 'native', preview_name: 'stg' } }, '/c', '/s', 't'), /Invalid shared/);
  assert.throws(() => planFor(applyStagingChoice(refresh, stagingChoice(mainSha)), { ...wrangler, previews: undefined }), /native previews block/);
  const d1 = [{ binding: 'DB', database_name: 'x', database_id: 'y', migrations_dir: 'migrations' }];
  assert.throws(() => planFor(applyStagingChoice(refresh, stagingChoice(mainSha)), { ...wrangler, previews: { d1_databases: d1 }, env: { ...wrangler.env, staging: { name: 'example-web', d1_databases: d1 } } }), /D1 migrations/);
});

test('a pull request without staging gets the plan it always had', () => {
  const { staging: _, ...plain } = prPayload;
  assert.equal(Object.hasOwn(planFor(plain), 'staging'), false);
  const { staging, ...rest } = planFor(prPayload);
  assert.equal(staging, true);
  assert.equal(JSON.stringify(rest), JSON.stringify(planFor(plain)));
});

test('a pull request goes to its own Preview and then, with the same bundle, to staging', async t => {
  const { result, calls, secrets, world } = await runDeploy(t, planFor(prPayload));
  assert.deepEqual(calls, ['upload pr-42', 'upload staging']);
  assert.deepEqual(secrets[1], secrets[0]);
  assert.equal(result.state, 'deployed');
  assert.equal(result.preview_name, 'pr-42');
  assert.equal(result.staging_state, 'deployed');
  assert.equal(result.staging_url, 'https://staging.www.example.com');
  assert.equal(world.previews.staging.annotations['workers/message'], `${repo}#42@${sha}`);
  assert.match(world.previews.staging.annotations['workers/tag'], /^run-500-/);
});

test('the newest run wins staging, and always wins over main', async t => {
  const plan = planFor(prPayload);
  const pulls = [pull(42), pull(7)];
  const cases = [
    ['a newer run of an open one', showing(7, 501), pulls, 'superseded'],
    ['an older run', showing(7, 499), pulls, 'deployed'],
    ['a newer run of a closed one', showing(7, 501), [pull(42), pull(7, { state: 'closed' })], 'deployed'],
    ['main, by a newer run', showing(undefined, 501), pulls, 'deployed'],
  ];
  for (const [name, latest, open, state] of cases) {
    const { result, calls } = await runDeploy(t, plan, { latest, pulls: open });
    assert.equal(result.staging_state, state, name);
    assert.equal(result.staging_shown, state === 'superseded' ? 7 : '', name);
    assert.deepEqual(calls, state === 'superseded' ? ['upload pr-42'] : ['upload pr-42', 'upload staging'], name);
  }
});

test('a pull request into another branch, or before main switches staging on, gets only its own Preview', async t => {
  const into = await runDeploy(t, planFor(prPayload), { pulls: [pull(42, { base: { ...pull(42).base, ref: 'dev' } })] });
  assert.deepEqual([into.result.staging_state, into.calls], ['superseded', ['upload pr-42']]);
  for (const workflow of [caller.replace('staging: true', 'staging: false'), caller.replace('      staging: true', '      # staging: true'), caller.replace('vinext-deploy-trigger', 'service-deploy-trigger')]) {
    const off = await runDeploy(t, planFor(prPayload), { workflow });
    assert.deepEqual([off.result.state, off.result.staging_state, off.calls], ['deployed', 'off', ['upload pr-42']], workflow);
  }
});

test('a staging failure leaves the pull request\'s own result standing', async t => {
  const errors = quiet(t);
  const cases = [
    [{ urls: ['https://staging-example-web.example.workers.dev'] }, /previews_enabled/],
    [{ latest: showing(42, 1, { message: 'by hand' }) }, /left alone/],
    [{ onUpload: (name, world) => { if (name === 'staging') world.production = 'v2'; } }, /changed active production/],
  ];
  for (const [options, reason] of cases) {
    const { result } = await runDeploy(t, planFor(prPayload), options);
    assert.deepEqual([result.state, result.preview_name, result.staging_state, result.staging_url], ['deployed', 'pr-42', 'failed', '']);
    assert.match(errors.at(-1), reason);
  }
});

test('main fills in when staging shows nothing, main or a pull request that is gone', async t => {
  const gone = [{ state: 'closed' }, { draft: true }, { base: { ...pull(7).base, ref: 'dev' } }].map(change => [showing(7, 900), [pull(7, change)]]);
  for (const [latest, pulls] of [[undefined, []], [showing(undefined, 900), []], ...gone]) {
    const { result, calls, world } = await runDeploy(t, showMain(), { latest, pulls });
    assert.deepEqual([result, calls], [{ state: 'deployed', staging_url: 'https://staging.www.example.com' }, ['upload staging']]);
    assert.equal(world.previews.staging.annotations['workers/message'], `${repo}@${mainSha}`);
  }
});

test('an open pull request on staging is never replaced by main or by another one', async t => {
  for (const plan of [showMain(), showPull()]) {
    const { result, calls } = await runDeploy(t, plan, { latest: showing(7, 1), pulls: [pull(42), pull(7)] });
    assert.deepEqual([result, calls], [{ state: 'kept', shown: 7 }, []]);
  }
});

test('the next pull request replaces a closed one', async t => {
  const pulls = [pull(42), pull(7, { state: 'closed' })];
  const { result, world } = await runDeploy(t, showPull(), { latest: showing(7, 1), pulls });
  assert.equal(result.state, 'deployed');
  assert.equal(world.previews.staging.annotations['workers/message'], `${repo}#42@${sha}`);
});

test('a choice that time has overtaken uploads nothing', async t => {
  const moved = await runDeploy(t, showMain(), { head: other });
  assert.deepEqual([moved.result, moved.calls], [{ state: 'superseded' }, []]);
  const github = item => async () => item;
  assert.equal(await isCurrent(showPull(), github(pull(42))), true);
  assert.equal(await isCurrent(showPull(), github(pull(42, { state: 'closed' }))), false);
});

test('a chosen pull request that changed is a failure, as a closed one may still be up', async t => {
  const changes = { pushed: { head: { sha: other, repo: { full_name: repo } } }, draft: { draft: true }, closed: { state: 'closed' }, 'other base': { base: { ...pull(42).base, ref: 'dev' } } };
  for (const [name, change] of Object.entries(changes)) {
    const { result, calls } = await runDeploy(t, showPull(), { latest: showing(7, 1), pulls: [pull(42, change), pull(7, { state: 'closed' })] });
    assert.match(result.error ?? '', /#42 changed .* by hand on main/, name);
    assert.deepEqual(calls, [], name);
  }
  // Nothing is stale when an open one is up.
  const kept = await runDeploy(t, showPull(), { latest: showing(7, 1), pulls: [pull(42, { draft: true }), pull(7)] });
  assert.deepEqual(kept.result, { state: 'kept', shown: 7 });
});

test('a pull request that takes over stays on the Worker main deploys to', async t => {
  for (const change of [{ name: 'another-web' }, { account_id: 'f'.repeat(32) }]) {
    const { result, calls } = await runDeploy(t, showPull(), { baseWrangler: { ...wrangler, ...change } });
    assert.match(result.error ?? '', /must use the Worker and account its base branch deploys to/);
    assert.deepEqual(calls, []);
  }
});

test('the staging login token goes to the shared Preview too', () => {
  const token = { STAGING_ACCESS_CLIENT_ID: 'id', STAGING_ACCESS_CLIENT_SECRET: 'secret' };
  for (const plan of [showMain(), showPull()]) {
    assert.equal(usesStagingAccess(plan), true);
    assert.deepEqual(stagingAccess(plan, token), token);
  }
});

test('only a caller that asks for it may read a Preview that shows main', async () => {
  const latest = showing(undefined, 1);
  const cloudflare = async path => path.endsWith('/latest') ? latest : { id: 'p' };
  const info = { repo, account_id: account, worker: 'example-web' };
  await assert.rejects(readPreview(info, cloudflare), /left alone/);
  assert.deepEqual((await readPreview(info, cloudflare, { main: true })).shown, { number: undefined, run: 1 });
});

test('a Preview holding a secret that is no longer sent is made again; the staging login\'s token is not one', async t => {
  const stale = await runDeploy(t, showMain(), { latest: showing(undefined, 1, { secrets: ['APP_SECRET', 'OLD_SECRET'] }) });
  assert.deepEqual([stale.result.state, stale.calls], ['deployed', ['delete staging', 'upload staging']]);
  const token = await runDeploy(t, showMain(), { latest: showing(undefined, 1, { secrets: ['APP_SECRET', 'STAGING_ACCESS_CLIENT_ID'] }) });
  assert.deepEqual(token.calls, ['upload staging']);
});

test('a refresh that cannot show its address fails', async t => {
  const { result } = await runDeploy(t, showMain(), { urls: ['https://staging-example-web.example.workers.dev'] });
  assert.match(result.error, /previews_enabled/);
});

test('next in line is the most recently updated open pull request whose own Preview deployed', async () => {
  const at = letter => ({ head: { sha: letter.repeat(40), repo: { full_name: repo } } });
  const pulls = [pull(1, { ...at('1'), user: { login: 'dependabot[bot]' } }), pull(2, { ...at('2'), draft: true }), pull(3, at('3')), pull(4, at('4')), pull(5, at('5'))];
  const statuses = { 3: [{ context: 'vinext/preview', state: 'failure' }, { context: 'vinext/preview', state: 'success' }], 4: [{ context: 'other', state: 'failure' }, { context: 'vinext/preview', state: 'success' }] };
  const github = list => async path => path.includes('/pulls?') ? list : statuses[/commits\/(\d)/.exec(path)[1]] ?? [];
  assert.equal((await nextDeployedPull(repo, github(pulls))).number, 4);
  assert.equal(await nextDeployedPull(repo, github(pulls.slice(0, 3))), undefined);
});

test('the comment names staging only for a run that went for it', () => {
  const plan = { repo, sha, target: 'pr', pr_number: 42 };
  const runUrl = 'https://ci.lascade.com/?repo=actions&run=1&attempt=1';
  const body = (staging, result = 'deployed') => previewCommentBody(plan, { result, previewUrl: 'https://pr-42.www.example.com', runUrl, staging });
  const plain = previewCommentBody(plan, { result: 'deployed', previewUrl: 'https://pr-42.www.example.com', runUrl });
  // cli.mjs passes undefined or empty strings when there was no staging part.
  assert.equal(body({ state: '', url: '', shown: '' }), plain);
  assert.equal(body({ state: undefined, url: undefined, shown: undefined }), plain);
  assert.doesNotMatch(plain, /\*\*Staging/);
  assert.match(body({ state: 'deployed', url: 'https://staging.www.example.com' }), /\*\*Staging:\*\* https:\/\/staging\.www\.example\.com shows this pull request/);
  assert.match(body({ state: 'superseded', shown: '7' }), /it shows #7/);
  assert.match(body({ state: 'failed' }), /not updated: that part failed/);
  assert.match(body({ state: 'off' }), /`main` does not switch it on/);
  for (const staging of [{ state: 'superseded', shown: '' }, { state: 'superseded', shown: '7) [x](y' }, { state: 'deployed', url: 'https://x) [y](z' }]) assert.equal(body(staging), plain);
  assert.equal(body({ state: 'deployed', url: 'https://staging.www.example.com' }, 'failed').includes('staging.www'), false);
});

// The command line, with GitHub mocked.
async function cli(t, command, env, respond) {
  const root = mkdtempSync(join(tmpdir(), 'vinext-shared-cli-'));
  const before = { env: { ...process.env }, argv: process.argv[2], code: process.exitCode, fetch: globalThis.fetch };
  const errors = quiet(t), bodies = [];
  t.mock.method(console, 'log', () => {});
  try {
    Object.assign(process.env, { GITHUB_OUTPUT: join(root, 'out'), GH_TOKEN: 't' }, env);
    writeFileSync(join(root, 'out'), '');
    process.argv[2] = command;
    process.exitCode = undefined;
    globalThis.fetch = async (url, options = {}) => { if (options.body) bodies.push([new URL(url).pathname, JSON.parse(options.body)]); return new Response(JSON.stringify(await respond(new URL(url)))); };
    await import(`./cli.mjs?shared=${Math.random()}`);
    return { code: process.exitCode, output: readFileSync(join(root, 'out'), 'utf8'), errors, bodies };
  } finally {
    for (const key of Object.keys(process.env)) if (!Object.hasOwn(before.env, key)) delete process.env[key];
    Object.assign(process.env, before.env);
    process.argv[2] = before.argv;
    process.exitCode = before.code;
    globalThis.fetch = before.fetch;
    t.mock.restoreAll();
    rmSync(root, { recursive: true, force: true });
  }
}

test('CLI chooses main or the next pull request, and later jobs refuse to go without that choice', async t => {
  const respond = pulls => url => url.pathname.endsWith('/pulls') ? pulls : url.pathname.endsWith('/statuses') ? [{ context: 'vinext/preview', state: 'success' }] : url.pathname.endsWith('/commits/main') ? { sha: mainSha } : url.pathname.endsWith('/contents/wrangler.jsonc') ? file(JSON.stringify(wrangler))
    : url.hostname === 'api.cloudflare.com' ? { result: { deployments: [{ versions: [{ version_id: 'v', percentage: 100 }] }] } } : assert.fail(String(url));
  const PAYLOAD_JSON = JSON.stringify(refresh), CLOUDFLARE_API_TOKEN = 'c';
  assert.equal((await cli(t, 'choose-staging', { PAYLOAD_JSON, CLOUDFLARE_API_TOKEN }, respond([]))).output, `choice=0-${mainSha}\n`);
  assert.equal((await cli(t, 'choose-staging', { PAYLOAD_JSON, CLOUDFLARE_API_TOKEN }, respond([pull(42)]))).output, `choice=42-${sha}\n`);
  assert.equal((await cli(t, 'choose-staging', { PAYLOAD_JSON: JSON.stringify(prPayload), CLOUDFLARE_API_TOKEN }, respond([]))).code, 1);
  const without = await cli(t, 'prepare', { PAYLOAD_JSON, STAGING_CHOICE: '' }, () => assert.fail('no request expected'));
  assert.equal(without.code, 1);
  assert.match(without.errors.join('\n'), /not decided/);
});

test('CLI refuses a refresh for a project main does not name, before Infisical is asked', async t => {
  const hosts = [];
  const respond = url => {
    hosts.push(url.hostname);
    if (url.pathname.endsWith('/commits/main')) return { sha: mainSha };
    if (url.pathname.endsWith('/contents/.github/workflows')) return [{ type: 'file', name: 'deploy.yml' }];
    if (url.pathname.endsWith('/contents/.github/workflows/deploy.yml')) return file(`${caller}      project_slug: example-web\n`);
    return assert.fail(String(url));
  };
  const env = { PAYLOAD_JSON: JSON.stringify({ ...refresh, project_slug: 'someone-elses' }), INFISICAL_DOMAIN: 'https://infisical.example', INFISICAL_CLIENT_ID: 'i', INFISICAL_CLIENT_SECRET: 's' };
  for (const choice of [stagingChoice(mainSha), stagingChoice(sha, 42)]) {
    const { code, errors } = await cli(t, 'prepare', { ...env, STAGING_CHOICE: choice }, respond);
    assert.equal(code, 1);
    assert.match(errors.join('\n'), /project_slug: someone-elses is not written in any workflow file on main/);
  }
  assert.deepEqual([...new Set(hosts)], ['api.github.com']);
});

test('CLI reports a refresh under its own status, on the commit it chose', async t => {
  const env = { PAYLOAD_JSON: JSON.stringify(refresh), STAGING_CHOICE: stagingChoice(mainSha), STATUS_STATE: 'success', DEPLOY_STATE: 'kept', STATUS_URL: 'https://ci.lascade.com/?repo=actions&run=1&attempt=1' };
  const respond = url => url.pathname.endsWith('/commits/main') ? { sha: mainSha } : {};
  const { bodies } = await cli(t, 'status', env, respond);
  assert.equal(bodies.length, 1);
  assert.equal(bodies[0][0], `/repos/${repo}/statuses/${mainSha}`);
  assert.equal(bodies[0][1].context, 'vinext/shared-staging');
  assert.match(bodies[0][1].description, /keeps showing/);
  assert.equal(bodies[0][1].target_url, env.STATUS_URL);
  // A pull request that takes over is told on its own commit, with the address.
  const next = await cli(t, 'status', { ...env, STAGING_CHOICE: stagingChoice(sha, 42), DEPLOY_STATE: 'deployed', STAGING_URL: 'https://staging.www.example.com' }, respond);
  assert.deepEqual(next.bodies.map(([path]) => path), [sha, mainSha].map(commit => `/repos/${repo}/statuses/${commit}`));
  for (const [, body] of next.bodies) assert.deepEqual([body.description, body.target_url], ['Staging shows #42', 'https://staging.www.example.com']);
  // Pending goes only where the result is sure to follow.
  const pending = await cli(t, 'status', { ...env, STAGING_CHOICE: stagingChoice(sha, 42), STATUS_STATE: 'pending', DEPLOY_STATE: '' }, respond);
  assert.deepEqual(pending.bodies.map(([path]) => path), [`/repos/${repo}/statuses/${sha}`]);
  // Before a choice was made, the failure is on main.
  const early = await cli(t, 'status', { ...env, STAGING_CHOICE: '', STATUS_STATE: 'failure', DEPLOY_STATE: '' }, respond);
  assert.deepEqual(early.bodies.map(([path, body]) => [path, body.state]), [[`/repos/${repo}/statuses/${mainSha}`, 'failure']]);
});

test('CLI verify-source refuses a pull request that would take staging to another Worker', async t => {
  const respond = config => url => url.pathname.endsWith('/pulls/42') ? pull(42) : url.pathname.endsWith('/contents/wrangler.jsonc') ? file(JSON.stringify(config)) : url.pathname.endsWith('/commits/main') ? { sha: mainSha } : assert.fail(String(url));
  const env = { PLAN_JSON: JSON.stringify(showPull()) };
  assert.equal((await cli(t, 'verify-source', env, respond(wrangler))).code, undefined);
  const refused = await cli(t, 'verify-source', env, respond({ ...wrangler, name: 'another-web' }));
  assert.equal(refused.code, 1);
  assert.match(refused.errors.join('\n'), /must use the Worker and account/);
});

const read = path => readFileSync(new URL(`../../${path}`, import.meta.url), 'utf8');

test('the step that can deploy production never takes a shared or pull request plan', () => {
  const steps = read('.github/workflows/vinext-deploy-runner.yml').split(/^ {6}- /m).filter(step => /cli\.mjs deploy\n/.test(step));
  assert.deepEqual(steps.map(step => /DEPLOY_TARGETS: (.*)\n/.exec(step)[1]), ['production,staging', 'pr,shared']);
  assert.match(steps[0], /if: .*!contains\(fromJSON\('\["pr","shared"\]'\), fromJSON\(steps\.prepare\.outputs\.plan\)\.target\)/);
});

test('a run whose staging part failed ends red, after its status and comment', () => {
  const steps = read('.github/workflows/vinext-deploy-runner.yml').split(/^ {6}- /m);
  const at = pattern => { const found = steps.findIndex(step => pattern.test(step)); assert.ok(found >= 0, String(pattern)); return found; };
  const fail = at(/^name: Fail the run if the shared staging Preview was not updated\n/);
  assert.match(steps[fail], /if: \$\{\{ steps\.deploy_pr\.outputs\.staging_state == 'failed' \}\}/);
  assert.match(steps[fail], /exit 1\n/);
  assert.ok(fail > at(/^name: Report final deployment status/) && fail > at(/^name: Report the PR Preview in its pull request comment/));
});

test('a refresh may read pull requests in every job that asks about them, and reports a failure of its first job', () => {
  const runner = read('.github/workflows/vinext-deploy-runner.yml');
  const jobs = runner.split(/^ {2}(?=[a-z-]+:\n)/m);
  for (const name of ['prepare', 'build', 'deploy']) {
    const permission = /permission-pull-requests: (.*)\n/.exec(jobs.find(job => job.startsWith(`${name}:`)))[1];
    assert.match(permission, /client_payload\.staging\)? && 'read' \|\| ''/, name);
  }
  const step = runner.split(/^ {6}- /m).find(found => found.startsWith('name: Report a shared staging preparation failure'));
  assert.match(step, /if: \$\{\{ failure\(\) && github\.event\.client_payload\.staging && !github\.event\.client_payload\.pr_number && steps\.status-token\.outcome == 'success' && steps\.choose\.outputs\.quiet != 'true' \}\}/);
  assert.match(step, /STATUS_STATE: failure\n[^]*cli\.mjs status\n/);
});

test('the trigger mentions staging in a request only when the caller asked for it', () => {
  const trigger = read('.github/workflows/vinext-deploy-trigger.yml');
  assert.match(trigger, /\n {6}staging:\n[^]*?default: false\n {8}type: boolean\n/);
  const steps = trigger.replace(/^ *#.*\n/gm, '').split(/^ {6}- name: /m).slice(1);
  const [production, preview, , manual, last] = steps;
  assert.equal(steps.length, 5);
  assert.doesNotMatch(production, /staging/);
  for (const step of [preview, manual]) assert.equal(step.match(/staging/g).length, 2, 'only inside the inputs.staging expression');
  for (const step of [preview, manual]) assert.match(step, /\$\{\{ inputs\.staging && ', "staging": true' \|\| '' \}\}\n/);
  assert.match(last, /!github\.event\.pull_request\.merged/);
  assert.match(last, /"branch": "main"/);
});
