// The commands and the workflow around a site's staging Worker.
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { prepare } from './config.mjs';
import { projectFromSource } from './source.mjs';

const repo = 'Lascade-Co/example-web';
const live = 'example-web', stage = 'example-web-staging';
const [sha, mainSha, baseSha] = ['a', 'c', 'd'].map(letter => letter.repeat(40));
const account = 'e'.repeat(32);
const base = { repo, source_run_url: `https://github.com/${repo}/actions/runs/1` };
const wrangler = { name: live, account_id: account, previews: {}, env: { staging: { name: live }, production: { name: live } } };
const pkg = { packageManager: 'pnpm@10.0.0', devDependencies: { wrangler: '4.177.0' }, scripts: { 'check:deploy': 'x', 'build:vinext': 'x' } };
const prPayload = { ...base, branch: 'feat/x', sha, pr_number: 42, pr_action: 'synchronize' };
const refresh = { ...base, branch: 'main', sha: baseSha, staging: true };
const pull = { number: 42, state: 'open', draft: false, user: { login: 'x' }, head: { sha, repo: { full_name: repo } }, base: { ref: 'main', sha: baseSha, repo: { full_name: repo } } };
const file = value => { const text = typeof value === 'string' ? value : JSON.stringify(value); return { type: 'file', encoding: 'base64', content: Buffer.from(text).toString('base64'), size: Buffer.byteLength(text) }; };
const caller = 'jobs:\n  deploy:\n    uses: Lascade-Co/actions/.github/workflows/vinext-deploy-trigger.yml@main\n';
const on = `${caller}    with:\n      staging: true\n`;

// GitHub and Cloudflare. `stageStatus` is what a GET of the staging Worker answers.
function answers({ stageStatus = 200, workflow = caller, main = wrangler, pulls = [pull], uploads = () => [] } = {}) {
  const asked = [];
  const respond = url => {
    const path = url.pathname.replace('/client/v4', '');
    asked.push(`${url.hostname}${path}`);
    if (url.hostname === 'api.cloudflare.com') {
      const [, worker, rest] = /\/workers\/(?:scripts|workers)\/([a-z0-9-]+)\/(.+)$/.exec(path) ?? assert.fail(path);
      if (worker === stage && stageStatus !== 200) return new Response('{"success":false}', { status: stageStatus });
      const mine = uploads().filter(upload => upload.worker === worker);
      const deploys = mine.filter(upload => upload.command === 'deploy').map((upload, index) => ({ id: `d${index}`, metadata: { created_on: '2026-02-01T00:00:00Z' }, annotations: upload.annotations }));
      const versions = [...deploys, { id: `${worker}-first`, metadata: { created_on: '2026-01-01T00:00:00Z' }, annotations: {} }];
      const ok = result => ({ success: true, result });
      if (rest === 'deployments') return ok({ deployments: [{ versions: [{ version_id: versions[0].id, percentage: 100 }] }] });
      if (rest === 'schedules') return ok({ schedules: [] });
      if (rest === 'versions') return ok({ items: url.searchParams.get('page') === '1' ? versions : [] });
      if (rest.startsWith('versions/')) return ok({ resources: { bindings: [] } });
      const [, name, latest] = /^previews\/([a-z0-9-]+)(\/deployments\/latest)?$/.exec(rest) ?? assert.fail(path);
      const preview = mine.findLast(upload => upload.command === 'preview' && upload.name === name);
      if (!preview) return new Response('{"success":false}', { status: 404 });
      return ok(latest ? { id: 'x', annotations: preview.annotations, env: {} } : { id: 'p', name, urls: [worker === stage ? `https://${name}.staging.example.com` : `https://${name}.example.workers.dev`] });
    }
    if (path.endsWith('/pulls/42')) return pull;
    if (path.endsWith('/pulls')) return pulls;
    if (path.endsWith('/statuses')) return [{ context: 'vinext/preview', state: 'success' }];
    if (path.endsWith('/commits/main')) return { sha: mainSha };
    if (path.endsWith('/contents/wrangler.jsonc')) return main === null ? new Response('{}', { status: 404 }) : file(main);
    if (path.endsWith('/contents/.github/workflows')) return [{ type: 'file', name: 'deploy.yml' }];
    if (path.endsWith('/contents/.github/workflows/deploy.yml')) return file(workflow);
    return assert.fail(String(url));
  };
  return { asked, respond };
}

async function cli(t, command, env, respond) {
  const root = mkdtempSync(join(tmpdir(), 'vinext-staging-cli-'));
  const before = { env: { ...process.env }, argv: process.argv[2], code: process.exitCode, fetch: globalThis.fetch };
  const lines = [];
  for (const method of ['log', 'error']) t.mock.method(console, method, line => lines.push(line));
  try {
    for (const key of Object.keys(process.env)) if (/^(?:STAGING_|GITHUB_)/.test(key)) delete process.env[key];
    Object.assign(process.env, { GITHUB_OUTPUT: join(root, 'out'), GH_TOKEN: 't', CLOUDFLARE_API_TOKEN: 'c' }, env);
    writeFileSync(join(root, 'out'), '');
    process.argv[2] = command;
    process.exitCode = undefined;
    globalThis.fetch = async url => { const value = await respond(new URL(url)); return value instanceof Response ? value : new Response(JSON.stringify(value)); };
    await import(`./cli.mjs?staging-worker=${Math.random()}`);
    return { code: process.exitCode, output: readFileSync(join(root, 'out'), 'utf8'), lines: lines.join('\n') };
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

// `cli.mjs deploy` of a pull request, with a stand-in for Wrangler that notes its calls.
async function deployPull(t, options) {
  const root = mkdtempSync(join(tmpdir(), 'vinext-staging-run-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  for (const name of ['server', 'client']) mkdirSync(join(root, 'bundle', name), { recursive: true });
  const write = (name, value) => writeFileSync(join(root, name), typeof value === 'string' ? value : JSON.stringify(value));
  write('bundle/server/index.mjs', 'export default {};');
  write('bundle/server/wrangler.json', { name: live, account_id: account, previews: {}, targetEnvironment: 'staging', main: 'index.mjs', assets: { directory: '../client', binding: 'ASSETS' }, no_bundle: true, workers_dev: true, preview_urls: true });
  write('bundle/vinext-release.json', { repo, sha, target: 'pr', worker: live });
  write('secrets.json', {});
  write('log', '');
  write('wrangler.cjs', `const { appendFileSync, readFileSync } = require('node:fs'), args = process.argv.slice(2), value = flag => args[args.indexOf(flag) + 1];
appendFileSync(${JSON.stringify(join(root, 'log'))}, JSON.stringify({ command: args[0], name: value('--name'), worker: JSON.parse(readFileSync(value('--config'), 'utf8')).name, annotations: { 'workers/tag': value('--tag'), 'workers/message': value('--message') } }) + '\\n');`);
  const uploads = () => readFileSync(join(root, 'log'), 'utf8').split('\n').filter(Boolean).map(line => JSON.parse(line));
  const plan = prepare(prPayload, projectFromSource(prPayload, { pkg, wrangler, submodule_repos: [] }, {}));
  const { respond } = answers({ ...options, uploads });
  const result = await cli(t, 'deploy', { PLAN_JSON: JSON.stringify(plan), DEPLOY_TARGETS: 'pr,shared', BUNDLE_ROOT: join(root, 'bundle'), INFISICAL_ENV_FILE: join(root, 'secrets.json'), WRANGLER_BIN: join(root, 'wrangler.cjs'), RUN_ID: '5' }, respond);
  return { ...result, uploads: uploads().map(({ command, worker }) => `${command} ${worker}`) };
}

test('CLI deploy takes the staging Worker when it can be reached, and today\'s path when not', async t => {
  const there = await deployPull(t, {});
  assert.equal(there.code, undefined, there.lines);
  assert.deepEqual(there.uploads, [`preview ${stage}`, `deploy ${stage}`]);
  assert.match(there.output, /^staging_worker=true$/m);
  assert.match(there.output, /^preview_url=https:\/\/pr-42\.staging\.example\.com$/m);
  assert.match(there.output, /^staging_url=https:\/\/staging\.example\.com$/m);
  for (const stageStatus of [403, 404]) {
    const none = await deployPull(t, { stageStatus });
    assert.equal(none.code, undefined, none.lines);
    assert.deepEqual(none.uploads, [`preview ${live}`]);
    assert.equal(none.output, 'state=deployed\npreview_name=pr-42\npreview_id=p\ndeployment_id=x\npreview_url=https://pr-42.example.workers.dev\n');
    assert.match(none.lines, /no staging Worker/);
  }
  const unknown = await deployPull(t, { stageStatus: 500 });
  assert.equal(unknown.code, 1);
  assert.deepEqual(unknown.uploads, []);
});

test('CLI builds for staging only when there is a place for it', async t => {
  const PAYLOAD_JSON = JSON.stringify(refresh);
  const choose = options => cli(t, 'choose-staging', { PAYLOAD_JSON }, answers(options).respond);
  assert.equal((await choose({})).output, `choice=42-${sha}\n`);
  assert.equal((await choose({ pulls: [] })).output, `choice=0-${mainSha}\n`);
  // Not switched, but main asks for the shared Preview: as before.
  assert.equal((await choose({ stageStatus: 403, workflow: on })).output, `choice=42-${sha}\n`);
  // Nowhere to put it: the run ends here, green and without a build.
  for (const options of [
    { stageStatus: 403 }, { stageStatus: 404 }, { stageStatus: 404, main: null },
    { main: { ...wrangler, previews: undefined } },
    { main: { ...wrangler, previews: { d1_databases: [{ binding: 'DB', migrations_dir: 'migrations' }] } } },
  ]) {
    const result = await choose(options);
    assert.equal(result.code, undefined, result.lines);
    assert.equal(result.output, 'skip=true\n', JSON.stringify(options));
  }
  assert.equal((await choose({ stageStatus: 500 })).code, 1);
});

test('CLI cleanup looks at both Workers when there are two', async t => {
  const env = { PAYLOAD_JSON: JSON.stringify({ ...prPayload, pr_action: 'closed' }), APP_SLUG: 'example-app', RUN_URL: 'https://ci.lascade.com/?repo=actions&run=1&attempt=1', WRANGLER_BIN: '/none' };
  for (const [stageStatus, workers] of [[200, [stage, live]], [404, [live]], [403, [live]]]) {
    const { asked, respond } = answers({ stageStatus });
    const closed = url => {
      const path = url.pathname;
      if (path.endsWith('/pulls/42')) return { ...pull, state: 'closed' };
      if (path.endsWith('/contents/package.json')) return file(pkg);
      if (path.includes('/git/commits/')) return { tree: { sha: baseSha } };
      if (path.includes('/git/trees/')) return { tree: [] };
      if (path.endsWith('/comments')) return [];
      return respond(url);
    };
    const result = await cli(t, 'cleanup', env, closed);
    assert.equal(result.code, undefined, result.lines);
    assert.match(result.output, /^state=absent$/m);
    assert.deepEqual(asked.filter(path => path.endsWith('/previews/pr-42')).map(path => path.split('/').at(-3)), workers, String(stageStatus));
  }
});

const read = path => readFileSync(new URL(`../../${path}`, import.meta.url), 'utf8');
const jobs = () => Object.fromEntries(read('.github/workflows/vinext-deploy-runner.yml').split('\njobs:\n')[1].split(/^ {2}(?=[a-z-]+:\n)/m).slice(1).map(job => [job.split(':')[0], job.split(/^ {6}- /m)]));

test('the build job, which runs the site\'s code, never holds the Cloudflare token', () => {
  const holding = Object.entries(jobs()).flatMap(([job, steps]) => steps.filter(step => step.includes('CLOUDFLARE_API_TOKEN')).map(step => `${job}: ${/cli\.mjs ([a-z-]+)\n/.exec(step)?.[1]}`));
  assert.deepEqual(holding, ['prepare: choose-staging', 'deploy: deploy', 'deploy: deploy', 'cleanup: cleanup']);
});

test('a refresh with nowhere to go ends before Infisical, the build and any status', () => {
  const { prepare: first, build, deploy } = jobs();
  assert.match(first[0], /staging_skip: \$\{\{ steps\.choose\.outputs\.skip \}\}\n/);
  const after = first.slice(first.findIndex(step => step.startsWith('name: Choose what')) + 1);
  for (const step of after.filter(found => /cli\.mjs/.test(found) && !/failure\(\)/.test(found))) assert.match(step, /if: \$\{\{ steps\.choose\.outputs\.skip != 'true' \}\}/, step);
  assert.match(build[0], /if: \$\{\{ [^\n]*needs\.prepare\.outputs\.staging_skip != 'true' \}\}/);
  assert.match(deploy[0], /if: \$\{\{ always\(\)[^\n]*needs\.prepare\.outputs\.staging_skip != 'true' \}\}/);
});

test('every site asks for a refresh when main moves or a pull request closes unmerged', () => {
  const step = read('.github/workflows/vinext-deploy-trigger.yml').split(/^ {6}- name: /m).at(-1);
  assert.match(step, /^Request an up-to-date staging\n/);
  assert.doesNotMatch(step, /inputs\.staging/);
  assert.match(step, /github\.event_name == 'push' && github\.ref == 'refs\/heads\/main'/);
  assert.match(step, /github\.event\.action == 'closed'[^]*!github\.event\.pull_request\.merged/);
});

test('the comment step knows whether the addresses are the staging Worker\'s', () => {
  const step = jobs().deploy.find(found => /cli\.mjs comment\n/.test(found));
  assert.match(step, /STAGING_WORKER: \$\{\{ steps\.deploy_pr\.outputs\.staging_worker \}\}\n/);
});
