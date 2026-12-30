import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import { finish, main } from './cli.mjs';
import { account, pkg, scratch } from './fixtures.test-helpers.mjs';
import { stagingConfig } from './staging.test-helpers.mjs';

const repo = 'Lascade-Co/example-service';
const head = 'e'.repeat(40);
const sha = 'a'.repeat(40);
const next = 'b'.repeat(40);
const request = (change = {}) => ({
  repo, sha, source_run_url: `https://github.com/${repo}/actions/runs/1`, staging: true, pr_number: 13, pr_action: 'synchronize', ...change,
});
const pull = (number, commit) => ({
  number, state: 'open', draft: false, user: { login: 'someone' },
  head: { sha: commit, repo: { full_name: repo } }, base: { ref: 'main', repo: { full_name: repo } },
});

function api(t, { pulls = [], preview, secrets = [], shownPull = pull(13, sha), workflows = {}, mainPin = '4.176.0', prPin = '4.176.0', prConfig = stagingConfig() } = {}) {
  const calls = [];
  const original = globalThis.fetch;
  t.after(() => { globalThis.fetch = original; });
  let shown = preview;
  globalThis.fetch = async (url, options = {}) => {
    const { pathname, search } = new URL(url);
    calls.push({ path: pathname, search, options });
    const reply = body => ({ ok: true, status: 200, json: async () => body });
    const missing = { ok: false, status: 404, json: async () => ({}) };
    const file = text => reply({ type: 'file', encoding: 'base64', size: Buffer.byteLength(text), content: Buffer.from(text).toString('base64') });
    if (pathname.endsWith('/contents/package.json')) {
      const own = pkg();
      // main's pin and the pull request's differ.
      own.devDependencies.wrangler = search === `?ref=${head}` ? mainPin : prPin;
      return file(JSON.stringify(own));
    }
    if (pathname.endsWith('/contents/wrangler.jsonc')) return file(JSON.stringify(search === `?ref=${head}` ? stagingConfig() : prConfig));
    if (pathname.endsWith('/commits/heads/main')) return reply({ sha: head });
    if (pathname.endsWith('/contents/.github/workflows')) return reply(Object.keys(workflows).map(name => ({ type: 'file', name })));
    const workflow = /\/contents\/\.github\/workflows\/(.+)$/.exec(pathname)?.[1];
    if (workflow) return file(workflows[workflow]);
    if (pathname.endsWith('/pulls')) return reply(pulls);
    if (/\/pulls\/\d+$/.test(pathname)) return reply(shownPull);
    if (pathname.includes('/statuses/')) return reply({});
    // No staging Worker here; staging-worker.test.mjs has one.
    if (pathname.endsWith('/workers/scripts/example-plugin-staging/deployments')) return missing;
    if (pathname.endsWith('/universal-auth/login')) return reply({ accessToken: 'x' });
    if (pathname.endsWith('/secrets/raw')) return reply({ secrets });
    if (pathname.endsWith('/previews/staging/deployments/latest')) return shown ? reply({ result: shown }) : missing;
    if (pathname.endsWith('/previews/staging')) {
      const found = shown ? reply({ result: { id: 'p', name: 'staging', urls: [] } }) : missing;
      // The fake Wrangler below deletes it.
      if (calls.filter(call => call.path === pathname).length > 1) return missing;
      return found;
    }
    throw new Error(`Unexpected request ${pathname}`);
  };
  return calls;
}

const env = (box, payload = request(), extra = {}) => ({ PAYLOAD_JSON: JSON.stringify(payload), GH_TOKEN: 't', GITHUB_OUTPUT: box.path('output'), ...extra });
const outputs = box => Object.fromEntries(readFileSync(box.path('output'), 'utf8').trim().split('\n').map(line => [line.slice(0, line.indexOf('=')), line.slice(line.indexOf('=') + 1)]));

test('plan reads a pull request at its own head, whatever main is', async t => {
  const box = scratch(t);
  const calls = api(t);
  await main('plan', env(box));
  assert.equal(outputs(box).wrangler_version, '4.176.0');
  assert.equal(outputs(box).superseded, undefined);
  assert.ok(calls.filter(call => call.path.includes('/contents/')).every(call => call.search === `?ref=${sha}`));
});

// Nothing is checked out for a pull request GitHub does not vouch for.
test('plan ends a pull request that may not be shown before reading any of it', async t => {
  for (const shownPull of [
    pull(13, next), { ...pull(13, sha), draft: true }, { ...pull(13, sha), state: 'closed' },
    { ...pull(13, sha), head: { sha, repo: { full_name: 'Someone/fork' } } },
    { ...pull(13, sha), base: { ref: 'dev', repo: { full_name: repo } } },
  ]) {
    const box = scratch(t);
    const calls = api(t, { shownPull });
    await main('plan', env(box));
    assert.deepEqual(outputs(box), { superseded: 'true' });
    assert.equal(calls.some(call => call.path.includes('/contents/')), false);
  }
});

// The slug picks whose secrets are sent, so it has to be one main itself names.
test('a project slug is only taken for staging or a folder when a workflow on main names it', async t => {
  const slug = { project_slug: 'example-slug' };
  const named = [
    { 'deploy.yml': 'jobs:\n  deploy:\n    with:\n      project_slug: example-slug\n' },
    { 'checks.yml': 'on: push\n', 'deploy.yaml': "      project_slug: 'example-slug'  # plugin\n" },
  ];
  for (const workflows of named) {
    const calls = api(t, { workflows });
    await main('plan', env(scratch(t), request(slug)));
    assert.ok(calls.filter(call => call.path.includes('/.github/')).every(call => call.search === `?ref=${head}`));
  }
  for (const workflows of [{}, { 'deploy.yml': '      project_slug: example-slug-two\n' }, { 'deploy.yml': '      # project_slug: example-slug\n' },
    { 'deploy.yml': '      other_project_slug: example-slug\n' }, { 'notes.md': '      project_slug: example-slug\n' }]) {
    const { pr_number, pr_action, ...push } = request(slug);
    const { staging, ...folder } = { ...push, folder: 'example-folder' };
    for (const payload of [request(slug), push, folder]) {
      const calls = api(t, { workflows });
      await assert.rejects(main('plan', env(scratch(t), payload)), /project_slug: example-slug.*workflow file on main/s);
      assert.equal(calls.some(call => call.path.endsWith('.jsonc') || call.path.endsWith('.json')), false);
    }
  }
});

test('closing needs no slug when nothing is built, and a successor gets no secrets under an unnamed one', async t => {
  const closing = request({ project_slug: 'example-slug', pr_action: 'closed' });
  const alone = scratch(t);
  const calls = api(t);
  await main('plan', env(alone, closing));
  assert.deepEqual(outputs(alone), { wrangler_version: '4.176.0' });
  assert.equal(calls.some(call => call.path.includes('/.github/')), false);

  // Another one would be built and sent that project's values.
  const followed = scratch(t);
  api(t, { pulls: [pull(14, next)] });
  await main('plan', env(followed, closing));
  assert.deepEqual(outputs(followed), { wrangler_version: '4.176.0' });

  const named = scratch(t);
  api(t, { pulls: [pull(14, next)], workflows: { 'deploy.yml': '      project_slug: example-slug\n' } });
  await main('plan', env(named, closing));
  assert.deepEqual(JSON.parse(outputs(named).next), { number: 14, sha: next });
});

test('a root request without staging takes its slug as before', async t => {
  const { pr_number, pr_action, staging, ...root } = request({ project_slug: 'example-slug' });
  const calls = api(t, { pulls: [] });
  await assert.rejects(main('plan', env(scratch(t), root)));
  assert.equal(calls.some(call => call.path.includes('/.github/')), false);
});

test('when a pull request closes, plan picks the next one to build', async t => {
  const box = scratch(t);
  const calls = api(t, { pulls: [pull(14, next)] });
  await main('plan', env(box, request({ pr_action: 'closed' })));
  assert.deepEqual(JSON.parse(outputs(box).next), { number: 14, sha: next });
  assert.equal(outputs(box).checkout, next);
  assert.ok(calls.filter(call => call.path.includes('/contents/')).every(call => call.search === `?ref=${next}`));

  const none = scratch(t);
  api(t);
  await main('plan', env(none, request({ pr_action: 'closed' })));
  assert.deepEqual(outputs(none), { wrangler_version: '4.176.0' });
});

// The Wrangler that runs beside the Cloudflare token is main's choice.
test('a pull request is uploaded with the Wrangler main pins', async t => {
  for (const [mainPin, installed] of [['4.180.0', '4.180.0'], ['4.149.0', '4.176.0'], ['^4.200.0', '4.176.0'], [undefined, '4.176.0']]) {
    for (const change of [{}, { pr_action: 'closed' }]) {
      const box = scratch(t);
      api(t, { mainPin, prPin: '4.999.0' });
      await main('version', env(box, request(change), change.pr_action ? { NEXT_PR: JSON.stringify({ number: 14, sha: next }) } : {}));
      assert.equal(outputs(box).wrangler_version, installed, `${mainPin} ${JSON.stringify(change)}`);
    }
  }
});

test('the next pull request builds as itself', async t => {
  const box = scratch(t);
  api(t);
  await main('version', env(box, request({ pr_action: 'closed' }), { NEXT_PR: JSON.stringify({ number: 14, sha: next }) }));
  assert.equal(outputs(box).wrangler_version, '4.176.0');
});

test('a pull request takes Infisical staging, a push takes prod', async t => {
  const box = scratch(t);
  const infisical = { INFISICAL_DOMAIN: 'https://infisical.example.com', INFISICAL_CLIENT_ID: 'i', INFISICAL_CLIENT_SECRET: 's' };
  const { pr_number, pr_action, ...push } = request();
  for (const [payload, environment] of [[request(), 'staging'], [request({ pr_action: 'closed' }), 'staging'], [push, 'prod']]) {
    const calls = api(t);
    await main('secrets', env(box, { ...payload, project_slug: 'example-slug' }, { ...infisical, SECRETS_FILE: box.path('s.json') }));
    assert.match(calls.at(-1).search, new RegExp(`environment=${environment}&`));
  }
});

test('closing with nothing to show next deletes the Preview that shows it', async t => {
  const box = scratch(t);
  box.write('wrangler.js', `require('node:fs').writeFileSync(${JSON.stringify(box.path('ran'))}, JSON.stringify(process.argv.slice(2)));`);
  const calls = api(t, { shownPull: { state: 'closed' }, preview: { id: 'd', annotations: { 'workers/message': `${repo}#13@${sha}`, 'workers/tag': 'run-1-x' }, env: {} } });
  await main('deploy', env(box, request({ pr_action: 'closed' }), {
    CLOUDFLARE_API_TOKEN: 't', CLOUDFLARE_ACCOUNT_ID: account, WRANGLER_BIN: box.path('wrangler.js'), RUN_ID: '7', BUILD_RESULT: 'skipped', PATH: process.env.PATH,
  }));
  assert.deepEqual(JSON.parse(readFileSync(box.path('ran'), 'utf8')).slice(0, 4), ['preview', 'delete', '--name', 'staging']);
  assert.equal(outputs(box).state, 'deleted');
  // The Worker's name comes from main, never from the pull request.
  assert.ok(calls.filter(call => call.path.includes('/contents/')).every(call => call.search === `?ref=${head}`));
});

test('main alone says whose staging a close may change, also when another pull request follows', async t => {
  const box = scratch(t);
  box.write('wrangler.js', '');
  const calls = api(t, { shownPull: { state: 'closed' }, prConfig: { ...stagingConfig(), name: 'example-elsewhere', account_id: '1'.repeat(32) } });
  await assert.rejects(main('deploy', env(box, request({ pr_action: 'closed' }), {
    CLOUDFLARE_API_TOKEN: 't', CLOUDFLARE_ACCOUNT_ID: account, WRANGLER_BIN: box.path('wrangler.js'), RUN_ID: '7', BUILD_RESULT: 'success', NEXT_PR: JSON.stringify({ number: 14, sha: next }), PATH: process.env.PATH,
  })));
  const asked = calls.filter(call => call.path.includes('/workers/'));
  assert.ok(asked.length > 0);
  assert.ok(asked.every(call => call.path.includes(`/accounts/${account}/`) && !call.path.includes('example-elsewhere')), asked.map(call => call.path).join());
});

test('a run whose staging part failed tells the address and ends red', async t => {
  const lines = [];
  t.mock.method(console, 'log', line => lines.push(line));
  const box = scratch(t);
  await assert.rejects(finish({ state: 'failed', shown: '', url: '', preview: 'https://pr-13.staging.plugin.example.com' }, env(box), 13), /staging was not updated/);
  assert.equal(outputs(box).preview, 'https://pr-13.staging.plugin.example.com');
  assert.match(lines.join('\n'), /#13 is at https:\/\/pr-13/);
  await finish({ state: 'previewed', shown: 14, preview: 'x' }, env(box), 13);
});

test('a staging status says which pull request is shown, at its address', async t => {
  const cases = [
    [{ STATUS_STATE: 'success', DEPLOY_STATE: 'deployed', STAGING_URL: 'https://staging.plugin.example.com' }, 'This pull request is on staging', 'https://staging.plugin.example.com'],
    [{ STATUS_STATE: 'success', DEPLOY_STATE: 'superseded', DEPLOY_SHOWN: '14' }, 'Superseded: staging shows #14', 'https://example.com/run'],
    [{ STATUS_STATE: 'failure' }, 'Staging deploy: failure', 'https://example.com/run'],
  ];
  for (const [extra, description, target_url] of cases) {
    const calls = api(t);
    await main('status', env(scratch(t), request(), { STATUS_URL: 'https://example.com/run', STAGING_URL: '', DEPLOY_SHOWN: '', ...extra }));
    assert.equal(calls[0].path, `/repos/${repo}/statuses/${sha}`);
    assert.deepEqual(JSON.parse(calls[0].options.body), { state: extra.STATUS_STATE, context: 'service-deploy/staging', target_url, description });
  }
});

test('with a staging Worker, the status tells the pull request\'s own address too', async t => {
  const urls = { STAGING_URL: '', PREVIEW_URL: 'https://pr-13.staging.plugin.example.com', DEPLOY_SHOWN: '' };
  for (const [extra, staging] of [
    [{ STATUS_STATE: 'success', DEPLOY_STATE: 'deployed', STAGING_URL: 'https://staging.plugin.example.com', DEPLOY_SHOWN: '13' }, ['success', 'This pull request is on staging', 'https://staging.plugin.example.com']],
    [{ STATUS_STATE: 'success', DEPLOY_STATE: 'previewed', DEPLOY_SHOWN: '14' }, ['success', 'Only at its own address: staging shows #14', 'https://example.com/run']],
    [{ STATUS_STATE: 'success', DEPLOY_STATE: 'previewed' }, ['success', 'Only at its own address', 'https://example.com/run']],
    [{ STATUS_STATE: 'failure', DEPLOY_STATE: 'failed' }, ['failure', 'Staging deploy: failure', 'https://example.com/run']],
  ]) {
    const calls = api(t);
    await main('status', env(scratch(t), request({ folder: 'deploy/x' }), { STATUS_URL: 'https://example.com/run', ...urls, ...extra }));
    assert.deepEqual(calls.map(call => { const { state, context, description, target_url } = JSON.parse(call.options.body); return [context, state, description, target_url]; }), [
      ['service-deploy/staging/deploy/x', ...staging],
      ['service-deploy/preview/deploy/x', 'success', 'This pull request has its own address', 'https://pr-13.staging.plugin.example.com'],
    ]);
  }
});

test('the workflow carries that address from the deploy job to the report', () => {
  assert.match(job('deploy'), /\n {6}preview: \$\{\{ steps\.deploy\.outputs\.preview \}\}\n/);
  assert.match(job('report'), /\n {10}PREVIEW_URL: \$\{\{ needs\.deploy\.outputs\.preview \}\}\n/);
});

test('the pull request that takes a closed one\'s place gets the status', async t => {
  const calls = api(t);
  await main('status', env(scratch(t), request({ pr_action: 'closed' }), { STATUS_STATE: 'success', DEPLOY_STATE: 'deployed', STATUS_URL: 'https://example.com/run', NEXT_PR: JSON.stringify({ number: 14, sha: next }) }));
  assert.equal(calls[0].path, `/repos/${repo}/statuses/${next}`);
});

// ---- workflows

const read = path => readFileSync(new URL(`../../${path}`, import.meta.url), 'utf8');
const runner = read('.github/workflows/service-deploy-runner.yml');
const job = name => runner.split(`\n  ${name}:\n`)[1].split(/\n {2}[a-z]+:\n/)[0];
const trigger = read('.github/workflows/service-deploy-trigger.yml');

test('a failed build\'s bundle name is the one the deploy job asks for on a re-run', () => {
  assert.match(job('build'), /bundle: \$\{\{ steps\.bundle\.outputs\.name \}\}/);
  assert.match(job('deploy'), /name: \$\{\{ needs\.build\.outputs\.bundle \}\}/);
  assert.match(job('source'), /if: needs\.plan\.outputs\.superseded != 'true' && \(github\.event\.client_payload\.pr_action != 'closed' \|\| needs\.plan\.outputs\.next != ''\)\n/);
  assert.match(job('source'), /ref: \$\{\{ needs\.plan\.outputs\.checkout \|\| github\.event\.client_payload\.sha \}\}/);
  // The waits for the other job's runner fit inside each job's own limit.
  assert.match(job('source'), /timeout-minutes: 50\n/);
  assert.match(job('build'), /timeout-minutes: 60\n/);
});

test('a closed pull request with no successor goes straight to the deploy job', () => {
  assert.match(job('build'), /if: needs\.plan\.outputs\.superseded != 'true' && \(github\.event\.client_payload\.pr_action != 'closed' \|\| needs\.plan\.outputs\.next != ''\)\n/);
  assert.match(job('deploy'), /needs\.build\.result == 'success' \|\| github\.event\.client_payload\.pr_action == 'closed'/);
  assert.match(job('deploy'), /RUN_ID: \$\{\{ github\.run_id \}\}/);
  assert.match(job('deploy'), /BUILD_RESULT: \$\{\{ needs\.build\.result \}\}/);
  assert.match(job('report'), /if: github\.event\.client_payload\.pr_action != 'closed' \|\| needs\.deploy\.outputs\.state == 'deployed'\n/);
  assert.match(job('report'), /NEXT_PR: \$\{\{ needs\.plan\.outputs\.next \}\}/);
  assert.match(job('deploy'), /permission-pull-requests: \$\{\{ github\.event\.client_payload\.pr_number && 'read' \|\| '' \}\}/);
});

// Runs the trigger's own script, as the runner will receive it.
function payloadFor(t, values) {
  const script = trigger.split('id: request\n')[1].split('        run: |\n')[1].split('\n      - ')[0].replace(/^ {10}/gm, '');
  const output = scratch(t).path('output');
  const box = { GITHUB_OUTPUT: output, REPO: repo, SHA: sha, RUN_URL: `https://github.com/${repo}/actions/runs/1`, PROJECT_SLUG: '', FOLDER: '', WATCH: '', PR: '', PR_ACTION: '', PATH: process.env.PATH };
  execFileSync('bash', ['-c', script], { env: { ...box, ...values } });
  return JSON.parse(readFileSync(output, 'utf8').replace(/^payload=/, ''));
}

test('the staging request names a pull request only when there is one', { skip: !existsSync('/usr/bin/jq') && !existsSync('/opt/homebrew/bin/jq') }, t => {
  const base = { repo, sha, source_run_url: `https://github.com/${repo}/actions/runs/1`, staging: true };
  assert.deepEqual(payloadFor(t, {}), base);
  assert.deepEqual(payloadFor(t, { PR: '12', PR_ACTION: 'closed', FOLDER: 'deploy/x', WATCH: 'api\nweb', PROJECT_SLUG: 'example-slug' }),
    { ...base, project_slug: 'example-slug', folder: 'deploy/x', watch: 'api\nweb', pr_number: 12, pr_action: 'closed' });
});

test('only same-repository pull requests into main reach the staging request', () => {
  const condition = trigger.split('\n  staging:\n')[1].split('\n    runs-on')[0];
  for (const part of ["inputs.staging", "github.event.pull_request.head.repo.full_name == github.repository", "github.event.pull_request.base.ref == 'main'",
    "github.actor != 'dependabot[bot]'", "!github.event.pull_request.draft || github.event.action == 'closed'", "github.ref == 'refs/heads/main'"]) {
    assert.ok(condition.includes(part), part);
  }
  assert.match(trigger, /SHA: \$\{\{ github\.event\.pull_request\.head\.sha \|\| github\.sha \}\}/);
  assert.match(trigger.split('\n  dispatch:\n')[1], /if: >-\n {6}!inputs\.staging &&/);
});
