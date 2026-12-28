// Where each credential may appear in the runner, read from the workflow text.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { posix } from 'node:path';

const root = new URL('../../', import.meta.url);
const read = path => readFileSync(new URL(path, root), 'utf8');
const runner = read('.github/workflows/service-deploy-runner.yml');
const parts = runner.split('\njobs:\n')[1].split(/^ {2}([a-z]+):\n/m).slice(1);
const jobs = {};
for (let i = 0; i < parts.length; i += 2) jobs[parts[i]] = parts[i + 1].split(/^ {6}- /m);
const where = pattern => Object.entries(jobs).flatMap(([job, steps]) => steps.filter(step => pattern.test(step)).map(step => [job, step]));
const index = (job, pattern) => jobs[job].findIndex(step => pattern.test(step));

test('the four jobs', () => {
  assert.deepEqual(Object.keys(jobs), ['plan', 'build', 'deploy', 'report']);
});

test('the Cloudflare token appears only in the deploy step', () => {
  const found = where(/CLOUDFLARE_API_TOKEN/);
  assert.equal(found.length, 1);
  assert.equal(found[0][0], 'deploy');
  assert.match(found[0][1], /cli\.mjs deploy\n/);
  assert.equal(runner.match(/secrets\.CLOUDFLARE_API_TOKEN/g).length, 1);
});

test('Infisical is used only in the deploy job, which runs none of the repo\'s code', () => {
  const found = where(/INFISICAL_/);
  assert.equal(found.length, 1);
  assert.equal(found[0][0], 'deploy');
  assert.match(found[0][1], /cli\.mjs secrets\n/);
  assert.doesNotMatch(jobs.deploy.join(''), /actions\/checkout|pnpm|check:deploy/);
  assert.equal(where(/REPO_AGE_KEY/).every(([job]) => job === 'deploy'), true);
});

test('the build job installs, checks and bundles without keeping a token', () => {
  const order = [/create-github-app-token/, /actions\/checkout/, /pnpm install --frozen-lockfile/, /pnpm run check:deploy/, /cli\.mjs build/, /seal-pack/].map(pattern => index('build', pattern));
  assert.deepEqual(order, [...order].sort((a, b) => a - b));
  assert.ok(order.every(position => position >= 0));
  assert.match(jobs.build[order[1]], /persist-credentials: false/);
  assert.doesNotMatch(jobs.build.slice(order[2]).join(''), /secrets\.|_TOKEN/);
});

test('the upload step gets the runner\'s account and the adoption list', () => {
  const [[job, step]] = where(/SERVICE_ADOPT/);
  assert.equal(job, 'deploy');
  assert.match(step, /SERVICE_ADOPT: \$\{\{ vars\.SERVICE_ADOPT \}\}\n/);
  assert.match(step, /CLOUDFLARE_ACCOUNT_ID: \$\{\{ secrets\.CLOUDFLARE_ACCOUNT_ID \}\}\n/);
  assert.match(step, /cli\.mjs deploy\n/);
});

test('deploys queue and are never cancelled', () => {
  assert.match(jobs.deploy[0], /group: service-deploy\n\s+queue: max\n\s+cancel-in-progress: false/);
});

test('every job downloads every file the commands import', () => {
  const needed = new Set();
  const visit = path => {
    if (needed.has(path)) return;
    needed.add(path);
    for (const [, specifier] of read(path).matchAll(/^import [^;]*?from '(\.[^']+)';/gm)) visit(posix.join(posix.dirname(path), specifier));
  };
  visit('scripts/service-deploy/cli.mjs');
  const lists = runner.match(/for file in [^;]+;/g);
  assert.equal(lists.length, 4);
  for (const list of lists) {
    const files = [...list.matchAll(/(scripts\/[a-z-]+)\/\{([^}]+)\}\.mjs/g)].flatMap(([, folder, names]) => names.split(',').map(name => `${folder}/${name}.mjs`));
    assert.deepEqual([...needed].filter(path => !files.includes(path)), []);
  }
});

test('the trigger sends only fields the runner accepts, from main', () => {
  for (const path of ['.github/workflows/service-deploy-trigger.yml', 'triggers/service-deploy.yml']) assert.match(read(path), /service-deploy/);
  const trigger = read('.github/workflows/service-deploy-trigger.yml');
  const sent = [...trigger.split('client-payload')[1].matchAll(/"([a-z_]+)":/g)].map(match => match[1]);
  assert.deepEqual(sent, ['repo', 'sha', 'source_run_url', 'project_slug']);
  assert.match(trigger, /refs\/heads\/main/);
});
