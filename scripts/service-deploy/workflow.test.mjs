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

test('the five jobs', () => {
  assert.deepEqual(Object.keys(jobs), ['plan', 'source', 'build', 'deploy', 'report']);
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
  assert.deepEqual(where(/secrets\.REPO_AGE_KEY/).map(([job]) => job), ['source', 'deploy']);
});

test('the build job gets the source for a key it made, then deletes the key before the repo\'s code runs', () => {
  const order = [/age-keygen -o/, /seal-pack "service-key-/, /actions\/upload-artifact/, /handover\.mjs wait "service-source-/, /pnpm install --frozen-lockfile/, /pnpm run check:deploy/, /cli\.mjs build/, /seal-pack --include-hidden "service-bundle-|seal-pack --include-hidden "\$BUNDLE/]
    .map(pattern => index('build', pattern));
  assert.ok(order.every(position => position >= 0), String(order));
  assert.deepEqual(order, [...order].sort((a, b) => a - b));
  const receive = jobs.build[order[3]];
  assert.match(receive, /seal-unpack[^]*rm -rf "\$RUNNER_TEMP\/handover"\n/);
});

test('the job that runs the repo\'s code holds no key of any kind that outlives it', () => {
  const build = jobs.build.join('');
  assert.doesNotMatch(build, /secrets\.|environment:|actions\/checkout|create-github-app-token|actions\/download-artifact/);
  assert.match(build, /permissions:\n {6}contents: read\n {6}actions: read\n/);
});

test('the job with the CI key checks the source out, seals it to the run\'s key and runs none of it', () => {
  const source = jobs.source.join('');
  assert.match(source, /create-github-app-token[^]*actions\/checkout[^]*persist-credentials: false[^]*handover\.mjs wait "service-key-[^]*seal-pack --recipient "\$RUNNER_TEMP\/handover\/public\/recipient\.pub" --include-hidden "service-source-/);
  assert.doesNotMatch(source, /pnpm|npm |node app|working-directory: app/);
  assert.equal(where(/persist-credentials: false/)[0][0], 'source');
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
  assert.equal(lists.length, 5);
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
