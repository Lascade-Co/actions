// The switches of the shared checks workflow, read from its text.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const workflow = readFileSync(new URL('../../.github/workflows/web-checks.yml', import.meta.url), 'utf8');
const [inputs, steps] = [workflow.split('\npermissions:')[0], workflow.split(/^ {6}(?=- |#)/m)];
const input = name => new RegExp(`^ {6}${name}:\\n(?: {8}.*\\n)+`, 'm').exec(`${inputs}\n`)?.[0] ?? '';
const step = run => steps.find(text => text.includes(`run: ${run}\n`)) ?? '';

test('the defaults keep a web repo\'s checks: build and crawl, no check:deploy', () => {
  for (const [name, value] of [['build', 'true'], ['crawl', 'true'], ['check_deploy', 'false']]) {
    assert.match(input(name), /type: boolean\n/, name);
    assert.match(input(name), new RegExp(`default: ${value}\\n`), name);
  }
});

test('each script runs only when its switch is on, and the crawl needs the build', () => {
  assert.match(step('pnpm run check:deploy'), /if: inputs\.check_deploy\n/);
  assert.match(step('pnpm run build:vinext'), /if: inputs\.build\n/);
  assert.match(step('pnpm run check:site'), /if: inputs\.build && inputs\.crawl\n/);
});

test('check:deploy runs after the install and before the build', () => {
  const order = ['pnpm install --frozen-lockfile', 'pnpm run check:deploy', 'pnpm run build:vinext', 'pnpm run check:site'].map(run => workflow.indexOf(`run: ${run}\n`));
  assert.ok(order.every(position => position > 0));
  assert.deepEqual(order, [...order].sort((a, b) => a - b));
});

const [helperJob, checksJob] = workflow.split('\njobs:\n')[1].split(/^(?= {2}checks:\n)/m);
const named = name => steps.find(text => text.startsWith(`- name: ${name}\n`)) ?? '';

test('the helper key is optional, and the job that runs the site\'s code never gets it', () => {
  assert.match(inputs, /^ {6}helper_key:\n(?: {8}.*\n)*? {8}required: false\n/m);
  assert.doesNotMatch(checksJob, /secrets|ssh-key/);
  assert.equal(helperJob.match(/\$\{\{ secrets\.helper_key \}\}/g).length, 1);
  assert.match(named('Fetch the helper at that commit'), /ssh-key: \$\{\{ secrets\.helper_key \}\}\n {10}persist-credentials: false\n/);
});

test('the helper job runs nothing from the site or the helper', () => {
  assert.doesNotMatch(helperJob, /pnpm|npm |setup-node|submodules:/);
  const uses = [...helperJob.matchAll(/uses: (\S+)/g)].map(match => match[1]);
  assert.deepEqual(uses, ['actions/checkout@v7', 'actions/checkout@v7', 'actions/upload-artifact@v7']);
  assert.deepEqual([...helperJob.matchAll(/node (\S+)/g)].map(match => match[1]), ['"$RUNNER_TEMP/helper.mjs"']);
});

test('the helper is fetched only after its name, path and commit are checked', () => {
  const order = ['Require the helper key', 'Find the pinned helper commit', 'Fetch the helper at that commit', 'Pack the helper without its git data', 'Hand the helper to the checks'].map(name => helperJob.indexOf(`- name: ${name}\n`));
  assert.ok(order.every(position => position > 0));
  assert.deepEqual(order, [...order].sort((a, b) => a - b));
  assert.match(named('Fetch the helper at that commit'), /ref: \$\{\{ steps\.pin\.outputs\.sha \}\}\n/);
});

test('without a helper or settings, the checks run as before', () => {
  assert.match(helperJob, /if: inputs\.helper != ''\n/);
  for (const name of ['helper', 'build_env']) assert.match(input(name), /required: false\n {8}default: ''\n/, name);
  for (const name of ['Download the helper', 'Put the helper in place']) assert.match(named(name), /if: inputs\.helper != ''\n/, name);
  assert.match(named('Set the placeholder settings'), /if: inputs\.build_env != ''\n/);
  // A plain `needs` would skip the checks along with a skipped helper job.
  assert.match(checksJob, /needs: helper\n(?: {4}#.*\n)* {4}if: \$\{\{ !cancelled\(\) \}\}\n/);
});

test('a missing helper, for any reason, fails the checks before anything else', () => {
  assert.match(checksJob, /steps:\n {6}- name: Stop without the helper\n {8}if: inputs\.helper != '' && needs\.helper\.result != 'success'\n(?: {8,}.*\n)*? {10}exit 1\n/);
});

test('the helper and the settings are in place before the scripts that need them', () => {
  const order = ['name: Put the helper in place', 'run: pnpm install --frozen-lockfile', 'name: Set the placeholder settings', 'run: pnpm run check:deploy'].map(text => checksJob.indexOf(`${text}\n`));
  assert.ok(order.every(position => position > 0));
  assert.deepEqual(order, [...order].sort((a, b) => a - b));
});

test('no input or output is pasted into a shell script', () => {
  for (const text of steps) assert.doesNotMatch(/ {8}run: [^]*/.exec(text)?.[0] ?? '', /\$\{\{/);
});
