// The switches of the shared checks workflow and the limits of its helper job, read from its text.
import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { existsSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { sandbox } from './repo.test-helpers.mjs';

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

const helperSteps = helperJob.split(/^ {6}(?=- |#)/m).slice(1).filter(text => text.startsWith('- '));
const keys = (text, indent) => [...text.matchAll(new RegExp(`^ {${indent}}([\\w-]+):`, 'gm'))].map(match => match[1]);
const block = (text, name) => new RegExp(`^ {8}${name}:(?: \\|)?\\n((?: {10}.*\\n|\\n)+)`, 'm').exec(`${text}\n`)?.[1].replace(/^ {10}/gm, '').trimEnd().split('\n') ?? [];
const script = text => block(text, 'run').join('\n') || (/^ {8}run: (.*)$/m.exec(text)?.[1] ?? '');
const bash = (name, options) => spawnSync('bash', ['-e', '-c', script(named(name))], { encoding: 'utf8', ...options });

test('the helper job has exactly these steps, and no settings of its own beside them', () => {
  assert.deepEqual(helperSteps.map(text => [/^- name: (.*)$/m.exec(text)?.[1], /^ {8}uses: (.*)$/m.exec(text)?.[1] ?? 'run']), [
    ['Require a private caller', 'run'],
    ['Require the helper key', 'run'],
    ['Check out the calling repository', 'actions/checkout@v7'],
    ['Download the helper check at this workflow\'s commit', 'run'],
    ['Find the pinned helper commit', 'run'],
    ['Fetch the helper at that commit', 'actions/checkout@v7'],
    ['Pack the helper without its git data', 'run'],
    ['Hand the helper to the checks', 'actions/upload-artifact@v7'],
  ]);
  assert.deepEqual(keys(helperJob, 4), ['if', 'runs-on', 'timeout-minutes', 'concurrency', 'outputs', 'steps']);
  for (const text of helperSteps) assert.doesNotMatch(text, /^ {8}(?:if|continue-on-error|shell):/m);
});

test('the helper job runs nothing from the site or the helper', () => {
  assert.equal(script(named('Find the pinned helper commit')), 'node "$RUNNER_TEMP/helper.mjs" "$HELPER" >> "$GITHUB_OUTPUT"');
  assert.match(script(named('Download the helper check at this workflow\'s commit')), /"https:\/\/raw\.githubusercontent\.com\/Lascade-Co\/actions\/\$\{CONTROL_SHA:\?\}\/scripts\/shared-base\/helper\.mjs"\n/);
  for (const text of helperSteps.filter(text => !text.includes('- name: Find the pinned'))) {
    assert.doesNotMatch(script(text).replace(/echo "[^"]*"/g, ''), /\b(?:site|node|npm|npx|pnpm|yarn|bash|sh|eval|source)\b/);
    assert.doesNotMatch(text, /working-directory:/);
  }
});

test('the checkouts and the artifact have exactly these settings', () => {
  const settings = name => block(helperSteps.find(text => text.startsWith(`- name: ${name}\n`)), 'with');
  assert.deepEqual(settings('Check out the calling repository'), ['path: site', 'persist-credentials: false']);
  assert.deepEqual(settings('Fetch the helper at that commit'), [
    'repository: Lascade-Co/${{ inputs.helper }}',
    'ref: ${{ steps.pin.outputs.sha }}',
    'path: helper',
    'ssh-key: ${{ secrets.helper_key }}',
    'persist-credentials: false',
  ]);
  assert.deepEqual(settings('Hand the helper to the checks'), [
    'name: ${{ steps.pack.outputs.artifact }}',
    'path: ${{ runner.temp }}/helper.tar',
    'if-no-files-found: error',
    'retention-days: 1',
  ]);
  assert.match(checksJob, /uses: actions\/checkout@v7\n {8}with:\n {10}fetch-depth: 0\n {10}persist-credentials: false\n/);
});

test('every step of the helper job has exactly this env', () => {
  assert.deepEqual(helperSteps.map(text => [/^- name: (.*)$/m.exec(text)?.[1], block(text, 'env')]), [
    ['Require a private caller', ['PRIVATE: ${{ github.event.repository.private }}']],
    ['Require the helper key', ['HAS_KEY: ${{ secrets.helper_key != \'\' }}']],
    ['Check out the calling repository', []],
    ['Download the helper check at this workflow\'s commit', ['CONTROL_SHA: ${{ job.workflow_sha }}']],
    ['Find the pinned helper commit', ['HELPER: ${{ inputs.helper }}']],
    ['Fetch the helper at that commit', []],
    ['Pack the helper without its git data', ['SHA: ${{ steps.pin.outputs.sha }}', 'ARTIFACT: web-checks-helper-${{ inputs.folder }}-${{ github.run_attempt }}']],
    ['Hand the helper to the checks', []],
  ]);
  // `block` reads one env in block form; nothing may hide in another.
  for (const text of helperSteps) assert.equal((text.match(/^ *env:/gm) ?? []).length, block(text, 'env').length ? 1 : 0);
});

test('the key is optional and appears in two places only, and the token can only read', () => {
  assert.match(inputs, /^ {6}helper_key:\n(?: {8}.*\n)*? {8}required: false\n/m);
  assert.deepEqual(workflow.split('\n').filter(line => /\bsecrets\b/.test(line) && !/^\s*(?:#|echo "::error::)/.test(line)).map(line => line.trim()), [
    'secrets:',
    'HAS_KEY: ${{ secrets.helper_key != \'\' }}',
    'ssh-key: ${{ secrets.helper_key }}',
  ]);
  assert.deepEqual(keys(workflow, 0), ['name', 'on', 'permissions', 'jobs']);
  assert.deepEqual(keys(workflow.split('\njobs:\n')[1], 2), ['helper', 'checks']);
  assert.deepEqual(keys(checksJob, 4), ['needs', 'if', 'runs-on', 'timeout-minutes', 'concurrency', 'steps']);
  assert.match(workflow, /\npermissions:\n {2}contents: read\n\njobs:\n/);
  assert.equal(workflow.match(/permissions:/g).length, 1);
});

test('only a private caller with a key gets past the first two steps', () => {
  for (const [value, status] of [['true', 0], ['false', 1], ['', 1]]) {
    assert.equal(bash('Require a private caller', { env: { ...process.env, PRIVATE: value } }).status, status, value);
    assert.equal(bash('Require the helper key', { env: { ...process.env, HAS_KEY: value } }).status, status, value);
  }
});

test('the pack script takes the pinned commit only, and leaves the git data out', (t) => {
  const box = sandbox(t);
  const helper = box.repo('helper');
  const sha = helper.commit({ 'src/index.ts': 'x', '.gitignore': 'y', 'src/.git-notes': 'z' });
  const cwd = dirname(helper.dir);
  const pack = (pinned = sha) => {
    rmSync(join(cwd, 'helper.tar'), { force: true });
    writeFileSync(join(cwd, 'output'), '');
    const run = bash('Pack the helper without its git data', { cwd, env: { ...process.env, RUNNER_TEMP: cwd, GITHUB_OUTPUT: join(cwd, 'output'), SHA: pinned, ARTIFACT: 'example' } });
    return { ...run, packed: existsSync(join(cwd, 'helper.tar')), output: readFileSync(join(cwd, 'output'), 'utf8') };
  };

  const good = pack();
  assert.equal(good.status, 0, good.stderr);
  assert.equal(good.output, 'artifact=example\n');
  const files = execFileSync('tar', ['-tf', join(cwd, 'helper.tar')], { encoding: 'utf8' }).trim().split('\n').filter(name => !name.endsWith('/'));
  assert.deepEqual(files.sort(), ['./.gitignore', './src/.git-notes', './src/index.ts']);

  for (const other of ['0'.repeat(40), '']) {
    const run = pack(other);
    assert.notEqual(run.status, 0);
    assert.deepEqual([run.packed, run.output], [false, '']);
  }

  const nested = pack(helper.commit({ '.gitmodules': '' }));
  assert.equal(nested.status, 1);
  assert.match(nested.stdout, /submodules of its own/);
  assert.deepEqual([nested.packed, nested.output], [false, '']);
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
