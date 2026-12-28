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
