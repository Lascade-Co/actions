import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const settings = input => spawnSync(process.execPath, [fileURLToPath(new URL('./settings.mjs', import.meta.url))], { input, encoding: 'utf8' });

function refused(run, message) {
  assert.equal(run.status, 1, run.stdout);
  assert.match(run.stderr, message);
  assert.equal(run.stdout, '');
}

test('prints the settings as they are and logs only their names', () => {
  const run = settings('# Placeholders\nNEXT_PUBLIC_API_URL=https://api.example.com/?a=b\n\n  NEXT_PUBLIC_APP_NAME=Example Site\r\n');
  assert.equal(run.status, 0, run.stderr);
  assert.equal(run.stdout, 'NEXT_PUBLIC_API_URL=https://api.example.com/?a=b\nNEXT_PUBLIC_APP_NAME=Example Site\n');
  assert.equal(run.stderr, 'Placeholder settings: NEXT_PUBLIC_API_URL, NEXT_PUBLIC_APP_NAME\n');
});

test('a value cannot start a multi-line setting', () => {
  assert.equal(settings('A=<<END\nB=x').stdout, 'A=<<END\nB=x\n');
  refused(settings('A<<END\nPATH=x\nEND'), /line 1/);
});

test('refuses names that would change the runner', () => {
  for (const name of ['PATH', 'HOME', 'CI', 'BASH_ENV', 'NODE_OPTIONS', 'NPM_CONFIG_REGISTRY', 'PNPM_HOME', 'GITHUB_TOKEN', 'GH_TOKEN', 'ACTIONS_X', 'RUNNER_TEMP', 'CLOUDFLARE_API_TOKEN', 'WRANGLER_X', 'INFISICAL_X']) {
    refused(settings(`${name}=x`), /reserved for the runner/);
  }
});

test('refuses malformed, repeated and missing settings without showing a value', () => {
  for (const text of ['A=1\nsecret-value', 'lower=secret-value', 'A B=secret-value', '=secret-value']) {
    const run = settings(text);
    refused(run, /expected NAME=value/);
    assert.doesNotMatch(run.stderr, /secret-value/);
  }
  refused(settings('A='), /line 1/);
  refused(settings('A=1\nA=2'), /A is set twice/);
  refused(settings(' \n# only a comment\n'), /are empty/);
});
