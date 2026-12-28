import test from 'node:test';
import assert from 'node:assert/strict';
import { execSync } from 'node:child_process';
import { chmodSync, rmSync, symlinkSync } from 'node:fs';
import { join } from 'node:path';
import { sandbox } from './repo.test-helpers.mjs';

const WEB = ['web-base', 'Web-Base-Version'];
const SERVICE = ['service-base', 'Service-Base-Version'];

function ok(result) {
  assert.equal(result.status, 0, result.stderr);
}

function fails(result, ...patterns) {
  assert.equal(result.status, 1, result.stdout);
  for (const pattern of patterns) assert.match(result.stderr, pattern);
}

function newBase(box, folder = 'web-base', trailer = 'Web-Base-Version') {
  const base = box.repo(folder);
  base.commit({ [`${folder}/VERSION`]: '1\n', [`${folder}/a.txt`]: 'one\n', [`${folder}/b.txt`]: 'bee\n' });
  ok(base.script('release.mjs', folder, trailer));
  return base;
}

function publish(base, folder, trailer, version) {
  base.commit({ [`${folder}/VERSION`]: `${version}\n`, [`${folder}/a.txt`]: `release ${version}\n` });
  ok(base.script('release.mjs', folder, trailer));
}

function merge(site, base, ...args) {
  site.git('fetch', '-q', base.dir, 'release');
  site.git('merge', '-q', '--no-edit', ...args, 'FETCH_HEAD');
}

function joined(t) {
  const box = sandbox(t);
  const base = newBase(box);
  const site = box.repo('example-app');
  site.commit({ 'package.json': '{}\n' });
  merge(site, base, '--allow-unrelated-histories');
  return { box, base, site };
}

test('passes after a join and after an update', (t) => {
  const { base, site } = joined(t);
  ok(site.script('check.mjs', ...WEB));
  publish(base, 'web-base', 'Web-Base-Version', 2);
  merge(site, base);
  ok(site.script('check.mjs', ...WEB));
});

test('passes on a pull request merge commit', (t) => {
  const { base, site } = joined(t);
  publish(base, 'web-base', 'Web-Base-Version', 2);
  site.git('checkout', '-q', '-b', 'update');
  merge(site, base);
  site.git('checkout', '-q', 'main');
  site.commit({ 'app/page.txt': 'home\n' });
  site.git('merge', '-q', '--no-ff', '--no-edit', 'update');
  ok(site.script('check.mjs', ...WEB));
});

test('fails after an edit and names the files', (t) => {
  const { site } = joined(t);
  site.commit({ 'web-base/a.txt': 'edited\n', 'web-base/b.txt': null, 'web-base/new.txt': 'new\n' });
  fails(site.script('check.mjs', ...WEB),
    /web-base\/a\.txt/, /web-base\/b\.txt/, /web-base\/new\.txt/, /Undo/);
});

test('the restore command it prints brings the folder back', (t) => {
  const { site } = joined(t);
  site.commit({ 'web-base/a.txt': 'edited\n', 'web-base/b.txt': null, 'web-base/new.txt': 'new\n' });
  const { stderr } = site.script('check.mjs', ...WEB);
  const command = stderr.split('\n').map((line) => line.trim()).find((line) => line.startsWith('git restore '));
  assert.ok(command, stderr);
  execSync(command, { cwd: site.dir });
  site.git('commit', '-q', '-m', 'restore');
  ok(site.script('check.mjs', ...WEB));
});

test('a file mode change is a difference', (t) => {
  const { site } = joined(t);
  chmodSync(join(site.dir, 'web-base/a.txt'), 0o755);
  site.commit({});
  fails(site.script('check.mjs', ...WEB), /web-base\/a\.txt/);
});

test('a file replaced by a symlink with the same content is a difference', (t) => {
  const { site } = joined(t);
  site.commit({ 'copy.txt': 'one\n' });
  rmSync(join(site.dir, 'web-base/a.txt'));
  symlinkSync('../copy.txt', join(site.dir, 'web-base/a.txt'));
  site.commit({});
  fails(site.script('check.mjs', ...WEB), /web-base\/a\.txt/);
});

test('a site fresh from the template is told to merge the release branch once', (t) => {
  const box = sandbox(t);
  const base = newBase(box);
  const site = box.repo('example-app');
  site.commit({ 'web-base/VERSION': '1\n', 'web-base/a.txt': 'one\n', 'web-base/b.txt': 'bee\n' }, 'Initial commit');
  const result = site.script('check.mjs', ...WEB);
  fails(result, /No commit here has a "Web-Base-Version:" trailer/, /release branch/, /--allow-unrelated-histories/);
  assert.doesNotMatch(result.stderr, /probably squashed/);
  merge(site, base, '--allow-unrelated-histories');
  ok(site.script('check.mjs', ...WEB));
});

test('fails after a squashed update', (t) => {
  const { base, site } = joined(t);
  publish(base, 'web-base', 'Web-Base-Version', 2);
  merge(site, base, '--squash');
  site.git('commit', '-q', '-m', 'update');
  fails(site.script('check.mjs', ...WEB), /No release commit/, /probably squashed/);
});

test('a squash commit that repeats the trailer is not a release', (t) => {
  const { base, site } = joined(t);
  publish(base, 'web-base', 'Web-Base-Version', 2);
  merge(site, base, '--squash');
  site.git('commit', '-q', '-m', 'update\n\nRelease 2\n\nWeb-Base-Version: 2');
  fails(site.script('check.mjs', ...WEB), /No release commit/);
  merge(site, base);
  ok(site.script('check.mjs', ...WEB));
});

test('version 1 does not match the trailer of version 12', (t) => {
  const box = sandbox(t);
  const site = box.repo('example-app');
  site.commit({ 'web-base/VERSION': '1\n' }, 'Release 12\n\nWeb-Base-Version: 12');
  fails(site.script('check.mjs', ...WEB), /No release commit/);
});

test('one valid match among several is enough', (t) => {
  const box = sandbox(t);
  const site = box.repo('example-app');
  const message = 'Release 1\n\nWeb-Base-Version: 1';
  site.commit({ 'web-base/VERSION': '1\n', 'web-base/a.txt': 'one\n' }, message);
  site.commit({ 'web-base/a.txt': 'other\n' }, message);
  site.git('revert', '--no-edit', 'HEAD');
  ok(site.script('check.mjs', ...WEB));
});

test('fails on a shallow clone and says to fetch the history', (t) => {
  const { box, site } = joined(t);
  const shallow = box.clone(site, 'shallow', '--depth', '1');
  fails(shallow.script('check.mjs', ...WEB), /shallow/, /fetch-depth: 0/);
});

test('fails when the folder or its VERSION is missing or malformed', (t) => {
  const site = sandbox(t).repo('example-app');
  site.commit({ 'package.json': '{}\n' });
  fails(site.script('check.mjs', ...WEB), /web-base\/VERSION/);
  site.commit({ 'web-base/VERSION': '1.*\n' });
  fails(site.script('check.mjs', ...WEB), /web-base\/VERSION/);
});

test('one repo joined to two bases checks each folder by itself', (t) => {
  const { box, site } = joined(t);
  merge(site, newBase(box, ...SERVICE), '--allow-unrelated-histories');
  ok(site.script('check.mjs', ...WEB));
  ok(site.script('check.mjs', ...SERVICE));
  site.commit({ 'service-base/a.txt': 'edited\n' });
  ok(site.script('check.mjs', ...WEB));
  fails(site.script('check.mjs', ...SERVICE), /service-base\/a\.txt/);
});

test('bad arguments are refused before git runs', (t) => {
  const { site } = joined(t);
  for (const args of [[], ['web-base'], ['..', 'T'], ['--all', 'T'], ['web-base', 'T|.*'], ['web-base', 'T', 'x']]) {
    fails(site.script('check.mjs', ...args), /Usage/);
  }
});
