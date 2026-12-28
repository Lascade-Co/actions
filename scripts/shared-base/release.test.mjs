import test from 'node:test';
import assert from 'node:assert/strict';
import { chmodSync, existsSync, readFileSync, symlinkSync } from 'node:fs';
import { join } from 'node:path';
import { sandbox } from './repo.test-helpers.mjs';

const ARGS = ['web-base', 'Web-Base-Version'];

function newBase(box, name = 'base') {
  const base = box.repo(name);
  base.commit({ 'web-base/VERSION': '1\n', 'web-base/a.txt': 'one\n', 'web-base/old.txt': 'old\n', 'package.json': '{}\n' });
  return base;
}

function release(repo, ...args) {
  return repo.script('release.mjs', ...(args.length ? args : ARGS));
}

function ok(result) {
  assert.equal(result.status, 0, result.stderr);
  return result;
}

test('the first release holds only the folder, with the trailer and no parent', (t) => {
  const base = newBase(sandbox(t));
  ok(release(base));
  assert.equal(base.git('ls-tree', '--name-only', 'release'), 'web-base');
  assert.equal(base.git('rev-parse', 'release:web-base'), base.git('rev-parse', 'HEAD:web-base'));
  assert.equal(base.git('log', '--format=%B', 'release'), 'Release 1\n\nWeb-Base-Version: 1');
  assert.equal(base.git('branch', '--show-current'), 'main');
});

test('an unchanged folder makes no new release', (t) => {
  const base = newBase(sandbox(t));
  ok(release(base));
  const tip = base.git('rev-parse', 'release');
  base.commit({ 'package.json': '{"private":true}\n' });
  assert.match(ok(release(base)).stdout, /unchanged/);
  assert.equal(base.git('rev-parse', 'release'), tip);
});

test('a fresh clone builds on origin/release, and leaves a local release to push', (t) => {
  const box = sandbox(t);
  const base = newBase(box);
  ok(release(base));
  const tip = base.git('rev-parse', 'release');

  const runner = box.clone(base, 'runner');
  ok(release(runner));
  assert.equal(runner.git('rev-parse', 'refs/heads/release'), tip);

  runner.commit({ 'web-base/VERSION': '2\n' });
  ok(release(runner));
  assert.equal(runner.git('rev-parse', 'release^'), tip);
});

test('a changed folder needs the previous version plus one', (t) => {
  const base = newBase(sandbox(t));
  ok(release(base));
  const tip = base.git('rev-parse', 'release');
  for (const version of ['1', '3', '0', '02', 'two']) {
    base.commit({ 'web-base/VERSION': `${version}\n`, 'web-base/a.txt': `edit ${version}\n` });
    const result = release(base);
    assert.equal(result.status, 1, version);
    assert.match(result.stderr, /VERSION/);
    assert.equal(base.git('rev-parse', 'release'), tip);
  }
});

test('the first release must be version 1', (t) => {
  const base = newBase(sandbox(t));
  base.commit({ 'web-base/VERSION': '2\n' });
  const result = release(base);
  assert.equal(result.status, 1);
  assert.match(result.stderr, /VERSION/);
  assert.equal(base.git('branch', '--list', 'release'), '');
});

test('a release branch holding anything else is refused', (t) => {
  const base = newBase(sandbox(t));
  base.git('branch', 'release');
  const result = release(base);
  assert.equal(result.status, 1);
  assert.match(result.stderr, /only web-base/);
});

test('two releases, one deleting a file, merge cleanly and leave the site alone', (t) => {
  const box = sandbox(t);
  const base = newBase(box);
  ok(release(base));
  const site = box.repo('example-app');
  site.commit({ 'package.json': '{"name":"example-app"}\n', 'app/page.txt': 'home\n' });
  site.git('fetch', '-q', base.dir, 'release');
  site.git('merge', '-q', '--no-edit', '--allow-unrelated-histories', 'FETCH_HEAD');

  base.commit({ 'web-base/VERSION': '2\n', 'web-base/a.txt': 'two\n', 'web-base/old.txt': null });
  ok(release(base));
  site.git('fetch', '-q', base.dir, 'release');
  site.git('merge', '-q', '--no-edit', 'FETCH_HEAD');

  assert.equal(site.git('status', '--porcelain'), '');
  assert.equal(existsSync(join(site.dir, 'web-base/old.txt')), false);
  assert.equal(readFileSync(join(site.dir, 'web-base/a.txt'), 'utf8'), 'two\n');
  assert.equal(readFileSync(join(site.dir, 'package.json'), 'utf8'), '{"name":"example-app"}\n');
  assert.equal(readFileSync(join(site.dir, 'app/page.txt'), 'utf8'), 'home\n');
  ok(site.script('check.mjs', ...ARGS));
});

test('a shallow clone is refused', (t) => {
  const box = sandbox(t);
  const base = newBase(box);
  base.commit({ 'package.json': '{"private":true}\n' });
  const shallow = box.clone(base, 'runner', '--depth', '1');
  const result = release(shallow);
  assert.equal(result.status, 1);
  assert.match(result.stderr, /shallow/);
  assert.equal(shallow.git('branch', '--list', 'release'), '');
});

test('text files with CRLF line endings are refused and named; binary files are not', (t) => {
  const base = newBase(sandbox(t));
  base.commit({ 'web-base/image.bin': '\0\r\n' });
  ok(release(base));

  base.commit({ 'web-base/VERSION': '2\n', 'web-base/a.txt': 'one\r\n', 'web-base/sub dir/c.txt': 'x\ny\r\n' });
  const result = release(base);
  assert.equal(result.status, 1);
  assert.match(result.stderr, /CRLF/);
  assert.match(result.stderr, /^  web-base\/a\.txt$/m);
  assert.match(result.stderr, /^  web-base\/sub dir\/c\.txt$/m);
  assert.doesNotMatch(result.stderr, /image\.bin/);
});

test('a file mode change and a new symlink are released', (t) => {
  const base = newBase(sandbox(t));
  ok(release(base));
  chmodSync(join(base.dir, 'web-base/a.txt'), 0o755);
  symlinkSync('a.txt', join(base.dir, 'web-base/link'));
  base.commit({ 'web-base/VERSION': '2\n' });
  ok(release(base));
  assert.match(base.git('ls-tree', 'release:web-base', 'a.txt'), /^100755 /);
  assert.match(base.git('ls-tree', 'release:web-base', 'link'), /^120000 /);
});

test('bad arguments are refused before git runs', (t) => {
  const base = newBase(sandbox(t));
  for (const args of [['../x', 'T'], ['-x', 'T'], ['web-base/', 'T'], ['web-base', 'a b'], ['web-base', '.*'], ['web-base'], ['web-base', 'T', 'x']]) {
    const result = release(base, ...args);
    assert.equal(result.status, 1, args.join(' '));
    assert.match(result.stderr, /Usage/);
  }
});
