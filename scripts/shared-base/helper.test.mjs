import test from 'node:test';
import assert from 'node:assert/strict';
import { sandbox } from './repo.test-helpers.mjs';

const pin = 'a'.repeat(40);
const url = 'https://github.com/Lascade-Co/example-helper.git';
const entry = (path, address = url, name = path) => `[submodule "${name}"]\n\tpath = ${path}\n\turl = ${address}\n`;

// A site whose commit pins the given paths and holds this .gitmodules.
function site(t, gitmodules, paths = ['lib/example-helper']) {
  const repo = sandbox(t).repo('site');
  if (gitmodules !== null) repo.write({ '.gitmodules': gitmodules });
  repo.write({ 'package.json': '{}' });
  repo.git('add', '-A');
  for (const path of paths) repo.git('update-index', '--add', '--cacheinfo', `160000,${pin},${path}`);
  repo.git('commit', '-q', '-m', 'site');
  return repo;
}

function refused(run, message) {
  assert.equal(run.status, 1, run.stdout);
  assert.match(run.stderr, message);
  assert.equal(run.stdout, '');
}

test('prints the path and the pinned commit, for both GitHub URL forms', (t) => {
  for (const address of [url, 'https://github.com/Lascade-Co/example-helper', 'git@github.com:Lascade-Co/example-helper.git']) {
    const run = site(t, entry('lib/example-helper', address)).script('helper.mjs', 'example-helper');
    assert.equal(run.status, 0, run.stderr);
    assert.equal(run.stdout, `path=lib/example-helper\nsha=${pin}\n`);
  }
});

test('reads the commit, not the working tree', (t) => {
  const repo = site(t, entry('lib/example-helper'));
  repo.write({ '.gitmodules': entry('elsewhere') });
  assert.match(repo.script('helper.mjs', 'example-helper').stdout, /^path=lib\/example-helper\n/);
});

test('refuses any repo but the named one', (t) => {
  for (const address of [
    'https://github.com/Lascade-Co/other-helper.git',
    'https://github.com/Lascade-Co/example-helper-2.git',
    'https://github.com/someone/example-helper.git',
    'https://github.com.example.com/Lascade-Co/example-helper.git',
    'https://token@github.com/Lascade-Co/example-helper.git',
    'ssh://git@github.com/Lascade-Co/example-helper.git',
    '../example-helper.git',
    'file:///example-helper',
  ]) refused(site(t, entry('lib/example-helper', address)).script('helper.mjs', 'example-helper'), /only helper checks\.yml names/);
});

test('refuses a second submodule, even of the same helper', (t) => {
  const repo = site(t, entry('lib/example-helper') + entry('lib/second'), ['lib/example-helper', 'lib/second']);
  refused(repo.script('helper.mjs', 'example-helper'), /exactly one submodule, and \.gitmodules has 2/);
});

test('refuses paths that leave the site or hold odd characters', (t) => {
  for (const path of ['../out', 'lib/../../out', '/tmp/out', '.git/hooks', 'lib/.git', 'lib//x', '-x', 'lib/$(id)']) {
    refused(site(t, entry(path, url, 'x')).script('helper.mjs', 'example-helper'), /Invalid submodule path/);
  }
});

test('refuses a path that is not a pinned submodule', (t) => {
  refused(site(t, entry('lib/example-helper'), []).script('helper.mjs', 'example-helper'), /not a pinned submodule/);
  refused(site(t, entry('package.json'), []).script('helper.mjs', 'example-helper'), /not a pinned submodule/);
});

test('refuses a missing or malformed .gitmodules', (t) => {
  refused(site(t, null).script('helper.mjs', 'example-helper'), /no readable \.gitmodules/);
  refused(site(t, '[submodule "x"\n').script('helper.mjs', 'example-helper'), /no readable \.gitmodules/);
  refused(site(t, '').script('helper.mjs', 'example-helper'), /has 0/);
  refused(site(t, `${entry('lib/example-helper')}[core]\n\tpager = x\n`).script('helper.mjs', 'example-helper'), /only submodule sections/);
  refused(site(t, `${entry('lib/example-helper')}\turl = ${url}\n`).script('helper.mjs', 'example-helper'), /more than one url/);
});

test('refuses a helper name that is not a plain repo name', (t) => {
  const repo = site(t, entry('lib/example-helper'));
  for (const args of [[], [''], ['Lascade-Co/example-helper'], ['..'], ['example-helper.git'], ['a\nb'], ['example-helper', 'x']]) {
    refused(repo.script('helper.mjs', ...args), /Usage/);
  }
});
