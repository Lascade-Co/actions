import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, readFileSync, symlinkSync, writeFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { join } from 'node:path';
import { build } from './build.mjs';
import { plan, uploadConfig, validatePayload } from './contract.mjs';
import { account, pkg, scratch, single, writeMeta } from './fixtures.test-helpers.mjs';
import { folderConfig, folderPayload } from './folder.test-helpers.mjs';

const make = (wrangler = folderConfig(), request = folderPayload()) => plan(request, { pkg: pkg(), wrangler });

test('folder and watch are plain relative paths', () => {
  const { folder, watch } = validatePayload(folderPayload({ folder: 'jobs/one_2.x', watch: 'shared\n\n  lib/common.ts  \n' }));
  assert.equal(folder, 'jobs/one_2.x');
  assert.deepEqual(watch, ['shared', 'lib/common.ts']);
  assert.deepEqual(validatePayload(folderPayload({ watch: '' })).watch, []);
  for (const bad of ['../x', 'a/../b', '.github', 'a/.hidden', '/abs', 'a/', 'a//b', 'a b', 'a\\b', '.', '..', 7]) {
    assert.throws(() => validatePayload(folderPayload({ folder: bad })), /folder/, String(bad));
    assert.throws(() => validatePayload(folderPayload({ watch: bad })), /watch/, String(bad));
  }
});

test('watch needs a folder, and a folder takes no project slug', () => {
  const { folder, ...rootOnly } = folderPayload();
  assert.throws(() => validatePayload(rootOnly), /watch needs a folder/);
  assert.throws(() => validatePayload(folderPayload({ project_slug: 'example-slug' })), /project_slug.*folder/);
  assert.equal(validatePayload(folderPayload({ project_slug: '' })).folder, 'example-helper');
  // A root request carries neither.
  assert.equal('folder' in validatePayload({ ...rootOnly, watch: undefined, folder: undefined }), false);
  assert.throws(() => validatePayload(folderPayload({ folder: 'x'.repeat(40) })), /too long/);
});

test('with a folder, a local top level and env.production deploy env.production only', () => {
  const result = make();
  assert.deepEqual(result.deployments, [{ worker: 'example-helper', env: 'production', crons: ['15 * * * *'] }]);
  assert.equal(result.folder, 'example-helper');
  assert.deepEqual(result.watch, ['shared']);
  const config = uploadConfig(folderConfig(), result.deployments[0]);
  assert.equal(config.main, 'bundle/index.js');
  assert.equal(config.name, 'example-helper');
  assert.deepEqual(config.d1_databases, [{ binding: 'DB', database_name: 'example', database_id: 'production-id' }]);
  assert.deepEqual(config.ai, { binding: 'AI' });
  assert.deepEqual(config.compatibility_flags, ['nodejs_compat']);
});

test('without a folder that shape stays refused', () => {
  const { folder, watch, ...request } = folderPayload();
  assert.throws(() => make(folderConfig(), request), /env is not allowed/);
});

test('the rules still hold for what a folder deploys', () => {
  const refused = (change, pattern) => {
    const wrangler = folderConfig();
    change(wrangler);
    assert.throws(() => make(wrangler), pattern);
  };
  refused(w => { delete w.env.production.name; }, /env\.production needs its own name/);
  refused(w => { delete w.env.production; w.env.staging = {}; }, /env is not allowed/);
  refused(w => { w.env.production.workers_dev = true; }, /workers_dev must be false/);
  refused(w => { w.env.production.routes = []; }, /routes/);
  refused(w => { w.env.other = { build: { command: 'x' } }; }, /build/);
  refused(w => { w.build = { command: 'x' }; }, /build/);
  refused(w => { w.env.production.d1_databases[0].migrations_dir = 'sql'; }, /migrations are not applied/);
  refused(w => { w.env.production.main = '../../outside.ts'; }, /main/);
  refused(w => { w.main = '/abs/index.ts'; }, /main/);
  refused(w => { w.assets = { directory: 'public', run_worker_first: true }; }, /assets.*folder/);
  // A main beside the folder is still in the repo.
  const wrangler = folderConfig();
  wrangler.env.production.main = '../shared/entry.ts';
  assert.equal(uploadConfig(wrangler, make(wrangler).deployments[0]).main, 'bundle/entry.js');
});

test('a folder with a single Worker, or one env per Worker, works as at the root', () => {
  assert.deepEqual(make({ ...single(), account_id: account }).deployments, [{ worker: 'example-service', env: null, crons: null }]);
});

// Wrangler lists inputs relative to the folder its config is in.
function built(t, { inputs, files = {}, request = folderPayload(), prepare } = {}) {
  const box = scratch(t);
  for (const path of ['app/example-helper/wrangler.jsonc', 'app/example-helper/index.ts', 'app/shared/auth.js', 'app/lib/other.js', 'app/node_modules/dep/index.js', ...Object.keys(files)]) box.write(path, files[path] ?? 'x');
  prepare?.(box);
  const wrangler = folderConfig();
  const seen = [];
  const bundler = (command, args, options) => {
    seen.push({ args, options });
    const out = args[args.indexOf('--outdir') + 1];
    mkdirSync(out, { recursive: true });
    writeFileSync(join(out, 'index.js'), 'export default {};');
    writeMeta(args, ['index.js'], inputs ?? ['index.ts', '../shared/auth.js', '../node_modules/dep/index.js', '../lib/other.js', '(disabled):../node_modules/dep/x']);
  };
  build(make(wrangler, request), wrangler, { appRoot: box.path('app'), bundleRoot: box.path('bundle'), execute: bundler, env: {} });
  return { box, seen, manifest: JSON.parse(readFileSync(box.path('bundle/manifest.json'), 'utf8')) };
}

test('the build reads the folder\'s config, may import from the repo, and records what it used', t => {
  const { box, seen, manifest } = built(t);
  const { args, options } = seen[0];
  assert.equal(args[0], box.path('app/node_modules/wrangler/bin/wrangler.js'));
  assert.equal(args[args.indexOf('--config') + 1], box.path('app/example-helper/wrangler.jsonc'));
  assert.deepEqual(args.slice(-2), ['--env', 'production']);
  assert.equal(options.cwd, box.path('app'));
  assert.deepEqual(manifest.bundled, ['example-helper/index.ts', 'lib/other.js', 'shared/auth.js']);
});

// Text, HTML, SQL and wasm imports are not in Wrangler's list of inputs.
test('a module Wrangler copies beside the entry counts as bundled, wherever it came from', t => {
  const box = scratch(t);
  for (const [path, content] of Object.entries({
    'app/example-helper/wrangler.jsonc': 'x', 'app/example-helper/index.ts': 'x', 'app/shared/auth.js': 'x',
    'app/prompts/system.txt': 'prompt', 'app/copy/system.txt': 'prompt', 'app/other/system.txt': 'different',
    'app/node_modules/dep/system.txt': 'prompt', 'app/sql/one.sql': 'select 1',
  })) box.write(path, content);
  const wrangler = folderConfig();
  build(make(wrangler), wrangler, {
    appRoot: box.path('app'), bundleRoot: box.path('bundle'), env: {},
    execute: (command, args) => {
      const out = args[args.indexOf('--outdir') + 1];
      mkdirSync(out, { recursive: true });
      writeFileSync(join(out, 'index.js'), 'export default {};');
      for (const [name, content] of [['system.txt', 'prompt'], ['one.sql', 'select 1']]) {
        writeFileSync(join(out, `${createHash('sha1').update(content).digest('hex')}-${name}`), content);
      }
      writeMeta(args, ['index.js'], ['index.ts']);
    },
  });
  // Two files with the same bytes: either may be the source, so both count.
  assert.deepEqual(JSON.parse(readFileSync(box.path('bundle/manifest.json'), 'utf8')).bundled,
    ['copy/system.txt', 'example-helper/index.ts', 'prompts/system.txt', 'sql/one.sql']);
});

test('nothing outside the repo gets in, and the folder and watched paths are real', t => {
  assert.throws(() => built(t, { inputs: ['../../outside.js'], files: { 'outside.js': 'x' } }), /not a file of the repo/);
  assert.throws(() => built(t, { request: folderPayload({ watch: 'shraed' }) }), /watch.*shraed/);
  assert.throws(() => built(t, {
    request: folderPayload({ folder: 'linked', watch: '' }),
    prepare: box => symlinkSync(box.path('app/example-helper'), box.path('app/linked')),
  }), /folder/);
});
