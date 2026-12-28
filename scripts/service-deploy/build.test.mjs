import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdirSync, readFileSync, symlinkSync, writeFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { join } from 'node:path';
import { build } from './build.mjs';
import { plan } from './contract.mjs';
import { writeMeta, fakeBundler, payload, pkg, scratch, several, sha, single } from './fixtures.test-helpers.mjs';

function setup(t, wrangler = single()) {
  const box = scratch(t);
  box.write('app/wrangler.jsonc', JSON.stringify(wrangler));
  const deployPlan = plan(payload(), { pkg: pkg(), wrangler });
  const run = (execute, env = {}) => build(deployPlan, wrangler, { appRoot: box.path('app'), bundleRoot: box.path('bundle'), execute, env });
  return { box, run, manifest: () => JSON.parse(readFileSync(box.path('bundle/manifest.json'), 'utf8')) };
}

test('bundles with the repo\'s wrangler, without credentials, and records every file', t => {
  const { box, run, manifest } = setup(t);
  const seen = [];
  run(fakeBundler({ seen }), { PATH: '/bin', CLOUDFLARE_API_TOKEN: 'x', GH_TOKEN: 'x', GITHUB_TOKEN: 'x', INFISICAL_CLIENT_SECRET: 'x', REPO_AGE_KEY: 'x' });
  assert.equal(seen.length, 1);
  assert.deepEqual(seen[0].args, [box.path('app/node_modules/wrangler/bin/wrangler.js'), 'deploy', '--dry-run', '--outdir', box.path('bundle/0/bundle'), '--config', box.path('app/wrangler.jsonc'), '--metafile', box.path('bundle/0.meta.json')]);
  assert.equal(seen[0].options.cwd, box.path('app'));
  assert.deepEqual(seen[0].options.env, { PATH: '/bin', WRANGLER_SEND_METRICS: 'false', CI: 'true' });
  assert.equal(existsSync(box.path('bundle/0/bundle/README.md')), false);
  const result = manifest();
  assert.equal(result.sha, sha);
  assert.deepEqual(Object.keys(result.files).sort(), ['0/bundle/worker.js', '0/bundle/worker.js.map']);
  assert.equal(result.files['0/bundle/worker.js'], createHash('sha256').update('export default {}; // null').digest('hex'));
});

test('one bundle per env, in order', t => {
  const { run, manifest } = setup(t, several());
  const seen = [];
  run(fakeBundler({ seen }));
  assert.deepEqual(seen.map(call => call.args.slice(call.args.indexOf('--env'), call.args.indexOf('--env') + 2)), [['--env', 'one'], ['--env', 'two']]);
  assert.ok(manifest().files['1/bundle/two.js']);
});

test('a missing source map fails only when source maps are uploaded', t => {
  setup(t).run(fakeBundler({ map: false }));
  const { run } = setup(t, { ...single(), upload_source_maps: true });
  assert.throws(() => run(fakeBundler({ map: false })), /source map/);
});

test('a missing entry is an error', t => {
  const { run } = setup(t, { ...single(), main: 'src/other.ts' });
  assert.throws(() => run(fakeBundler()), /other\.js/);
});

test('assets go into the artifact, hidden files included', t => {
  const { box, run, manifest } = setup(t, { ...single(), assets: { directory: 'public', run_worker_first: true } });
  box.write('app/public/index.html', 'hi');
  box.write('app/public/.well-known/x', 'x');
  run(fakeBundler());
  assert.equal(readFileSync(box.path('bundle/0/assets/index.html'), 'utf8'), 'hi');
  assert.ok(manifest().files['0/assets/.well-known/x']);
});

test('assets may not be symlinks or lead outside the repo', t => {
  const assets = { ...single(), assets: { directory: 'public', run_worker_first: true } };
  const inside = setup(t, assets);
  inside.box.write('outside/secret', 'x');
  inside.box.write('app/public/index.html', 'hi');
  symlinkSync(inside.box.path('outside/secret'), inside.box.path('app/public/link'));
  assert.throws(() => inside.run(fakeBundler()), /symlink/);

  const linked = setup(t, assets);
  linked.box.write('outside/secret', 'x');
  symlinkSync(linked.box.path('outside'), linked.box.path('app/public'));
  assert.throws(() => linked.run(fakeBundler()), /symlink|outside/);

  const parent = setup(t, { ...single(), assets: { directory: 'web/public', run_worker_first: true } });
  parent.box.write('outside/public/secret', 'x');
  symlinkSync(parent.box.path('outside'), parent.box.path('app/web'));
  assert.throws(() => parent.run(fakeBundler()), /outside/);
});

// Wrangler's dry run happily bundles files from anywhere on the runner.
const bundling = ({ inputs = [], modules = {} }) => (command, args) => {
  const out = args[args.indexOf('--outdir') + 1];
  mkdirSync(out, { recursive: true });
  writeFileSync(join(out, 'worker.js'), 'export default {};');
  for (const [name, content] of Object.entries(modules)) writeFileSync(join(out, name), content);
  writeMeta(args, ['worker.js'], inputs);
};
const hashed = (content, name) => `${createHash('sha1').update(content).digest('hex')}-${name}`;

test('a bundled file that is not in the repo is refused', t => {
  for (const input of ['../outside/secret.ts', 'src/linked.ts', 'gone.ts']) {
    const { box, run } = setup(t);
    box.write('outside/secret.ts', 'x');
    box.write('app/src/worker.ts', 'x');
    symlinkSync(box.path('outside/secret.ts'), box.path('app/src/linked.ts'));
    assert.throws(() => run(bundling({ inputs: ['src/worker.ts', input] })), /not a file of the repo/, input);
  }
  // Inside the repo, through a package manager's link, or made up by the bundler.
  const { box, run } = setup(t);
  box.write('app/src/worker.ts', 'x');
  box.write('app/node_modules/.pnpm/dep/index.js', 'x');
  symlinkSync(box.path('app/node_modules/.pnpm/dep'), box.path('app/node_modules/dep'));
  run(bundling({ inputs: ['src/worker.ts', 'node_modules/dep/index.js'] }));
});

test('an extra module must have the bytes of a file in the repo', t => {
  const inside = setup(t);
  inside.box.write('app/src/deep/note.txt', 'inside');
  inside.run(bundling({ modules: { [hashed('inside', 'note.txt')]: 'inside' } }));
  assert.ok(inside.manifest().files[`0/bundle/${hashed('inside', 'note.txt')}`]);

  for (const prepare of [
    () => {},
    box => box.write('app/note.txt', 'other bytes'),
    box => { box.write('outside/note.txt', 'secret'); symlinkSync(box.path('outside/note.txt'), box.path('app/note.txt')); },
  ]) {
    const { box, run } = setup(t);
    prepare(box);
    assert.throws(() => run(bundling({ modules: { [hashed('secret', 'note.txt')]: 'secret' } })), /outside the repo/);
  }
});

test('an output the metafile does not explain is refused', t => {
  const { run } = setup(t);
  assert.throws(() => run(bundling({ modules: { 'stray.js': 'x' } })), /stray\.js/);
});

// The forms esbuild and Wrangler's plugins put in a metafile for things that are
// not files. Seen with Wrangler 4.176.0.
const wranglerDir = 'node_modules/.pnpm/wrangler@4.176.0/node_modules/wrangler';

test('entries that are not files are accepted in the forms Wrangler writes', t => {
  const { box, run } = setup(t);
  box.write('app/src/worker.ts', 'x');
  box.write('app/src/q.js', 'x');
  box.write('app/node_modules/pkg/lib/node.js', 'x');
  box.write(`app/${wranglerDir}/package.json`, '{}');
  run(bundling({ inputs: [
    // "browser": { "./lib/node.js": false }, imported with and without the extension
    '(disabled):node_modules/pkg/lib/node.js',
    '(disabled):node_modules/pkg/lib/node',
    // "browser": { "some-package": false } where the package is not installed
    '(disabled):some-package',
    // require() of a Node module under nodejs_compat
    'node-built-in-modules:events',
    'node-built-in-modules:node:util',
    'required-unenv-alias:debug',
    // nodejs_compat globals on older compatibility dates
    `${wranglerDir}/_virtual_unenv_global_polyfill-@cloudflare-unenv-preset-node-console`,
    'wrangler-config:config:middleware/example',
    '<data:text/javascript,export default 1>',
    // esbuild keeps an import's ?query or #fragment in the name
    'src/q.js?raw',
    'src/q.js#part',
  ] }));
});

test('a disabled or suffixed path outside the repo is still refused', t => {
  for (const input of [
    '(disabled):../outside/secret.js', '(disabled):../outside/missing', '(disabled):/etc/hosts', '(disabled):src/out/secret.js',
    '(disabled):src/out/missing', '../outside/secret.js?raw', '(disabled):../x/node_modules/wrangler/_virtual_unenv_global_polyfill-x',
    '../x/node_modules/wrangler/_virtual_unenv_global_polyfill-x',
  ]) {
    const { box, run } = setup(t);
    box.write('outside/secret.js', 'x');
    box.write('app/src/worker.ts', 'x');
    symlinkSync(box.path('outside'), box.path('app/src/out'));
    assert.throws(() => run(bundling({ inputs: [input] })), error => error.message.includes(input), input);
  }
});

test('an unknown kind of entry is refused by name', t => {
  for (const input of ['wrangler:something', 'some-plugin:thing', 'wrangler-modules-watch:x', '<define:X>', 'src/gone.ts', 'src/gone.ts?raw']) {
    const { box, run } = setup(t);
    box.write('app/src/worker.ts', 'x');
    assert.throws(() => run(bundling({ inputs: [input] })), error => error.message.includes(input), input);
  }
});
