import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, readFileSync, symlinkSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { build } from './build.mjs';
import { plan } from './contract.mjs';
import { fakeBundler, payload, pkg, scratch, several, sha, single } from './fixtures.test-helpers.mjs';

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
  assert.deepEqual(seen[0].args, [box.path('app/node_modules/wrangler/bin/wrangler.js'), 'deploy', '--dry-run', '--outdir', box.path('bundle/0/bundle'), '--config', box.path('app/wrangler.jsonc')]);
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
  assert.deepEqual(seen.map(call => call.args.slice(-2)), [['--env', 'one'], ['--env', 'two']]);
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
  const { box, run, manifest } = setup(t, { ...single(), assets: { directory: 'public' } });
  box.write('app/public/index.html', 'hi');
  box.write('app/public/.well-known/x', 'x');
  run(fakeBundler());
  assert.equal(readFileSync(box.path('bundle/0/assets/index.html'), 'utf8'), 'hi');
  assert.ok(manifest().files['0/assets/.well-known/x']);
});

test('assets may not be symlinks or lead outside the repo', t => {
  const assets = { ...single(), assets: { directory: 'public' } };
  const inside = setup(t, assets);
  inside.box.write('outside/secret', 'x');
  inside.box.write('app/public/index.html', 'hi');
  symlinkSync(inside.box.path('outside/secret'), inside.box.path('app/public/link'));
  assert.throws(() => inside.run(fakeBundler()), /symlink/);

  const linked = setup(t, assets);
  linked.box.write('outside/secret', 'x');
  symlinkSync(linked.box.path('outside'), linked.box.path('app/public'));
  assert.throws(() => linked.run(fakeBundler()), /symlink|outside/);

  const parent = setup(t, { ...single(), assets: { directory: 'web/public' } });
  parent.box.write('outside/public/secret', 'x');
  symlinkSync(parent.box.path('outside'), parent.box.path('app/web'));
  assert.throws(() => parent.run(fakeBundler()), /outside/);
});
