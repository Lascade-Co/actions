import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { prepare } from './config.mjs';
import { projectFromSource } from './source.mjs';
import { deploy } from './deploy.mjs';
import { validateStaticWorker } from './static-worker.mjs';

const sha = 'a'.repeat(40);
const wranglerFile = value => { const text = JSON.stringify(value); return { type: 'file', encoding: 'base64', content: Buffer.from(text).toString('base64'), size: Buffer.byteLength(text) }; };
const dispatch = (repo, branch = 'main') => ({ repo: `Lascade-Co/${repo}`, branch, sha, source_run_url: `https://github.com/Lascade-Co/${repo}/actions/runs/1` });

function source(name, staticName) {
  return {
    pkg: { packageManager: 'pnpm@10.0.0', devDependencies: { wrangler: '4.135.0' }, scripts: { 'check:deploy': 'true', 'build:vinext': 'true' } },
    wrangler: {
      name, account_id: 'b'.repeat(32), images: { binding: 'IMAGES' },
      previews: { images: { binding: 'IMAGES' } },
      env: {
        staging: { name, images: { binding: 'IMAGES' } },
        production: { name, images: { binding: 'IMAGES' } },
        ...(staticName === undefined ? {} : { static: { name: staticName } }),
      },
    },
    submodule_repos: [],
  };
}

function bundle(root, plan, { assets = { 'index.html': '<h1>hi</h1>', 'docs/guide.txt': 'guide' } } = {}) {
  const bundleRoot = join(root, 'bundle');
  mkdirSync(join(bundleRoot, 'server'), { recursive: true });
  mkdirSync(join(bundleRoot, 'client'));
  writeFileSync(join(bundleRoot, 'server', 'index.mjs'), 'export default {};');
  writeFileSync(join(bundleRoot, 'server', 'wrangler.json'), JSON.stringify({
    name: plan.project.worker_name, account_id: 'b'.repeat(32), targetEnvironment: plan.target,
    main: 'index.mjs', assets: { directory: '../client', binding: 'ASSETS' }, no_bundle: true,
    workers_dev: true, preview_urls: true, images: { binding: 'IMAGES' },
    previews: { images: { binding: 'IMAGES' } },
  }));
  writeFileSync(join(bundleRoot, 'vinext-release.json'), JSON.stringify({ repo: plan.repo, sha, target: plan.target, worker: plan.project.worker_name }));
  if (assets) for (const [path, contents] of Object.entries(assets)) {
    mkdirSync(join(bundleRoot, 'static-worker', path, '..'), { recursive: true });
    writeFileSync(join(bundleRoot, 'static-worker', path), contents);
  }
  const envFile = join(root, 'infisical.json');
  writeFileSync(envFile, '{}');
  return { bundleRoot, envFile };
}

// Runs a deploy with mocked Wrangler, GitHub and Cloudflare. `deployed` lists the
// Worker name of each Wrangler deploy, in order, read from its config at call time.
async function run({ repo = 'example-app', worker = 'example-app', staticName = 'example-assets', branch = 'main', assets, supersedeAfter, failOn, prepareBundle } = {}) {
  const root = mkdtempSync(join(tmpdir(), 'vinext-static-worker-test-'));
  try {
    const d = dispatch(repo, branch);
    const plan = prepare(d, projectFromSource(d, source(worker, staticName ?? undefined), {}));
    const { bundleRoot, envFile } = bundle(root, plan, assets === undefined ? {} : { assets });
    prepareBundle?.(bundleRoot);
    const deployed = [], calls = [];
    let uploadedTag, superseded = false;
    const result = await deploy(plan, {
      bundleRoot, envFile, wranglerBin: '/wrangler.js', env: { CLOUDFLARE_ENV: 'production', WRANGLER_CI_OVERRIDE_NAME: 'x' },
      github: async path => path.includes('/contents/wrangler.jsonc?') ? wranglerFile(source(worker, staticName ?? undefined).wrangler) : { sha: superseded ? 'b'.repeat(40) : sha },
      pause: async () => {},
      cloudflare: async path => {
        if (path.endsWith('/deployments')) return { deployments: branch === 'main' && uploadedTag ? [{ versions: [{ version_id: 'v', percentage: 100 }] }] : [] };
        if (path.includes('/versions?')) return { items: /[?&]page=1$/.test(path) ? [{ id: 'v', metadata: { created_on: '2026-09-24T00:00:00Z' }, annotations: { 'workers/tag': uploadedTag } }] : [] };
        if (path.endsWith('/versions/v')) return { resources: { bindings: [] } };
        if (path.includes('/previews/stg/deployments/latest')) return { id: 'd', annotations: { 'workers/tag': uploadedTag } };
        if (path.includes('/previews/stg')) return { id: 'p', name: 'stg', urls: ['https://stg.example.com'] };
        throw new Error(`Unexpected Cloudflare API path: ${path}`);
      },
      execute: (_command, args, options) => {
        const config = args.includes('--config') ? args[args.indexOf('--config') + 1] : undefined;
        const isCompanion = args[1] === 'deploy' && config && !config.startsWith(join(bundleRoot, 'server'));
        calls.push({ args, options, config });
        if (isCompanion) {
          const parsed = JSON.parse(readFileSync(config, 'utf8'));
          calls.at(-1).parsed = parsed;
          calls.at(-1).companion = true;
          deployed.push(parsed.name);
          if (failOn === 'companion') throw new Error('wrangler failed');
          if (supersedeAfter === 'companion') superseded = true;
        } else {
          deployed.push(plan.project.worker_name);
          uploadedTag = args[args.indexOf('--tag') + 1];
        }
      },
    });
    return { result, deployed, calls, bundleRoot, root };
  } finally { rmSync(root, { recursive: true, force: true }); }
}

test('production deploys the static companion before the app', async () => {
  const { result, deployed, calls, bundleRoot } = await run();
  assert.deepEqual(deployed, ['example-assets', 'example-app']);
  assert.equal(result.state, 'deployed');
  const companion = calls.find(call => call.companion);
  assert.deepEqual(companion.parsed, { name: 'example-assets', account_id: 'b'.repeat(32), compatibility_date: '2025-09-01', assets: { directory: join(bundleRoot, 'static-worker') }, workers_dev: false, preview_urls: false });
  assert.match(companion.parsed.compatibility_date, /^\d{4}-\d{2}-\d{2}$/);
  for (const forbidden of ['main', 'routes', 'route', 'cache', 'vars', 'secrets', 'previews', 'env']) assert(!(forbidden in companion.parsed), forbidden);
  assert(!companion.args.includes('--secrets-file'));
  // Isolated: config and working directory are outside the bundle, and are removed.
  assert(!companion.config.startsWith(bundleRoot) && !companion.options.cwd.startsWith(bundleRoot));
  assert(!existsSync(companion.config));
  assert.equal(companion.options.env.CLOUDFLARE_ENV, undefined);
  assert.equal(companion.options.env.WRANGLER_CI_OVERRIDE_NAME, undefined);
  assert.equal(companion.options.env.CLOUDFLARE_ACCOUNT_ID, 'b'.repeat(32));
});

test('any valid distinct companion name works for any asset type', async () => {
  const { deployed } = await run({ repo: 'other-app', worker: 'other-app', staticName: 'other-assets', assets: { 'robots.txt': 'x', 'img/logo.svg': '<svg/>' } });
  assert.deepEqual(deployed, ['other-assets', 'other-app']);
});

test('legacy (no previews block) production also deploys the companion first', async () => {
  const root = mkdtempSync(join(tmpdir(), 'vinext-static-worker-legacy-'));
  try {
    const d = dispatch('example-app');
    const src = source('example-app', 'example-assets');
    delete src.wrangler.previews;
    const plan = prepare(d, projectFromSource(d, src, {}));
    assert.equal(plan.project.preview_mode, 'alias');
    const { bundleRoot, envFile } = bundle(root, plan);
    const cfg = JSON.parse(readFileSync(join(bundleRoot, 'server', 'wrangler.json'), 'utf8'));
    delete cfg.previews;
    writeFileSync(join(bundleRoot, 'server', 'wrangler.json'), JSON.stringify(cfg));
    const deployed = [];
    let tag;
    const result = await deploy(plan, {
      bundleRoot, envFile, wranglerBin: '/w.js', env: {}, github: async () => ({ sha }), pause: async () => {},
      cloudflare: async path => {
        if (path.endsWith('/deployments')) return { deployments: [{ versions: [{ version_id: tag ? 'new' : 'old', percentage: 100 }] }] };
        if (path.includes('/versions?')) return { items: /[?&]page=1$/.test(path) ? [{ id: tag ? 'new' : 'old', metadata: { created_on: '2026-09-24T00:00:00Z' }, annotations: tag ? { 'workers/tag': tag } : {} }] : [] };
        if (path.includes('/versions/')) return { resources: { bindings: [] } };
        throw new Error(`Unexpected Cloudflare API path: ${path}`);
      },
      execute: (_c, args) => {
        const config = args[args.indexOf('--config') + 1];
        if (args[1] === 'deploy' && !config.startsWith(join(bundleRoot, 'server'))) deployed.push(JSON.parse(readFileSync(config, 'utf8')).name);
        else { deployed.push('app'); tag = args[args.indexOf('--tag') + 1]; }
      },
    });
    assert.equal(result.state, 'deployed');
    assert.deepEqual(deployed, ['example-assets', 'app']);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('unrelated repositories make zero companion calls', async () => {
  const { deployed, calls } = await run({ staticName: null, assets: null });
  assert.deepEqual(deployed, ['example-app']);
  assert(!calls.some(call => call.companion));
});

test('staging does not deploy the companion even when declared or staged', async () => {
  const { deployed } = await run({ branch: 'dev' });
  assert.deepEqual(deployed, ['example-app']);
});

test('a superseded release makes no companion or app call', async () => {
  const root = mkdtempSync(join(tmpdir(), 'vinext-static-worker-stale-'));
  try {
    const d = dispatch('example-app');
    const plan = prepare(d, projectFromSource(d, source('example-app', 'example-assets'), {}));
    const { bundleRoot, envFile } = bundle(root, plan);
    const result = await deploy(plan, { bundleRoot, envFile, wranglerBin: '/w.js', env: {}, github: async () => ({ sha: 'c'.repeat(40) }), cloudflare: async () => assert.fail('no API'), execute: () => assert.fail('no Wrangler') });
    assert.equal(result.state, 'superseded');
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('supersession after the companion upload skips the app deploy', async () => {
  const { result, deployed } = await run({ supersedeAfter: 'companion' });
  assert.equal(result.state, 'superseded');
  assert.deepEqual(deployed, ['example-assets']);
});

test('a companion failure prevents the app deploy', async () => {
  await assert.rejects(() => run({ failOn: 'companion' }), /wrangler failed/);
});

test('missing, empty or control-only static assets block every deploy', async () => {
  for (const assets of [null, {}, { '_headers': '/*\n  X: y' }, { '_headers': 'x', '_redirects': 'y', '.assetsignore': 'z' }, { 'empty.txt': '' }]) {
    const calls = [];
    const root = mkdtempSync(join(tmpdir(), 'vinext-static-worker-assets-'));
    try {
      const d = dispatch('example-app');
      const plan = prepare(d, projectFromSource(d, source('example-app', 'example-assets'), {}));
      const { bundleRoot, envFile } = bundle(root, plan, { assets });
      if (assets && Object.keys(assets).length === 0) mkdirSync(join(bundleRoot, 'static-worker'));
      await assert.rejects(() => deploy(plan, { bundleRoot, envFile, wranglerBin: '/w.js', env: {}, github: async () => ({ sha }), cloudflare: async () => assert.fail('no API'), execute: (...args) => calls.push(args) }), /static-worker|static companion/, JSON.stringify(assets));
      assert.equal(calls.length, 0);
    } finally { rmSync(root, { recursive: true, force: true }); }
  }
});

test('_headers is optional and nested control-named files count as assets', () => {
  const root = mkdtempSync(join(tmpdir(), 'vinext-static-worker-validate-'));
  try {
    mkdirSync(join(root, 'static-worker', 'a'), { recursive: true });
    writeFileSync(join(root, 'static-worker', 'a', '_headers'), 'nested');
    assert.equal(validateStaticWorker(root), join(root, 'static-worker'));
    rmSync(join(root, 'static-worker'), { recursive: true });
    mkdirSync(join(root, 'static-worker'));
    writeFileSync(join(root, 'real'), 'x');
    symlinkSync(join(root, 'real'), join(root, 'static-worker', 'link'));
    assert.throws(() => validateStaticWorker(root), /symlinks/);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('env.static is strictly validated', () => {
  const d = dispatch('example-app');
  for (const bad of [{ name: 'example-app' }, { name: 'Bad_Name' }, { name: '' }, {}, { name: 'ok-static', account_id: 'c'.repeat(32) }, { name: 'ok-static', routes: [] }, 'ok-static', null, []]) {
    const s = source('example-app');
    s.wrangler.env.static = bad;
    assert.throws(() => projectFromSource(d, s, {}), /env\.static|static companion/, JSON.stringify(bad));
  }
  const project = projectFromSource(d, source('example-app', 'anything-else'), {});
  assert.deepEqual(project.static_worker, { name: 'anything-else' });
  assert.equal(projectFromSource(d, source('example-app'), {}).static_worker, undefined);
  // A tampered plan is rejected too.
  assert.throws(() => prepare(d, { ...project, static_worker: { name: 'example-app' } }), /differ/);
});
