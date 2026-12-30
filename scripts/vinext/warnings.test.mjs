import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { prepare, sanitizeConfig } from './config.mjs';
import { projectFromSource } from './source.mjs';
import { deploy } from './deploy.mjs';

const payload = {
  repo: 'Lascade-Co/example-web', branch: 'main', sha: 'a'.repeat(40),
  source_run_url: 'https://github.com/Lascade-Co/example-web/actions/runs/1',
};
const worker = { name: 'example-web', account_id: 'b'.repeat(32) };
const generated = {
  ...worker, main: 'index.mjs', assets: { directory: '../client', binding: 'ASSETS' },
  no_bundle: true, workers_dev: true, preview_urls: true,
};
function planFor(source = {}, production = {}) {
  const pkg = { packageManager: 'npm@11.6.0', devDependencies: { wrangler: '4.135.0' }, scripts: { 'check:deploy': 'true', 'build:vinext': 'true' } };
  const wrangler = { ...worker, ...source, env: { production: { ...worker, ...production }, staging: worker } };
  return prepare(payload, projectFromSource(payload, { pkg, wrangler, submodule_repos: [] }, {}));
}

test('report omitted settings once per key across source and generated config', t => {
  const warnings = t.mock.method(console, 'warn', () => {});
  const triggers = { crons: ['example-value'] };
  const plan = planFor({ triggers }, { triggers, upload_source_maps: false });
  const clean = sanitizeConfig({ ...generated, triggers }, plan);
  assert.deepEqual(sanitizeConfig(clean, plan), clean);
  assert.equal(Object.hasOwn(clean, 'triggers'), false);
  assert.equal(Object.hasOwn(clean, 'upload_source_maps'), false);
  assert.deepEqual(warnings.mock.calls.map(c => c.arguments), [
    ['Omitting triggers from the Worker configuration'],
    ['Omitting upload_source_maps from the Worker configuration'],
  ]);
});

test('report generated-only settings and omit them from both native levels', t => {
  const warnings = t.mock.method(console, 'warn', () => {});
  const plan = planFor({ previews: { triggers: {} } });
  const clean = sanitizeConfig({ ...generated, upload_source_maps: true, previews: { upload_source_maps: true } }, plan);
  assert.deepEqual(clean.previews, {});
  assert.equal(Object.hasOwn(clean, 'upload_source_maps'), false);
  assert.equal(warnings.mock.callCount(), 2);
});

for (const native of [false, true]) test(`report missing live plain variables by name once (native=${native})`, async t => {
  const warnings = t.mock.method(console, 'warn', () => {});
  const plan = planFor(native ? { previews: {} } : {});
  const bundleRoot = mkdtempSync(join(tmpdir(), 'vinext-warnings-'));
  t.after(() => rmSync(bundleRoot, { recursive: true, force: true }));
  mkdirSync(join(bundleRoot, 'server'));
  mkdirSync(join(bundleRoot, 'client'));
  const configPath = join(bundleRoot, 'server', 'wrangler.json');
  const config = { ...generated, ...(native ? { previews: {} } : { vars: { KEEP: false } }) };
  writeFileSync(configPath, JSON.stringify(config));
  writeFileSync(join(bundleRoot, 'server/index.mjs'), 'export default {}');
  writeFileSync(join(bundleRoot, 'vinext-release.json'), JSON.stringify({ repo: payload.repo, sha: payload.sha, target: 'production', worker: worker.name }));
  const envFile = join(bundleRoot, 'values.json');
  writeFileSync(envFile, '{}');
  const bindings = [
    { name: 'OLD', type: 'plain_text', text: 'example-value' },
    { name: 'DATA', type: 'json', json: { key: 'example-value' } },
    { name: 'STORE', type: 'kv_namespace' },
    ...(native ? [] : [{ name: 'KEEP', type: 'plain_text' }]),
  ];
  let tag;
  const cloudflare = async path => {
    const ids = tag ? ['new'] : ['first', 'second'];
    if (path.endsWith('/deployments')) return { deployments: [{ versions: ids.map(version_id => ({ version_id, percentage: 100 / ids.length })) }] };
    if (path.includes('/versions?')) return { items: path.endsWith('page=1') ? ids.map(id => ({ id, metadata: { created_on: '2025-01-01' }, annotations: { 'workers/tag': tag } })) : [] };
    return { resources: { bindings: tag ? [] : bindings } };
  };
  const execute = (_, args) => {
    tag = args[args.indexOf('--tag') + 1];
    assert.deepEqual(JSON.parse(readFileSync(configPath)).vars, config.vars);
  };
  const result = await deploy(plan, { bundleRoot, envFile, wranglerBin: 'wrangler', github: async () => payload, cloudflare, execute });
  assert.equal(result.state, 'deployed');
  assert.deepEqual(warnings.mock.calls.map(c => c.arguments), [
    ['Omitting live Worker variable "OLD" from the new configuration'],
    ['Omitting live Worker variable "DATA" from the new configuration'],
  ]);
});
