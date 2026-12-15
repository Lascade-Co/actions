import { lstatSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { assert, inside, staticWorkerName } from './config.mjs';

// The generic, framework-neutral directory a source build stages for its static
// companion Worker. It is a sibling of the app's assets in the bundle.
export const staticWorkerDirectory = 'static-worker';

// Wrangler control files shape how assets are served; they are not assets.
const controlFiles = new Set(['_headers', '_redirects', '.assetsignore']);

function realAssetCount(directory, top = true) {
  let count = 0;
  for (const entry of readdirSync(directory, { withFileTypes: true })) {
    const path = join(directory, entry.name);
    assert(!entry.isSymbolicLink(), 'Static Worker assets must not contain symlinks');
    if (entry.isDirectory()) count += realAssetCount(path, false);
    else {
      assert(entry.isFile(), 'Static Worker assets must be ordinary files');
      if (!(top && controlFiles.has(entry.name)) && lstatSync(path).size > 0) count++;
    }
  }
  return count;
}

// Once a source opts in, the staged directory is required and must hold at least
// one nonempty real asset (control files alone do not count).
export function validateStaticWorker(bundleRoot) {
  const directory = inside(bundleRoot, staticWorkerDirectory);
  let stat;
  try { stat = lstatSync(directory); } catch { throw new Error(`Missing ${staticWorkerDirectory} directory required by the static companion Worker`); }
  assert(stat.isDirectory() && !stat.isSymbolicLink(), `${staticWorkerDirectory} must be an ordinary directory`);
  assert(realAssetCount(directory) > 0, `${staticWorkerDirectory} must contain at least one nonempty asset`);
  return directory;
}

// Wrangler requires a compatibility date for every upload. There is no script,
// so the value has no runtime effect; a fixed past date is supported by all current workerd builds.
export const staticWorkerCompatibilityDate = '2025-09-01';

// Assets only: no script, routes, bindings, secrets, Workers Cache, workers.dev
// or preview URLs. The destination is the source-declared name in the same account.
export function companionConfig(plan, assetsDirectory) {
  return {
    name: staticWorkerName(plan), account_id: plan.project.account_id,
    compatibility_date: staticWorkerCompatibilityDate,
    assets: { directory: assetsDirectory },
    workers_dev: false, preview_urls: false,
  };
}

// Deploys the static companion from an isolated config. Wrangler is pointed at a
// temporary config in an empty working directory, so it can never discover the
// application's configuration in the bundle.
export function deployStaticWorker(plan, { bundleRoot, wranglerBin, env, execute }) {
  const name = staticWorkerName(plan);
  assert(name, 'No static companion Worker is enabled for this deployment');
  const assets = validateStaticWorker(bundleRoot);
  const childEnv = { ...env };
  for (const key of Object.keys(childEnv)) if (key === 'CLOUDFLARE_ENV' || key.startsWith('WRANGLER_CI_')) delete childEnv[key];
  const directory = mkdtempSync(join(tmpdir(), 'vinext-static-worker-'));
  try {
    const configPath = join(directory, 'wrangler.json');
    writeFileSync(configPath, JSON.stringify(companionConfig(plan, assets)), { mode: 0o600, flag: 'wx' });
    execute(process.execPath, [wranglerBin, 'deploy', '--config', configPath, '--tag', `static-${randomUUID()}`, '--message', `${plan.repo}@${plan.sha} (static)`], { cwd: directory, env: childEnv });
  } finally { rmSync(directory, { recursive: true, force: true }); }
  return name;
}
