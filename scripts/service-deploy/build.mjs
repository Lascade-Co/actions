// Bundles every deployment with the repo's own Wrangler, without credentials,
// and records a hash of each file the deploy job may use.
import { cpSync, existsSync, lstatSync, mkdirSync, readdirSync, readFileSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { join, posix } from 'node:path';
import { assert } from '../vinext/config.mjs';
import { run } from '../vinext/build.mjs';
import { entryName, settingsFor } from './contract.mjs';

export const hashFile = path => createHash('sha256').update(readFileSync(path)).digest('hex');

// Every file under root as a relative path. Anything that is not a plain file
// or folder is refused.
export function filesUnder(root, label) {
  const found = [];
  const walk = (directory, prefix) => {
    for (const name of readdirSync(directory)) {
      const stat = lstatSync(join(directory, name));
      assert(!stat.isSymbolicLink(), `${label} must not contain a symlink`);
      if (stat.isDirectory()) walk(join(directory, name), `${prefix}${name}/`);
      else {
        assert(stat.isFile(), `${label} must contain only files and folders`);
        found.push(`${prefix}${name}`);
      }
    }
  };
  assert(lstatSync(root).isDirectory(), `${label} must be a folder, not a symlink`);
  walk(root, '');
  return found.sort();
}

const credential = /^(?:CLOUDFLARE_|INFISICAL_|GH_TOKEN$|GITHUB_TOKEN$|REPO_AGE_KEY$)/;

export function build(plan, wrangler, { appRoot, bundleRoot, execute = run, env = process.env }) {
  const childEnv = { ...Object.fromEntries(Object.entries(env).filter(([key]) => !credential.test(key))), WRANGLER_SEND_METRICS: 'false', CI: 'true' };
  const wranglerBin = join(appRoot, 'node_modules/wrangler/bin/wrangler.js');
  rmSync(bundleRoot, { recursive: true, force: true });

  plan.deployments.forEach((deployment, index) => {
    const settings = settingsFor(wrangler, deployment.env);
    const out = join(bundleRoot, String(index), 'bundle');
    execute(process.execPath, [wranglerBin, 'deploy', '--dry-run', '--outdir', out, '--config', join(appRoot, 'wrangler.jsonc'),
      ...(deployment.env === null ? [] : ['--env', deployment.env])], { cwd: appRoot, env: childEnv });
    rmSync(join(out, 'README.md'), { force: true });
    const entry = entryName(settings.main);
    assert(existsSync(join(out, entry)), `Wrangler did not write ${entry}`);
    assert(!settings.upload_source_maps || existsSync(join(out, `${entry}.map`)), `upload_source_maps is on but the source map of ${entry} is missing`);

    if (!settings.assets) return;
    const relative = posix.normalize(settings.assets.directory).replace(/\/$/, '');
    const source = join(appRoot, relative);
    // Equal real paths mean no folder on the way is a symlink out of the repo.
    assert(existsSync(source) && realpathSync(source) === join(realpathSync(appRoot), relative), 'The assets folder is missing, a symlink or outside the repo');
    filesUnder(source, 'The assets folder');
    const target = join(bundleRoot, String(index), 'assets');
    mkdirSync(target, { recursive: true });
    cpSync(source, target, { recursive: true });
  });

  const files = Object.fromEntries(filesUnder(bundleRoot, 'The bundle').map(path => [path, hashFile(join(bundleRoot, path))]));
  writeFileSync(join(bundleRoot, 'manifest.json'), JSON.stringify({ repo: plan.repo, sha: plan.sha, files }));
}
