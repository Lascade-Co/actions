// Bundles every deployment with the repo's own Wrangler, without credentials,
// and records a hash of each file the deploy job may use.
import { cpSync, existsSync, lstatSync, mkdirSync, readdirSync, readFileSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { basename, join, posix, resolve, sep } from 'node:path';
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

// The SHA-1 of every regular file of the repo with one of these names. Links are
// not followed: what they point at is found where it really is, or not at all.
function hashesInRepo(root, names) {
  const found = new Set();
  const walk = directory => {
    for (const entry of readdirSync(directory, { withFileTypes: true })) {
      const path = join(directory, entry.name);
      if (entry.isDirectory()) {
        if (entry.name !== '.wrangler') walk(path);
      } else if (entry.isFile() && names.has(entry.name)) {
        found.add(`${createHash('sha1').update(readFileSync(path)).digest('hex')}-${entry.name}`);
      }
    }
  };
  walk(root);
  return found;
}

// A dry run bundles whatever an import, a tsconfig path or a link leads to,
// anywhere on the runner. Everything it used must come from the repo. This stops
// mistakes: repo code that means to can still copy a file in first.
function checkSources(appRoot, out, metafile) {
  const root = realpathSync(appRoot);
  const { inputs, outputs } = JSON.parse(readFileSync(metafile, 'utf8'));
  for (const input of Object.keys(inputs)) {
    const path = resolve(root, input);
    // Names such as `wrangler:...` are made up by the bundler and are no file.
    if (!existsSync(path) && /^[a-z][a-z0-9-]+:/.test(input)) continue;
    assert(existsSync(path) && realpathSync(path).startsWith(`${root}${sep}`), `The build would bundle a file from outside the repo: ${input}`);
  }
  // Text, data and wasm imports are copied beside the entry as `<sha1>-<name>`
  // and are not listed, so the bytes are looked for in the repo.
  const listed = new Set(Object.keys(outputs).map(output => basename(output)));
  const modules = filesUnder(out, 'The bundle').filter(file => !listed.has(file));
  const unexplained = modules.filter(file => !/^[a-f0-9]{40}-./.test(file));
  assert(unexplained.length === 0, `Wrangler wrote files it does not account for: ${unexplained.join(', ')}`);
  if (!modules.length) return;
  const own = hashesInRepo(root, new Set(modules.map(file => file.slice(41))));
  const foreign = modules.filter(file => !own.has(file));
  assert(foreign.length === 0, `The build would bundle a file from outside the repo: ${foreign.map(file => file.slice(41)).join(', ')}`);
}

const credential = /^(?:CLOUDFLARE_|INFISICAL_|GH_TOKEN$|GITHUB_TOKEN$|REPO_AGE_KEY$)/;

export function build(plan, wrangler, { appRoot, bundleRoot, execute = run, env = process.env }) {
  const childEnv = { ...Object.fromEntries(Object.entries(env).filter(([key]) => !credential.test(key))), WRANGLER_SEND_METRICS: 'false', CI: 'true' };
  const wranglerBin = join(appRoot, 'node_modules/wrangler/bin/wrangler.js');
  rmSync(bundleRoot, { recursive: true, force: true });

  plan.deployments.forEach((deployment, index) => {
    const settings = settingsFor(wrangler, deployment.env);
    const out = join(bundleRoot, String(index), 'bundle');
    const metafile = join(bundleRoot, `${index}.meta.json`);
    mkdirSync(bundleRoot, { recursive: true });
    execute(process.execPath, [wranglerBin, 'deploy', '--dry-run', '--outdir', out, '--config', join(appRoot, 'wrangler.jsonc'), '--metafile', metafile,
      ...(deployment.env === null ? [] : ['--env', deployment.env])], { cwd: appRoot, env: childEnv });
    rmSync(join(out, 'README.md'), { force: true });
    checkSources(appRoot, out, metafile);
    rmSync(metafile);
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
