// Bundles every deployment with the repo's own Wrangler, without credentials,
// and records a hash of each file the deploy job may use.
import { cpSync, existsSync, lstatSync, mkdirSync, readdirSync, readFileSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { basename, dirname, join, posix, relative, resolve, sep } from 'node:path';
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

// Every regular file of the repo with one of these names, by `<sha1>-<name>`.
// Links are not followed: what they point at is found where it really is, or not
// at all. Several files can have the same bytes and name.
function hashesInRepo(root, names) {
  const found = new Map();
  const walk = directory => {
    for (const entry of readdirSync(directory, { withFileTypes: true })) {
      const path = join(directory, entry.name);
      if (entry.isDirectory()) {
        if (entry.name !== '.wrangler') walk(path);
      } else if (entry.isFile() && names.has(entry.name)) {
        const key = `${createHash('sha1').update(readFileSync(path)).digest('hex')}-${entry.name}`;
        found.set(key, [...found.get(key) ?? [], relative(root, path).split(sep).join('/')]);
      }
    }
  };
  walk(root);
  return found;
}

// Modules a Wrangler plugin writes itself. Their names are not paths.
const madeUp = [/^node-built-in-modules:/, /^required-unenv-alias:/, /^wrangler-config:config:/, /^<data:/];
// nodejs_compat globals: a name inside Wrangler's own folder with no file there.
const injected = /\/node_modules\/wrangler\/_virtual_unenv_global_polyfill-[@\w.-]+$/;

// Where a path really leads, as far as it exists, must be in the repo.
function insideRepo(root, path) {
  let existing = path;
  while (!existsSync(existing)) existing = dirname(existing);
  const real = realpathSync(existing);
  return path.startsWith(`${root}${sep}`) && (real === root || real.startsWith(`${root}${sep}`));
}

// `base` is where Wrangler lists its inputs from: the folder of its config.
function fromRepo(root, base, input) {
  // Left out of the bundle by a package's "browser" field: nothing is read, and
  // the name need not be a file.
  if (input.startsWith('(disabled):')) return insideRepo(root, resolve(base, input.slice('(disabled):'.length)));
  const path = resolve(base, input);
  if (existsSync(path)) return insideRepo(root, path);
  if (madeUp.some(form => form.test(input))) return true;
  if (injected.test(path)) return insideRepo(root, path);
  // An import's ?query or #fragment stays in the name.
  const file = resolve(base, input.replace(/[?#].*$/s, ''));
  return existsSync(file) && insideRepo(root, file);
}

// A dry run bundles whatever an import, a tsconfig path or a link leads to,
// anywhere on the runner. Everything it used must come from the repo. This stops
// mistakes: repo code that means to can still copy a file in first.
// Returns the files of the repo that went in, without installed packages.
function checkSources(appRoot, folder, out, metafile) {
  const root = realpathSync(appRoot);
  const base = join(root, folder);
  const { inputs, outputs } = JSON.parse(readFileSync(metafile, 'utf8'));
  for (const input of Object.keys(inputs)) {
    assert(fromRepo(root, base, input), `The build lists an input that is not a file of the repo: ${input}. Either it would bundle something from outside the repo, or it is a kind of bundler module this runner does not know`);
  }
  // Text, data and wasm imports are copied beside the entry as `<sha1>-<name>`
  // and are not listed, so the bytes are looked for in the repo.
  const bundled = Object.keys(inputs)
    .filter(input => !input.startsWith('(disabled):') && existsSync(resolve(base, input)))
    .map(input => relative(root, resolve(base, input)).split(sep).join('/'))
    .filter(path => !path.split('/').includes('node_modules'));
  const listed = new Set(Object.keys(outputs).map(output => basename(output)));
  const modules = filesUnder(out, 'The bundle').filter(file => !listed.has(file));
  const unexplained = modules.filter(file => !/^[a-f0-9]{40}-./.test(file));
  assert(unexplained.length === 0, `Wrangler wrote files it does not account for: ${unexplained.join(', ')}`);
  if (!modules.length) return bundled;
  const own = hashesInRepo(root, new Set(modules.map(file => file.slice(41))));
  const foreign = modules.filter(file => !own.has(file));
  assert(foreign.length === 0, `The build would bundle a file from outside the repo: ${foreign.map(file => file.slice(41)).join(', ')}`);
  return [...bundled, ...modules.flatMap(file => own.get(file)).filter(path => !path.split('/').includes('node_modules'))];
}

const credential = /^(?:CLOUDFLARE_|INFISICAL_|GH_TOKEN$|GITHUB_TOKEN$|REPO_AGE_KEY$)/;

export function build(plan, wrangler, { appRoot, bundleRoot, execute = run, env = process.env }) {
  const childEnv = { ...Object.fromEntries(Object.entries(env).filter(([key]) => !credential.test(key))), WRANGLER_SEND_METRICS: 'false', CI: 'true' };
  const wranglerBin = join(appRoot, 'node_modules/wrangler/bin/wrangler.js');
  rmSync(bundleRoot, { recursive: true, force: true });
  const folder = plan.folder ?? '';
  const base = join(appRoot, folder);
  if (folder) {
    assert(existsSync(base) && realpathSync(base) === join(realpathSync(appRoot), folder), 'The folder is missing or is a symlink');
    // A path that does not exist would never count as changed.
    for (const path of plan.watch) assert(existsSync(join(appRoot, path)), `watch names a path that is not in the repo: ${path}`);
  }
  const bundled = new Set();

  plan.deployments.forEach((deployment, index) => {
    const settings = settingsFor(wrangler, deployment.env);
    const out = join(bundleRoot, String(index), 'bundle');
    const metafile = join(bundleRoot, `${index}.meta.json`);
    mkdirSync(bundleRoot, { recursive: true });
    execute(process.execPath, [wranglerBin, 'deploy', '--dry-run', '--outdir', out, '--config', join(base, 'wrangler.jsonc'), '--metafile', metafile,
      ...(deployment.env === null ? [] : ['--env', deployment.env])], { cwd: appRoot, env: childEnv });
    rmSync(join(out, 'README.md'), { force: true });
    for (const path of checkSources(appRoot, folder, out, metafile)) bundled.add(path);
    rmSync(metafile);
    const entry = entryName(settings.main);
    assert(existsSync(join(out, entry)), `Wrangler did not write ${entry}`);
    assert(!settings.upload_source_maps || existsSync(join(out, `${entry}.map`)), `upload_source_maps is on but the source map of ${entry} is missing`);

    if (!settings.assets) return;
    const directory = posix.normalize(settings.assets.directory).replace(/\/$/, '');
    const source = join(appRoot, directory);
    // Equal real paths mean no folder on the way is a symlink out of the repo.
    assert(existsSync(source) && realpathSync(source) === join(realpathSync(appRoot), directory), 'The assets folder is missing, a symlink or outside the repo');
    filesUnder(source, 'The assets folder');
    const target = join(bundleRoot, String(index), 'assets');
    mkdirSync(target, { recursive: true });
    cpSync(source, target, { recursive: true });
  });

  const files = Object.fromEntries(filesUnder(bundleRoot, 'The bundle').map(path => [path, hashFile(join(bundleRoot, path))]));
  writeFileSync(join(bundleRoot, 'manifest.json'), JSON.stringify({ repo: plan.repo, sha: plan.sha, files, ...(folder ? { bundled: [...bundled].sort() } : {}) }));
}
