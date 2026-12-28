// What a deploy request and a source repo may ask for. Anything not understood
// here is refused: the upload config is written from these lists alone.
import { posix } from 'node:path';
import { assert, normalizeProjectSlug, resourceBindingNames } from '../vinext/config.mjs';

const plain = value => value !== null && typeof value === 'object' && !Array.isArray(value);

export function validatePayload(payload) {
  assert(plain(payload), 'Invalid deploy request');
  for (const key of Object.keys(payload)) assert(['repo', 'sha', 'source_run_url', 'project_slug'].includes(key), `Unsupported request field: ${key}`);
  const [, owner, repo_name] = /^(Lascade-Co)\/([A-Za-z0-9_.-]+)$/.exec(payload.repo) ?? [];
  assert(owner && repo_name !== '.' && repo_name !== '..', 'Only Lascade-Co repositories are supported');
  assert(typeof payload.sha === 'string' && /^[a-f0-9]{40}$/.test(payload.sha), 'An exact 40-character commit SHA is required');
  const run = `https://github.com/${payload.repo}/actions/runs/`;
  assert(typeof payload.source_run_url === 'string' && payload.source_run_url.startsWith(run) && /^\d+$/.test(payload.source_run_url.slice(run.length)), 'Invalid source run URL');
  return { repo: payload.repo, sha: payload.sha, owner, repo_name, project_slug: normalizeProjectSlug(payload.project_slug) };
}

// Wrangler's own split: these reach an env from the top level...
const inherited = ['account_id', 'compatibility_date', 'compatibility_flags', 'workers_dev', 'preview_urls', 'upload_source_maps', 'observability', 'limits', 'placement', 'assets', 'triggers', 'migrations'];
// ...and these do not, so each env declares its own.
const bindingLists = ['kv_namespaces', 'r2_buckets', 'd1_databases', 'services', 'vpc_services', 'workflows', 'vectorize', 'analytics_engine_datasets', 'ratelimits'];
const bindingObjects = ['durable_objects', 'queues', 'ai', 'images', 'version_metadata'];
const ownOnly = [...bindingLists, ...bindingObjects, 'vars', 'secrets'];
// `name`, `main`, `env` and `$schema` are handled separately and never copied as they are.
const copied = [...inherited, ...ownOnly];

const nestedKeys = {
  assets: ['directory', 'binding', 'html_handling', 'not_found_handling', 'run_worker_first'],
  triggers: ['crons'],
  secrets: ['required'],
  durable_objects: ['bindings'],
  queues: ['producers', 'consumers'],
};

const secretWords = new Set(['SECRET', 'SECRETS', 'TOKEN', 'TOKENS', 'PASS', 'PASSWD', 'PASSWORD', 'PASSWORDS', 'PWD', 'CREDENTIAL', 'CREDENTIALS', 'PRIVATE', 'KEY', 'KEYS', 'APIKEY', 'DSN']);
const looksSecret = name => name.replace(/([a-z0-9])([A-Z])/g, '$1_$2').toUpperCase().split(/[^A-Z0-9]+/).some(word => secretWords.has(word));

function checkKeys(section, where, allowed) {
  for (const key of Object.keys(section)) {
    assert(key !== 'build', `${where}build is not allowed: it would run again next to the Cloudflare token`);
    assert(key !== 'route' && key !== 'routes', `${where}${key} is not allowed: hostnames are managed outside this runner`);
    assert(allowed.includes(key), `Unsupported key in wrangler.jsonc: ${where}${key}`);
  }
}

function insideRepo(path, label) {
  assert(typeof path === 'string' && path.length > 0 && !path.includes('\\') && !posix.isAbsolute(path), `${label} must be a path inside the repo`);
  const normal = posix.normalize(path).replace(/\/$/, '');
  assert(normal !== '.' && normal !== '..' && !normal.startsWith('../'), `${label} must be a path inside the repo`);
  return normal;
}

export const entryName = main => `${posix.basename(main).replace(/\.[^.]+$/, '')}.js`;

// The settings Wrangler would use for one deployment (env is null for the top level).
export function settingsFor(wrangler, env) {
  if (env === null) return wrangler;
  const own = wrangler.env[env];
  return { ...Object.fromEntries(inherited.filter(key => wrangler[key] !== undefined).map(key => [key, wrangler[key]])), ...own };
}

export const bindingNames = settings => {
  const names = resourceBindingNames(settings);
  if (settings.assets?.binding) names.add(settings.assets.binding);
  for (const name of Object.keys(settings.vars ?? {})) names.add(name);
  return names;
};

function validateSettings(settings, where) {
  for (const key of ['workers_dev', 'preview_urls']) assert(settings[key] === false, `${where}${key} must be false`);
  assert(typeof settings.compatibility_date === 'string', `${where}compatibility_date is required`);
  assert(typeof settings.name === 'string' && /^[a-z0-9][a-z0-9-]{0,62}$/.test(settings.name), `${where}name is not a valid Worker name`);
  assert(typeof settings.account_id === 'string' && /^[a-f0-9]{32}$/.test(settings.account_id), `${where}account_id is missing or invalid`);
  insideRepo(settings.main, `${where}main`);
  for (const key of bindingLists) assert(settings[key] === undefined || (Array.isArray(settings[key]) && settings[key].every(plain)), `${where}${key} must be a list of bindings`);
  for (const key of [...bindingObjects, 'vars']) assert(settings[key] === undefined || plain(settings[key]), `${where}${key} must be an object`);
  for (const [key, allowed] of Object.entries(nestedKeys)) {
    if (settings[key] === undefined) continue;
    assert(plain(settings[key]), `${where}${key} must be an object`);
    for (const inner of Object.keys(settings[key])) assert(allowed.includes(inner), `Unsupported key in wrangler.jsonc: ${where}${key}.${inner}`);
  }
  if (settings.assets) insideRepo(settings.assets.directory, `${where}assets.directory`);
  if (settings.triggers) assert(Array.isArray(settings.triggers.crons) && settings.triggers.crons.every(cron => typeof cron === 'string' && cron), `${where}triggers.crons must be a list of schedules`);
  for (const name of Object.keys(settings.vars ?? {})) assert(!looksSecret(name), `${where}vars has a name that looks like a secret: ${name}`);
  assert(!(settings.d1_databases ?? []).some(database => database.migrations_dir !== undefined), `${where}d1_databases declares migrations_dir: D1 migrations are not applied by this runner yet, so remove it and apply them yourself`);
}

export function plan(payload, { pkg, wrangler }) {
  const request = validatePayload(payload);
  assert(plain(pkg) && /^pnpm@\d+\.\d+\.\d+(?:\+sha\d+\.[a-f0-9]+)?$/.test(pkg.packageManager ?? ''), 'Pin pnpm in package.json packageManager');
  const wrangler_version = pkg.devDependencies?.wrangler ?? pkg.dependencies?.wrangler;
  assert(typeof wrangler_version === 'string' && /^\d+\.\d+\.\d+$/.test(wrangler_version), 'Pin an exact Wrangler version in package.json');
  assert(typeof pkg.scripts?.['check:deploy'] === 'string', 'Provide a check:deploy script in package.json');
  assert(plain(wrangler), 'wrangler.jsonc must hold an object');

  const top = ['$schema', 'name', 'main', 'env', ...copied];
  checkKeys(wrangler, '', top);
  let targets;
  if (wrangler.main !== undefined) {
    assert(wrangler.env === undefined, 'A top-level main deploys one Worker, so env is not allowed with it');
    targets = [null];
  } else {
    assert(plain(wrangler.env) && Object.keys(wrangler.env).length > 0, 'Set main at the top level, or one env per Worker');
    for (const key of ownOnly) assert(wrangler[key] === undefined, `Top-level ${key} would be dropped: declare it in each env`);
    targets = Object.keys(wrangler.env);
    for (const env of targets) {
      assert(/^[A-Za-z][A-Za-z0-9_-]*$/.test(env) && plain(wrangler.env[env]), 'Invalid env in wrangler.jsonc');
      checkKeys(wrangler.env[env], `env.${env}.`, ['name', 'main', ...copied]);
      assert(wrangler.env[env].name !== undefined, `env.${env} needs its own name`);
    }
  }
  let account_id;
  const deployments = targets.map(env => {
    const where = env === null ? '' : `env.${env}.`;
    const settings = settingsFor(wrangler, env);
    validateSettings(settings, where);
    account_id ??= settings.account_id;
    assert(settings.account_id === account_id, `${where}account_id differs: all Workers of one repo use one account`);
    return { worker: settings.name, env, crons: settings.triggers ? [...settings.triggers.crons] : null };
  });
  assert(new Set(deployments.map(d => d.worker)).size === deployments.length, 'Worker names must be distinct');
  return { repo: request.repo, sha: request.sha, account_id, deployments, wrangler_version, infisical_project_slug: request.project_slug };
}

// The only config the upload ever sees. `main` and the assets folder point into
// the built artifact; nothing from the repo is read by the upload.
export function uploadConfig(wrangler, deployment) {
  const settings = settingsFor(wrangler, deployment.env);
  const result = { name: settings.name, main: `bundle/${entryName(settings.main)}`, no_bundle: true };
  for (const key of copied) if (settings[key] !== undefined) result[key] = structuredClone(settings[key]);
  if (result.assets) result.assets.directory = 'assets';
  return result;
}
