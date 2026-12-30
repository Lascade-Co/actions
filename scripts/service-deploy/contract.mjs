// What a deploy request and a source repo may ask for. Anything not understood
// here is refused: the upload config is written from these lists alone.
import { posix } from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import { assert, assertNoStagingKeyNames, normalizeProjectSlug, resourceBindingNames } from '../vinext/config.mjs';

// The upload relies on this version's --strict and source map behaviour.
const minimumWrangler = [4, 176, 0];
const atLeast = (version, minimum) => {
  const parts = version.split('.').map(Number);
  const first = parts.findIndex((part, i) => part !== minimum[i]);
  return first === -1 || parts[first] > minimum[first];
};

export const minimumWranglerVersion = minimumWrangler.join('.');
// An exact version this runner can use, or the minimum.
export const usableWranglerVersion = version => (typeof version === 'string' && /^\d+\.\d+\.\d+$/.test(version) && atLeast(version, minimumWrangler)
  ? version : minimumWranglerVersion);
const plain = value => value !== null && typeof value === 'object' && !Array.isArray(value);

// A folder or watched path: relative, plain segments, none starting with a dot.
const repoPath = /^[A-Za-z0-9_-][A-Za-z0-9._-]*(?:\/[A-Za-z0-9_-][A-Za-z0-9._-]*)*$/;

// The version message of every upload. A folder's upload says which folder, so
// that two Workers of one repo cannot be confused.
export const uploadMessage = ({ repo, sha, folder }) => `${repo}@${sha}${folder ? ` folder=${folder}` : ''}`;

function folderFields({ folder, watch }, repo) {
  const given = value => value !== undefined && value !== '';
  if (!given(folder)) {
    assert(!given(watch), 'watch needs a folder');
    return {};
  }
  assert(typeof folder === 'string' && repoPath.test(folder), 'Invalid folder: give a relative path inside the repo');
  assert(!given(watch) || typeof watch === 'string', 'Invalid watch: give relative paths, one per line');
  const paths = (watch ?? '').split('\n').map(line => line.trim()).filter(Boolean);
  assert(paths.every(path => repoPath.test(path)), 'Invalid watch: give relative paths inside the repo, one per line');
  // Cloudflare may cut a longer message, and the folder is at its end.
  assert(uploadMessage({ repo, sha: '0'.repeat(40), folder }).length <= 100, 'The folder path is too long to record in the version message');
  return { folder, watch: paths };
}

// The two commit statuses that mean the commit's code is the Worker's: a later
// run may only skip on top of one of these. Superseded runs report success too.
export const deployedDescription = 'Service deploy: success';
export const unchangedDescription = since => `Unchanged since ${since.slice(0, 12)}; not deployed`;
export const saysDeployed = description => description === deployedDescription || /^Unchanged since [a-f0-9]{12}; not deployed$/.test(description ?? '');

const pullActions = ['opened', 'synchronize', 'reopened', 'ready_for_review', 'closed'];

// `staging` switches the shared Preview on. A pull request number only selects
// that path: everything about the pull request is then asked of GitHub.
function stagingFields({ staging, pr_number, pr_action }) {
  assert(staging === undefined || staging === true, 'staging must be true or left out');
  if (pr_number === undefined && pr_action === undefined) return staging ? { staging } : {};
  assert(staging, 'Unsupported request field: pr_number (a pull request needs staging)');
  assert(Number.isInteger(pr_number) && pr_number >= 1 && pr_number <= 9999999, 'pr_number must be a pull request number');
  assert(pullActions.includes(pr_action), 'Invalid pr_action');
  return { staging, pr_number, pr_action };
}

export function validatePayload(payload) {
  assert(plain(payload), 'Invalid deploy request');
  for (const key of Object.keys(payload)) assert(['repo', 'sha', 'source_run_url', 'project_slug', 'folder', 'watch', 'staging', 'pr_number', 'pr_action'].includes(key), `Unsupported request field: ${key}`);
  const [, owner, repo_name] = /^(Lascade-Co)\/([A-Za-z0-9_.-]+)$/.exec(payload.repo) ?? [];
  assert(owner && repo_name !== '.' && repo_name !== '..', 'Only Lascade-Co repositories are supported');
  assert(typeof payload.sha === 'string' && /^[a-f0-9]{40}$/.test(payload.sha), 'An exact 40-character commit SHA is required');
  const run = `https://github.com/${payload.repo}/actions/runs/`;
  assert(typeof payload.source_run_url === 'string' && payload.source_run_url.startsWith(run) && /^\d+$/.test(payload.source_run_url.slice(run.length)), 'Invalid source run URL');
  return { repo: payload.repo, sha: payload.sha, owner, repo_name, project_slug: normalizeProjectSlug(payload.project_slug), ...folderFields(payload, payload.repo), ...stagingFields(payload) };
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
const looksSecret = name => !name.toUpperCase().includes('PUBLIC') &&
  name.replace(/([a-z0-9])([A-Z])/g, '$1_$2').toUpperCase().split(/[^A-Z0-9]+/).some(word => secretWords.has(word));

// Names inside a JSON var count too.
function checkVarNames(value, path, where) {
  if (value === null || typeof value !== 'object') return;
  for (const [name, inner] of Object.entries(value)) {
    assert(Array.isArray(value) || !looksSecret(name), `${where}vars has a name that looks like a secret: ${path}${name}`);
    checkVarNames(inner, `${path}${name}.`, where);
  }
}

// Every binding names an existing resource: without it Wrangler may create one.
// [config key, the field holding the binding's name, the field naming the resource, the type Cloudflare reports]
const bindingKinds = [
  ['kv_namespaces', 'binding', 'id', 'kv_namespace'],
  ['r2_buckets', 'binding', 'bucket_name', 'r2_bucket'],
  ['d1_databases', 'binding', 'database_id', 'd1'],
  ['services', 'binding', 'service', 'service'],
  ['vpc_services', 'binding', 'service_id', 'vpc_service'],
  ['workflows', 'binding', 'name', 'workflow'],
  ['vectorize', 'binding', 'index_name', 'vectorize'],
  ['analytics_engine_datasets', 'binding', 'dataset', 'analytics_engine'],
  ['ratelimits', 'name', 'namespace_id', 'ratelimit'],
  ['durable_objects.bindings', 'name', 'class_name', 'durable_object_namespace'],
  ['queues.producers', 'binding', 'queue', 'queue'],
  ['queues.consumers', null, 'queue', null],
  ['ai', 'binding', null, 'ai'],
  ['images', 'binding', null, 'images'],
  ['version_metadata', 'binding', null, 'version_metadata'],
  ['assets', null, null, 'assets'],
];

const filled = value => typeof value === 'string' && value.length > 0;

function entriesOf(settings, key) {
  const [first, second] = key.split('.');
  const value = second ? settings[first]?.[second] : settings[first];
  return value === undefined ? [] : Array.isArray(value) ? value : [value];
}

function checkBindings(settings, where) {
  for (const [key, nameField, resourceField] of bindingKinds) {
    if (key === 'assets') continue;
    const [first, second] = key.split('.');
    const value = second ? settings[first]?.[second] : undefined;
    assert(value === undefined || Array.isArray(value), `${where}${key} must be a list of bindings`);
    for (const entry of entriesOf(settings, key)) {
      assert(plain(entry), `${where}${key} must be a list of bindings`);
      assert(!nameField || filled(entry[nameField]), `${where}${key} has an entry without a binding name`);
      assert(!resourceField || filled(entry[resourceField]), `${where}${key} ${nameField ? entry[nameField] : 'entry'} needs ${resourceField}`);
    }
  }
}

// What the new version will have, as `kind name` pairs comparable with Cloudflare's.
export const bindingKind = type => (type === 'plain_text' || type === 'json' ? 'var' : type);

export const configBindings = settings => new Set([
  ...Object.keys(settings.vars ?? {}).map(name => `var ${name}`),
  ...bindingKinds.flatMap(([key, nameField, , type]) => type === null ? [] : entriesOf(settings, key)
    .map(entry => entry[nameField ?? 'binding']).filter(filled).map(name => `${type} ${name}`)),
]);

function checkMigrations(migrations, where) {
  if (migrations === undefined) return;
  assert(Array.isArray(migrations) && migrations.every(plain), `${where}migrations must be a list`);
  for (const migration of migrations) {
    assert(migration.deleted_classes === undefined, `${where}migrations has deleted_classes: an admin deletes classes by hand`);
    const transfers = migration.transferred_classes ?? [];
    assert(Array.isArray(transfers) && !transfers.some(transfer => transfer?.from_script !== undefined),
      `${where}migrations has transferred_classes with from_script: an admin transfers classes by hand`);
  }
}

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
  // `main` reaches an env too, but is never copied to the upload config.
  return { ...Object.fromEntries([...inherited, 'main'].filter(key => wrangler[key] !== undefined).map(key => [key, wrangler[key]])), ...own };
}

export const bindingNames = settings => {
  const names = resourceBindingNames(settings);
  if (settings.assets?.binding) names.add(settings.assets.binding);
  for (const name of Object.keys(settings.vars ?? {})) names.add(name);
  return names;
};

// Where a folder's config says `main` is, from the repo root.
const fromRoot = (folder, path) => (folder && typeof path === 'string' && !posix.isAbsolute(path) ? posix.join(folder, path) : path);

function validateSettings(settings, where, folder) {
  for (const key of ['workers_dev', 'preview_urls']) assert(settings[key] === false, `${where}${key} must be false`);
  assert(typeof settings.compatibility_date === 'string', `${where}compatibility_date is required`);
  assert(typeof settings.name === 'string' && /^[a-z0-9][a-z0-9-]{0,62}$/.test(settings.name), `${where}name is not a valid Worker name`);
  assert(typeof settings.account_id === 'string' && /^[a-f0-9]{32}$/.test(settings.account_id), `${where}account_id is missing or invalid`);
  insideRepo(fromRoot(folder, settings.main), `${where}main`);
  assert(!folder || !settings.assets, `${where}assets are not supported for a folder yet`);
  for (const key of bindingLists) assert(settings[key] === undefined || (Array.isArray(settings[key]) && settings[key].every(plain)), `${where}${key} must be a list of bindings`);
  for (const key of [...bindingObjects, 'vars']) assert(settings[key] === undefined || plain(settings[key]), `${where}${key} must be an object`);
  for (const [key, allowed] of Object.entries(nestedKeys)) {
    if (settings[key] === undefined) continue;
    assert(plain(settings[key]), `${where}${key} must be an object`);
    for (const inner of Object.keys(settings[key])) assert(allowed.includes(inner), `Unsupported key in wrangler.jsonc: ${where}${key}.${inner}`);
  }
  if (settings.assets) {
    // Without this, a request for a file never reaches the Worker's sign-in.
    assert(settings.assets.run_worker_first === true,
      `${where}assets: Cloudflare serves these files before the Worker runs, so they would skip the sign-in. Set ${where}assets.run_worker_first to true and hand them out from the Worker`);
    insideRepo(settings.assets.directory, `${where}assets.directory`);
  }
  if (settings.triggers) assert(Array.isArray(settings.triggers.crons) && settings.triggers.crons.every(cron => typeof cron === 'string' && cron), `${where}triggers.crons must be a list of schedules`);
  checkVarNames(settings.vars, '', where);
  checkBindings(settings, where);
  checkWorkflows(settings, where);
  checkMigrations(settings.migrations, where);
  assert(!(settings.d1_databases ?? []).some(database => database.migrations_dir !== undefined), `${where}d1_databases declares migrations_dir: D1 migrations are not applied by this runner yet, so remove it and apply them yourself`);
}

// The deploy token may not call the Workflows API, so a Worker with `workflows`
// is uploaded and put live as two steps, which register nothing.
export const hasWorkflows = settings => Boolean(settings.workflows?.length);
// What only registering a Workflow sets.
export const registrationKeys = ['limits', 'concurrency', 'schedules', 'default_retention', 'jurisdiction'];
const workflowKeys = ['binding', 'name', 'class_name', 'script_name', 'remote', ...registrationKeys];

function checkWorkflows(settings, where) {
  if (!hasWorkflows(settings)) return;
  assert(!settings.queues?.consumers?.length, `${where}queues.consumers cannot be used with workflows: the way such a Worker is deployed does not set consumers`);
  for (const entry of settings.workflows) {
    for (const key of Object.keys(entry)) assert(workflowKeys.includes(key), `Unsupported key in wrangler.jsonc: ${where}workflows.${key}`);
    assert(filled(entry.class_name), `${where}workflows ${entry.binding} needs class_name`);
  }
}

// The resource each binding reaches, as `kind:resource` with the binding's name.
// Ids and resource names are compared without case, as Cloudflare may read them.
// A class of the Worker's own, AI, images and the like are not a shared resource.
export function targetsOf(settings) {
  const targets = new Map();
  for (const [key, nameField, resourceField] of bindingKinds) {
    if (!resourceField) continue;
    for (const entry of entriesOf(settings, key)) {
      if (key === 'durable_objects.bindings') {
        if (entry.script_name) targets.set(`class:${entry.script_name}:${entry.class_name}`.toLowerCase(), entry.name);
      } else targets.set(`${key.split('.')[0]}:${entry[resourceField]}`.toLowerCase(), entry[nameField] ?? entry[resourceField]);
    }
  }
  return targets;
}

// Names the code sees, or that name code: case matters in these.
const exactFields = ['class_name', 'entrypoint'];

// The `previews` bindings of a pull request that main's `previews` lacks, by
// binding name. Every field counts.
export function previewsBeyond(previews, main) {
  const normal = (entry, nameField) => (plain(entry) ? Object.fromEntries(Object.entries(entry).map(([field, value]) =>
    [field, typeof value === 'string' && field !== nameField && !exactFields.includes(field) ? value.toLowerCase() : value])) : entry);
  return bindingKinds.flatMap(([key, nameField]) => {
    if (key === 'assets' || key === 'queues.consumers') return [];
    const name = nameField ?? 'binding';
    const granted = entriesOf(main, key).map(entry => normal(entry, name));
    return entriesOf(previews, key)
      .filter(entry => !granted.some(found => isDeepStrictEqual(found, normal(entry, name))))
      .map(entry => entry[name]);
  });
}

const previewKeys = [...bindingLists, ...bindingObjects, 'vars', 'observability', 'limits', 'placement'];

// What one Preview, shared by every pull request, may be given.
function checkPreviews(settings) {
  const { previews } = settings;
  const where = 'previews.';
  assert(plain(previews), 'staging needs a previews block in wrangler.jsonc');
  checkKeys(previews, where, previewKeys);
  for (const key of bindingLists) assert(previews[key] === undefined || (Array.isArray(previews[key]) && previews[key].every(plain)), `${where}${key} must be a list of bindings`);
  for (const key of [...bindingObjects, 'vars']) assert(previews[key] === undefined || plain(previews[key]), `${where}${key} must be an object`);
  for (const [key, allowed] of Object.entries(nestedKeys)) {
    for (const inner of Object.keys(previews[key] ?? {})) assert(allowed.includes(inner), `Unsupported key in wrangler.jsonc: ${where}${key}.${inner}`);
  }
  assert(!previews.queues?.consumers, `${where}queues.consumers is not allowed: a Preview would take production's messages`);
  checkVarNames(previews.vars, '', where);
  checkBindings(previews, where);
  assert(!(previews.d1_databases ?? []).some(database => database.migrations_dir !== undefined), `${where}d1_databases declares migrations_dir: D1 migrations are not applied by this runner`);
  const production = targetsOf(settings);
  production.set(`services:${settings.name}`.toLowerCase(), settings.name);
  for (const [target, name] of targetsOf(previews)) {
    assert(!production.has(target), `previews binding ${name} reaches the same ${target.split(':')[0]} resource as production`);
  }
}

// An assets folder is published, so it may hold no source of any Worker here,
// no dependencies and no dot folders such as .git.
function checkAssetsFolder(settings, mains, where) {
  if (!settings.assets) return;
  const directory = insideRepo(settings.assets.directory, `${where}assets.directory`);
  const holdsSource = directory === 'src' || mains.some(main => posix.dirname(main) === directory || main.startsWith(`${directory}/`));
  assert(!holdsSource && !directory.split('/').some(part => part.startsWith('.') || part === 'node_modules'),
    `${where}assets.directory must be a folder of its own, such as public: publishing source, dependencies or .git would give them away`);
}

export function plan(payload, { pkg, wrangler }) {
  const request = validatePayload(payload);
  assert(plain(pkg) && /^pnpm@\d+\.\d+\.\d+(?:\+sha\d+\.[a-f0-9]+)?$/.test(pkg.packageManager ?? ''), 'Pin pnpm in package.json packageManager');
  const wrangler_version = pkg.devDependencies?.wrangler ?? pkg.dependencies?.wrangler;
  assert(typeof wrangler_version === 'string' && /^\d+\.\d+\.\d+$/.test(wrangler_version), 'Pin an exact Wrangler version in package.json');
  assert(atLeast(wrangler_version, minimumWrangler), `Pin Wrangler ${minimumWrangler.join('.')} or later in package.json`);
  assert(typeof pkg.scripts?.['check:deploy'] === 'string', 'Provide a check:deploy script in package.json');
  assert(plain(wrangler), 'wrangler.jsonc must hold an object');

  const top = ['$schema', 'name', 'main', 'env', ...copied, ...(request.staging ? ['previews'] : [])];
  checkKeys(wrangler, '', top);
  assert(!request.staging || (wrangler.main !== undefined && wrangler.env === undefined), 'staging needs a single Worker: a top-level main and no env');
  assert(!request.staging || !wrangler.assets, 'assets are not supported with staging yet: the Preview would run without them');
  let targets;
  // A folder may keep a local Worker at the top and the real one in env.production.
  if (request.folder && wrangler.main !== undefined && plain(wrangler.env?.production)) {
    for (const [env, own] of Object.entries(wrangler.env)) {
      assert(plain(own), 'Invalid env in wrangler.jsonc');
      checkKeys(own, `env.${env}.`, ['name', 'main', ...copied]);
    }
    assert(wrangler.env.production.name !== undefined, 'env.production needs its own name');
    targets = ['production'];
  } else if (wrangler.main !== undefined) {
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
    validateSettings(settings, where, request.folder);
    if (request.staging) checkPreviews(settings);
    assertNoStagingKeyNames([...bindingNames(settings), ...bindingNames(settings.previews ?? {}), ...settings.secrets?.required ?? []]);
    // Only these names are then taken from Infisical, so none arrives by surprise.
    if (request.project_slug && (request.folder || request.staging)) {
      const required = settings.secrets?.required;
      assert(Array.isArray(required) && required.length && required.every(filled),
        `${where}secrets.required must list the secrets when project_slug is used with a folder or staging`);
    }
    account_id ??= settings.account_id;
    assert(settings.account_id === account_id, `${where}account_id differs: all Workers of one repo use one account`);
    return { worker: settings.name, env, crons: settings.triggers ? [...settings.triggers.crons] : null };
  });
  assert(new Set(deployments.map(d => d.worker)).size === deployments.length, 'Worker names must be distinct');
  const mains = targets.map(env => posix.normalize(settingsFor(wrangler, env).main));
  for (const env of targets) checkAssetsFolder(settingsFor(wrangler, env), mains, env === null ? '' : `env.${env}.`);
  return {
    repo: request.repo, sha: request.sha, account_id, deployments, wrangler_version, infisical_project_slug: request.project_slug,
    ...(request.folder ? { folder: request.folder, watch: request.watch } : {}),
    ...(request.staging ? { staging: true } : {}),
    ...(request.pr_number ? { pr_number: request.pr_number } : {}),
  };
}

// The only config the upload ever sees. `main` and the assets folder point into
// the built artifact; nothing from the repo is read by the upload.
export function uploadConfig(wrangler, deployment) {
  const settings = settingsFor(wrangler, deployment.env);
  const result = { name: settings.name, main: `bundle/${entryName(settings.main)}`, no_bundle: true };
  for (const key of copied) if (settings[key] !== undefined) result[key] = structuredClone(settings[key]);
  if (result.assets) result.assets.directory = 'assets';
  if (hasWorkflows(result)) bindWorkflows(result);
  return result;
}

// Named under `workflows`, Wrangler asks the Workflows API about each one before
// uploading. As `unsafe` bindings it sends the same binding and asks nothing.
// Only the runner writes `unsafe`: a repo's config may not hold it.
function bindWorkflows(config) {
  config.unsafe = {
    bindings: config.workflows.map(({ binding, name, class_name, script_name }) => ({
      type: 'workflow', name: binding, workflow_name: name, class_name, ...(script_name ? { script_name } : {}),
    })),
  };
  delete config.workflows;
  // `wrangler deploy` switches observability off when it is left out; going live
  // in two steps only sets what the config names.
  config.observability ??= { enabled: false };
}

// What `wrangler preview` is given. Its bindings come from `previews` alone, and
// nothing of production's is written beside them.
export function previewConfig(wrangler, deployment) {
  const settings = settingsFor(wrangler, deployment.env);
  const result = { name: settings.name, main: `bundle/${entryName(settings.main)}`, no_bundle: true };
  for (const key of ['account_id', 'compatibility_date', 'compatibility_flags', 'workers_dev', 'preview_urls', 'upload_source_maps', 'observability', 'limits', 'placement', 'migrations', 'previews']) {
    if (settings[key] !== undefined) result[key] = structuredClone(settings[key]);
  }
  return result;
}
