import { isDeepStrictEqual } from 'node:util';
import { assert, validateStaticWorkerSource, behaviorKeys, bindingKeys, dispatchRoute, dispatchTarget, nonemptyValues, omittedSourceSettings, previewSettings, sameBehaviorValue, sourceEnvironment, validateDispatch, validateRateLimits, validateWorkerBehavior } from './config.mjs';
import { workflowOnMain } from './shared-preview.mjs';

const keepsSecrets = wrangler => wrangler?.env?.production?.secrets?.required?.length;
const needsPreviews = 'dev needs a previews block when production keeps secrets on the Worker';
const noPlainVars = source => source.vars === undefined || (source.vars && typeof source.vars === 'object' && !Array.isArray(source.vars) && Object.keys(source.vars).length === 0);
const behavior = source => Object.fromEntries(behaviorKeys.filter(key => source[key] !== undefined).map(key => [key, source[key]]));

async function fileAtCommit(payload, github, name) {
  const file = await github(`/repos/${payload.repo}/contents/${name}?ref=${payload.sha}`);
  assert(file?.type === 'file' && file.encoding === 'base64' && typeof file.content === 'string' && file.size > 0 && file.size <= 100000, `Missing or oversized source ${name}`);
  const raw = Buffer.from(file.content.replaceAll('\n', ''), 'base64');
  assert(raw.length === file.size, `Source ${name} size mismatch`);
  return raw.toString('utf8');
}

function submoduleEntries(text) {
  const entries = [];
  let current;
  for (const line of text.split(/\r?\n/)) {
    const value = line.trim();
    if (!value || value.startsWith('#') || value.startsWith(';')) continue;
    if (value.startsWith('[')) {
      assert(/^\[submodule "[^"\r\n]+"\]$/.test(value), 'Invalid source .gitmodules section');
      if (current) entries.push(current);
      current = {};
      continue;
    }
    assert(current, 'Invalid source .gitmodules entry');
    const setting = /^([A-Za-z][A-Za-z0-9]*)\s*=\s*(\S+)\s*$/.exec(value);
    assert(setting, 'Invalid source .gitmodules setting');
    if (setting[1] === 'path' || setting[1] === 'url') {
      assert(current[setting[1]] === undefined, 'Duplicate source .gitmodules setting');
      current[setting[1]] = setting[2];
    }
  }
  if (current) entries.push(current);
  return entries.map(({ path, url }) => {
    assert(typeof path === 'string' && /^[A-Za-z0-9_.-]+(?:\/[A-Za-z0-9_.-]+)*$/.test(path) && !path.split('/').includes('..'), 'Invalid source submodule path');
    const match = /^(?:git@github\.com:|https:\/\/github\.com\/)Lascade-Co\/([A-Za-z0-9_.-]+?)(?:\.git)?$/.exec(url ?? '');
    assert(match && match[1] !== '.' && match[1] !== '..', 'Submodules must use same-organization GitHub URLs');
    return { path, repo: match[1] };
  });
}

async function assertGitlink(payload, github, rootTree, path) {
  let tree = rootTree;
  const parts = path.split('/');
  for (const [index, part] of parts.entries()) {
    const entry = tree.tree.find(item => item.path === part);
    assert(entry, 'Source .gitmodules path is not a pinned submodule');
    if (index === parts.length - 1) {
      assert(entry.mode === '160000' && entry.type === 'commit', 'Source .gitmodules path is not a pinned submodule');
    } else {
      assert(entry.type === 'tree' && /^[a-f0-9]{40}$/.test(entry.sha), 'Invalid source submodule parent');
      tree = await github(`/repos/${payload.repo}/git/trees/${entry.sha}`);
      assert(Array.isArray(tree?.tree) && tree.truncated !== true, 'Invalid source submodule parent tree');
    }
  }
}

// These checked-in files are read at the exact commit in the dispatch. They
// contain the Worker destination and package tooling; no deploy manifest exists.
export async function fetchSourceFiles(payload, github) {
  validateDispatch(payload);
  const [pkgText, wranglerText, commit] = await Promise.all([
    fileAtCommit(payload, github, 'package.json'),
    fileAtCommit(payload, github, 'wrangler.jsonc'),
    github(`/repos/${payload.repo}/git/commits/${payload.sha}`),
  ]);
  assert(/^[a-f0-9]{40}$/.test(commit?.tree?.sha ?? ''), 'Invalid source commit tree');
  const rootTree = await github(`/repos/${payload.repo}/git/trees/${commit.tree.sha}`);
  assert(Array.isArray(rootTree?.tree) && rootTree.truncated !== true, 'Invalid source tree');
  const gitmodules = rootTree.tree.find(entry => entry.path === '.gitmodules');
  assert(!gitmodules || (gitmodules.type === 'blob' && gitmodules.mode === '100644'), 'Invalid source .gitmodules');
  const entries = gitmodules ? submoduleEntries(await fileAtCommit(payload, github, '.gitmodules')) : [];
  await Promise.all(entries.map(entry => assertGitlink(payload, github, rootTree, entry.path)));
  const submodule_repos = [...new Set(entries.map(entry => entry.repo))];
  // The source Wrangler file must use the JSON subset of JSONC. All supported
  // apps already do; rejecting comments avoids a hand-written lossy parser.
  try { return { pkg: JSON.parse(pkgText), wrangler: JSON.parse(wranglerText), submodule_repos }; }
  catch { throw new Error('Source package.json or wrangler.jsonc is not valid JSON'); }
}

export function projectFromSource(payload, { pkg, wrangler, submodule_repos }, values) {
  validateDispatch(payload);
  assert(pkg && typeof pkg === 'object' && wrangler && typeof wrangler === 'object', 'Missing source package or Wrangler configuration');
  const omitted_settings = omittedSourceSettings(wrangler);
  wrangler = { ...wrangler, previews: previewSettings(wrangler.previews) };
  const manager = /^((?:pnpm|npm|yarn))@[0-9]+\.[0-9]+\.[0-9]+(?:\+sha[0-9]+\.[a-f0-9]+)?$/.exec(pkg.packageManager ?? '')?.[1];
  assert(manager, 'Pin packageManager in source package.json');
  const wranglerVersion = pkg.devDependencies?.wrangler ?? pkg.dependencies?.wrangler;
  assert(typeof wranglerVersion === 'string' && /^[0-9]+\.[0-9]+\.[0-9]+$/.test(wranglerVersion), 'Pin an exact Wrangler version in package.json');
  assert(typeof pkg.scripts?.['check:deploy'] === 'string' && typeof pkg.scripts?.['build:vinext'] === 'string', 'Provide check:deploy and build:vinext scripts');
  assert(Array.isArray(submodule_repos) && submodule_repos.every(x => /^[A-Za-z0-9_.-]+$/.test(x)), 'Invalid source submodule repositories');
  const keys = Object.keys(nonemptyValues(values));
  const build = keys.filter(k => k.startsWith('NEXT_PUBLIC_'));
  const runtime = keys.filter(k => !k.startsWith('NEXT_PUBLIC_'));
  const topName = wrangler.name, topAccount = wrangler.account_id;
  assert(typeof topName === 'string' && typeof topAccount === 'string', 'Source Wrangler must declare Worker and account');
  const nativePreview = wrangler.previews !== undefined;
  const target = dispatchTarget(payload);
  // The previews block is each repository's runner-side opt-in to PR Previews.
  assert(!['pr', 'shared'].includes(target) || nativePreview, 'PR Previews require a native previews block in the source Wrangler configuration');
  const required = payload.project_slug ? undefined : wrangler.env?.[sourceEnvironment(target)]?.secrets?.required;
  if (!payload.project_slug && target !== 'production' && keepsSecrets(wrangler)) {
    assert(nativePreview, needsPreviews);
    console.warn('Staging has no access to secrets kept on the production Worker. Supply separate staging values through project_slug if needed');
  }
  const productionBehavior = behavior(wrangler);
  validateRateLimits(wrangler.ratelimits);
  validateWorkerBehavior(productionBehavior);
  if (nativePreview) {
    assert(wrangler.previews && typeof wrangler.previews === 'object' && !Array.isArray(wrangler.previews), 'Source previews must be an object');
    assert(noPlainVars(wrangler) && noPlainVars(wrangler.previews), 'Native Preview source must not declare plaintext vars; use Infisical');
    validateRateLimits(wrangler.previews.ratelimits);
    validateWorkerBehavior(behavior(wrangler.previews));
    const [major, minor] = wranglerVersion.split('.').map(Number);
    assert(major > 4 || (major === 4 && minor >= 135), 'Native Previews require Wrangler 4.135.0 or later');
  }
  const static_worker = validateStaticWorkerSource(wrangler.env?.static, topName);
  const environments = {};
  for (const [envName, infisical_env] of [['staging', 'staging'], ['production', 'prod']]) {
    const source = wrangler.env?.[envName];
    if (!source) continue;
    if (nativePreview) assert(noPlainVars(source), 'Native Preview source environments must not declare plaintext vars; use Infisical');
    validateRateLimits(source.ratelimits);
    validateWorkerBehavior(behavior(source));
    assert(source.name === topName && (source.account_id ?? topAccount) === topAccount, 'All source environments must target the same Worker and account');
    const bindings = Object.fromEntries(bindingKeys.filter(key => source[key] !== undefined).map(key => [key, source[key]]));
    const deployment_behavior = { ...productionBehavior, ...behavior(source) };
    environments[envName] = { infisical_env, infisical_path: '/', bindings, deployment_behavior };
  }
  assert(environments[sourceEnvironment(target)], `Source Wrangler has no ${sourceEnvironment(target)} environment`);
  if ([productionBehavior, ...Object.values(environments).map(environment => environment.deployment_behavior), behavior(wrangler.previews ?? {})].some(settings => Object.keys(settings).length > 0)) {
    const [major, minor] = wranglerVersion.split('.').map(Number);
    assert(major > 4 || (major === 4 && minor >= 107), 'Worker cache and entrypoint configuration requires Wrangler 4.107.0 or later');
  }
  if (nativePreview) {
    assert(environments.staging && environments.production, 'Native Previews require staging and production source environments for Vinext builds');
    for (const key of behaviorKeys) assert(sameBehaviorValue(key, environments.production.deployment_behavior[key], productionBehavior[key]), `Native production ${key} must match the top-level source configuration`);
    assert(sameBehaviorValue('exports', environments.staging.deployment_behavior.exports, productionBehavior.exports), 'Native staging exports must match shared top-level Worker exports');
    assert(sameBehaviorValue('cache', environments.staging.deployment_behavior.cache, wrangler.previews.cache), 'Native staging cache must match previews.cache');
    const previewBindings = Object.fromEntries(bindingKeys.filter(key => wrangler.previews[key] !== undefined).map(key => [key, wrangler.previews[key]]));
    const productionBindings = Object.fromEntries(bindingKeys.filter(key => wrangler[key] !== undefined).map(key => [key, wrangler[key]]));
    assert(Object.keys(wrangler.previews).every(key => bindingKeys.includes(key) || ['vars', 'compatibility_date', 'compatibility_flags', 'observability', 'limits', 'placement', 'cache'].includes(key)), 'Unsupported native Preview configuration');
    environments.staging.bindings = previewBindings;
    environments.production.bindings = productionBindings;
  }
  return {
    account_id: topAccount, worker_name: topName, node_version: '24',
    asset_binding: wrangler.assets?.binding ?? 'ASSETS',
    package_manager: manager, wrangler_version: wranglerVersion,
    working_directory: '.', bundle_directory: 'dist', generated_config: 'dist/server/wrangler.json',
    build_script: 'build:vinext', check_scripts: ['check:deploy'], submodule_repos,
    ...(omitted_settings.length ? { omitted_settings } : {}),
    build_variables: build, runtime_secrets: runtime,
    ...(required !== undefined ? { kept_secrets: required } : {}),
    preview_mode: nativePreview ? 'native' : 'alias', preview_name: nativePreview ? target === 'pr' ? `pr-${payload.pr_number}` : target === 'shared' ? 'staging' : 'stg' : undefined,
    preview_config: nativePreview ? wrangler.previews : undefined,
    environments,
    ...(static_worker ? { static_worker } : {}),
  };
}

// Deleting a closed PR's Preview needs only its Worker, account and Wrangler
// pin, read from the PR's base commit (a PR Preview always uses its base's
// Worker). It does not require a previews block: a missing Preview is a no-op.
export function cleanupPlan(payload, { pkg, wrangler }) {
  const { owner, repo_name, pr_number } = validateDispatch(payload);
  assert(dispatchRoute(payload) === 'cleanup', 'Preview cleanup runs only for closed pull requests');
  assert(wrangler && /^[a-f0-9]{32}$/.test(wrangler.account_id) && /^[a-z0-9][a-z0-9-]{0,62}$/.test(wrangler.name), 'Project must register a valid account and Worker');
  const wrangler_version = pkg?.devDependencies?.wrangler ?? pkg?.dependencies?.wrangler;
  assert(typeof wrangler_version === 'string' && /^[0-9]+\.[0-9]+\.[0-9]+$/.test(wrangler_version), 'Pin an exact Wrangler version in package.json');
  const [major, minor] = wrangler_version.split('.').map(Number);
  assert(major > 4 || (major === 4 && minor >= 135), 'Deleting a native Preview requires Wrangler 4.135.0 or later');
  return {
    repo: payload.repo, branch: payload.branch, sha: payload.sha, owner, repo_name, target: 'pr', pr_number,
    project: { account_id: wrangler.account_id, worker_name: wrangler.name, wrangler_version, preview_mode: 'native', preview_name: `pr-${pr_number}`, runtime_secrets: [] },
  };
}

// Trust a PR's base only on a branch the runner deploys from. Any other base
// (a stacked PR, or a branch pushed with another Worker) is refused, so a PR
// cannot choose the wrangler.jsonc its Preview is checked against.
function assertTrustedBase(pull, repo) {
  assert(pull && /^[a-f0-9]{40}$/.test(pull.base?.sha ?? '') && pull.base.repo?.full_name === repo, 'Invalid pull request base');
  assert(['main', 'dev'].includes(pull.base.ref), 'PR previews require a base branch of main or dev');
}

async function pullWithBase(repo, pr_number, github) {
  const pull = await github(`/repos/${repo}/pulls/${pr_number}`);
  assertTrustedBase(pull, repo);
  return pull;
}

// A PR Preview may only publish onto the Worker and account its base branch
// deploys to; a PR cannot redirect its upload by editing wrangler.jsonc.
export async function assertBaseWorker(plan, github) {
  const number = plan?.target === 'shared' ? plan.shown_pr : plan?.pr_number;
  assert(['pr', 'shared'].includes(plan?.target) && Number.isInteger(number), 'Base Worker check is only for PR Previews');
  const pull = await pullWithBase(plan.repo, number, github);
  let wrangler;
  try { wrangler = JSON.parse(await fileAtCommit({ repo: plan.repo, sha: pull.base.sha }, github, 'wrangler.jsonc')); }
  catch (error) { throw error instanceof SyntaxError ? new Error('Base branch wrangler.jsonc is not valid JSON') : error; }
  assert(wrangler?.name === plan.project.worker_name && wrangler.account_id === plan.project.account_id, 'A PR Preview must use the Worker and account its base branch deploys to');
  await assertGrantedByMain(plan, github);
}

export const mainHead = async (repo, github) => (await github(`/repos/${repo}/commits/main`)).sha;

// The bindings of a `previews` block that main's block does not have exactly as
// written, as `name (kind)`. A shape this does not know is never granted.
export function previewBindingsBeyond(previews, main) {
  const isObject = value => value !== null && typeof value === 'object' && !Array.isArray(value);
  const entriesOf = (settings, key) => {
    const value = settings?.[key];
    if (value === undefined) return [];
    if (Array.isArray(value)) return value;
    // durable_objects and queues hold their lists one level down.
    if (['durable_objects', 'queues'].includes(key) && isObject(value)) return Object.values(value).flatMap(list => list);
    return [value];
  };
  return bindingKeys.flatMap(key => {
    const granted = entriesOf(main, key);
    return entriesOf(previews, key).filter(entry => !granted.some(found => isDeepStrictEqual(found, entry)))
      .map(entry => `${entry?.binding ?? entry?.name ?? 'one without a name'} (${key})`);
  });
}

// wrangler.jsonc at main's head, or undefined when main has none. The plan's Worker
// and account must be the ones it names.
async function wranglerOnMain({ repo, project }, github) {
  const sha = await mainHead(repo, github);
  let main;
  try { main = JSON.parse(await fileAtCommit({ repo, sha }, github, 'wrangler.jsonc')); }
  catch (error) {
    if (error instanceof SyntaxError) throw new Error('wrangler.jsonc on main is not valid JSON');
    if (/^API request failed \(404\)/.test(error.message)) return undefined;
    throw error;
  }
  assert(main?.name === project.worker_name && main.account_id === project.account_id, 'The Worker and account must be the Worker name and account_id in wrangler.jsonc on main. To change them, merge that to main first');
  return main;
}

// Pull requests and dev deploy to the Worker that main names, with bindings that
// main has: a Preview is held to `previews` there, dev's legacy upload, which has
// no such block, to `env.staging`.
export async function assertGrantedByMain(plan, github) {
  const main = await wranglerOnMain(plan, github);
  const native = plan.project.preview_mode === 'native';
  if (!native && !plan.infisical_project_slug) assert(!keepsSecrets(main), needsPreviews);
  const granted = native ? main?.previews : main?.env?.staging;
  const beyond = previewBindingsBeyond(native ? plan.project.preview_config : plan.project.environments.staging.bindings, granted);
  assert(beyond.length === 0 || !native || granted, `No Preview: main has no previews block yet. Merge the block to main first, in a pull request without pr_previews: true; pull requests get Previews from then on`);
  assert(beyond.length === 0, `No Preview: preview binding(s) not in ${native ? 'previews' : 'env.staging'} on main as written here: ${beyond.join(', ')}. Merge that change to main on its own first, then update this branch from main. If main has changed them since, updating the branch is enough`);
}

// What a staging Worker needs to know of a site, from wrangler.jsonc on main, or
// undefined when main has none.
export async function siteOnMain(repo, github) {
  let main;
  try { main = JSON.parse(await fileAtCommit({ repo, sha: await mainHead(repo, github) }, github, 'wrangler.jsonc')); }
  catch (error) {
    if (/^API request failed \(404\)/.test(error.message)) return undefined;
    throw error instanceof SyntaxError ? new Error('wrangler.jsonc on main is not valid JSON') : error;
  }
  assert(/^[a-f0-9]{32}$/.test(main?.account_id ?? '') && /^[a-z0-9][a-z0-9-]{0,62}$/.test(main.name ?? ''), 'wrangler.jsonc on main must name a valid account and Worker');
  const live = key => main.env?.production?.[key] ?? main[key];
  return { account_id: main.account_id, worker: main.name, previews: main.previews, addresses_off: live('workers_dev') === false && live('preview_urls') === false };
}

// The project slug says whose secrets are read, so it must be one that a workflow
// on main itself names, not only one that the request names.
export async function assertProjectSlugOnMain(repo, sha, slug, github) {
  const line = new RegExp(`^\\s*project_slug:\\s*(['"]?)${slug}\\1\\s*(#.*)?$`, 'm');
  if (await workflowOnMain(repo, sha, [line], github)) return;
  throw new Error(`project_slug: ${slug} is not written in any workflow file on main, so it is not used. Add that line to the caller's workflow and merge it, without the workflow's push trigger if main must not deploy yet`);
}

// A closed-PR cleanup. A reopened PR is a quiet no-op before anything else is
// read or checked: its reopen dispatch owns the Preview. Otherwise the dispatch
// must be the closed PR's own last head from this repository, the base must be
// main or dev, and the Worker comes from the base commit and must be main's.
export async function resolveCleanup(payload, github) {
  const { pr_number } = validateDispatch(payload);
  assert(dispatchRoute(payload) === 'cleanup', 'Preview cleanup runs only for closed pull requests');
  const pull = await github(`/repos/${payload.repo}/pulls/${pr_number}`);
  if (pull?.state === 'open') return { reopened: true };
  assertTrustedBase(pull, payload.repo);
  assert(pull.head?.sha === payload.sha && pull.head?.repo?.full_name === payload.repo, 'Cleanup dispatch is not the closed pull request head');
  const source = await fetchSourceFiles({ ...payload, sha: pull.base.sha }, github);
  const plan = cleanupPlan(payload, source);
  await wranglerOnMain(plan, github);
  return { reopened: false, plan };
}
