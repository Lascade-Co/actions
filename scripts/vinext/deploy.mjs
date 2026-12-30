import { cpSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join, dirname } from 'node:path';
import { tmpdir } from 'node:os';
import { randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { assert, stagingKeyNames, staticWorkerName, warnDroppedVars } from './config.mjs';
import { deployStaticWorker, validateStaticWorker } from './static-worker.mjs';
import { readSecrets, selectValues, validateBundle, validateD1Migrations, run } from './build.mjs';
import { assertBaseWorker, assertGrantedByMain } from './source.mjs';
import { address, hasStaleSecrets, isOutrun, isShowable, notFound, previewName, pullOf, readPreview, runTag, shownMessage, workflowOnMain } from './shared-preview.mjs';
import { stagingAccess, stagingAccessNames, usesStagingAccess, wrapEntry } from './staging-access.mjs';

export async function request(url, token, options = {}) {
  const response = await fetch(url, {
    ...options,
    headers: { Authorization: `Bearer ${token}`, Accept: 'application/json', 'Content-Type': 'application/json', ...options.headers },
    signal: AbortSignal.any([AbortSignal.timeout(30000), ...(options.signal ? [options.signal] : [])]),
  });
  assert(response.ok, `API request failed (${response.status}) at ${new URL(url).pathname}`);
  const body = await response.json();
  assert(body.success !== false, `Cloudflare rejected request at ${new URL(url).pathname}`);
  return body;
}

export async function isCurrent(plan, github) {
  if (plan.target === 'pr') {
    // A newer push to the PR, closing it, or converting it to a draft all
    // supersede this request. A head outside this repository is never current.
    assert(Number.isInteger(plan.pr_number) && plan.pr_number >= 1 && plan.pr_number <= 9999999, 'Invalid pull request number');
    const pull = await github(`/repos/${plan.repo}/pulls/${plan.pr_number}`);
    return pull?.state === 'open' && pull.draft === false && pull.head?.sha === plan.sha && pull.head?.repo?.full_name === plan.repo;
  }
  if (plan.target === 'shared' && plan.shown_pr) return isShowable(await pullOf(plan.repo, plan.shown_pr, github), plan.repo, plan.sha);
  const branch = await github(`/repos/${plan.repo}/commits/${plan.branch}`);
  return branch.sha === plan.sha;
}

export function cloudflareEnvironment(plan, env) {
  const childEnv = { ...env, CLOUDFLARE_ACCOUNT_ID: plan.project.account_id, WRANGLER_SEND_METRICS: 'false', CI: 'true' };
  for (const key of Object.keys(childEnv)) if (key === 'CLOUDFLARE_ENV' || key === 'GH_TOKEN' || key === 'GITHUB_TOKEN' || key.startsWith('INFISICAL_') || stagingAccessNames.includes(key) || plan.project.runtime_secrets.includes(key)) delete childEnv[key];
  for (const name of plan.project.kept_secrets ?? []) delete childEnv[name];
  return childEnv;
}

export function applyD1Migrations(plan, { bundleRoot, wranglerBin, env, execute }) {
  const databases = validateD1Migrations(bundleRoot, plan);
  // Defence in depth: prepare already refuses PR plans with configured migrations.
  assert(!['pr', 'shared'].includes(plan.target) || databases.length === 0, 'PR Previews cannot apply D1 migrations');
  if (!databases.length) return false;
  const directory = mkdtempSync(join(tmpdir(), 'vinext-d1-migrations-'));
  try {
    const config = {
      name: plan.project.worker_name,
      account_id: plan.project.account_id,
      d1_databases: databases.map((database, index) => {
        const migrationDirectory = `migrations-${index + 1}`;
        cpSync(join(bundleRoot, database.directory), join(directory, migrationDirectory), { recursive: true, dereference: false });
        return {
          binding: database.binding,
          database_name: database.database_name,
          database_id: database.database_id,
          ...(database.migrations_table === undefined ? {} : { migrations_table: database.migrations_table }),
          migrations_dir: migrationDirectory,
        };
      }),
    };
    const configPath = join(directory, 'wrangler.json');
    writeFileSync(configPath, JSON.stringify(config), { mode: 0o600, flag: 'wx' });
    const childEnv = cloudflareEnvironment(plan, env);
    for (const database of config.d1_databases) {
      execute(process.execPath, [wranglerBin, 'd1', 'migrations', 'apply', database.binding, '--remote', '--config', configPath], { cwd: directory, env: childEnv });
    }
    return true;
  } finally { rmSync(directory, { recursive: true, force: true }); }
}

export function assertSecretBindings(bindings, names) {
  assert(Array.isArray(bindings), 'Missing remote version bindings');
  const secrets = bindings.filter(b => b.type === 'secret_text' || b.type === 'secret_key');
  assert(secrets.every(b => names.includes(b.name)), 'Unexpected remote secrets would be inherited; review their removal before deploying');
}

export function assertRequiredSecretBindings(bindings, names) {
  assertSecretBindings(bindings, names);
  assert(names.every(name => bindings.some(binding => binding.name === name && binding.type === 'secret_text')), 'Deployed Worker is missing a required runtime secret');
}

export function newest(versions, alias) {
  assert(Array.isArray(versions) && versions.every(v => typeof v.id === 'string' && Number.isFinite(Date.parse(v.metadata?.created_on))), 'Invalid version metadata');
  return versions.filter(v => alias === undefined || v.annotations?.['workers/alias'] === alias)
    .sort((a, b) => Date.parse(b.metadata.created_on) - Date.parse(a.metadata.created_on))[0];
}

export async function listVersions(cloudflare, workerPath) {
  const versions = [];
  const seen = new Set();
  for (let page = 1; page <= 1000; page++) {
    const { items } = await cloudflare(`${workerPath}/versions?per_page=100&page=${page}`);
    assert(Array.isArray(items), 'Invalid version list');
    if (!items.length) return versions;
    for (const item of items) {
      assert(typeof item.id === 'string' && !seen.has(item.id), 'Version pagination repeated an ID; retry after concurrent uploads finish');
      seen.add(item.id);
      versions.push(item);
    }
  }
  throw new Error('Version history exceeded the pagination limit');
}

// A PR Preview plan is always a native Preview named exactly pr-<number>.
export function assertPullRequestPlan(plan) {
  assert(plan?.target === 'pr' && Number.isInteger(plan.pr_number) && plan.pr_number >= 1 && plan.pr_number <= 9999999 &&
    plan.project?.preview_mode === 'native' && plan.project.preview_name === `pr-${plan.pr_number}`, 'Invalid PR Preview plan');
}

// Explicit per target: only `production` ever runs `wrangler deploy`. A new Preview
// takes the Worker's Preview base settings only with `baseConfig`.
export function deploymentArgs(plan, configPath, secretsPath, tag, { baseConfig = false } = {}) {
  let command, label = plan.branch, nativePreview = false, message;
  if (plan.target === 'production') {
    command = ['deploy'];
  } else if (plan.target === 'staging') {
    nativePreview = plan.project.preview_mode === 'native';
    command = nativePreview ? ['preview', '--name', plan.project.preview_name] : ['versions', 'upload', '--preview-alias', 'dev'];
  } else if (plan.target === 'pr') {
    assertPullRequestPlan(plan);
    nativePreview = true;
    command = ['preview', '--name', plan.project.preview_name];
    // The head branch is caller-chosen text; the PR number identifies it.
    label = `pr #${plan.pr_number}`;
  } else if (plan.target === 'shared') {
    assert(plan.project?.preview_mode === 'native' && plan.project.preview_name === previewName, 'Invalid shared staging Preview plan');
    nativePreview = true;
    command = ['preview', '--name', previewName];
    message = shownMessage(plan.repo, plan.sha, plan.shown_pr);
  } else {
    throw new Error('Unsupported deployment target');
  }
  return [
    ...command,
    '--config', configPath, '--secrets-file', secretsPath, '--tag', tag,
    '--message', message ?? `${plan.repo}@${plan.sha} (${label})`,
    ...(nativePreview ? ['--json', ...(baseConfig ? [] : ['--ignore-base-config'])] : []),
  ];
}

export async function activeOrUndefined(cloudflare, workerPath) {
  try {
    const result = await cloudflare(`${workerPath}/deployments`);
    assert(Array.isArray(result.deployments), 'Invalid production deployment list');
    return result.deployments[0];
  } catch (error) {
    if (/^API request failed \(404\)/.test(error.message)) return undefined;
    throw error;
  }
}

function checkKeptSecrets(plan, bindings) {
  for (const name of plan.project.kept_secrets ?? []) {
    assert(bindings.some(binding => binding.type === 'secret_text' && binding.name === name),
      `Production Worker is missing required secret ${name}. Set it on the Worker before deploying`);
  }
}

async function checkVersions(plan, cloudflare, workerPath, latest, before, config) {
  const active = new Set(before.versions.map(version => version.version_id));
  const liveBindings = [];
  for (const id of new Set([latest.id, ...active])) {
    const version = await cloudflare(`${workerPath}/versions/${id}`);
    const bindings = version.resources?.bindings;
    assertSecretBindings(bindings, config.secrets.required);
    if (id === latest.id) checkKeptSecrets(plan, bindings);
    if (active.has(id)) liveBindings.push(...bindings);
  }
  if (plan.target === 'production') warnDroppedVars(liveBindings, config.vars);
}

// `key`: the staging Worker has a key of its own, which a new Preview takes from the
// Preview base settings.
export async function deployNative(plan, { config, configPath, secrets, previewSecrets, key = false, wranglerBin, env, execute, github, cloudflare, pause, beforeApp, runId, previewUrl }) {
  // Staging (stg), PR and shared Previews never change the active production deployment.
  const nativePreview = ['staging', 'pr', 'shared'].includes(plan.target);
  const workerPath = `/accounts/${plan.project.account_id}/workers/scripts/${plan.project.worker_name}`;
  const before = await activeOrUndefined(cloudflare, workerPath);
  if (plan.target === 'production' && !before) checkKeptSecrets(plan, []);
  if (plan.target === 'production' && before) {
    const versions = await listVersions(cloudflare, workerPath);
    const latest = newest(versions);
    assert(latest, 'Existing Worker has no version history');
    await checkVersions(plan, cloudflare, workerPath, latest, before, config);
  }
  const directory = mkdtempSync(join(tmpdir(), 'vinext-secrets-'));
  try {
    const secretsPath = join(directory, 'secrets.json');
    writeFileSync(secretsPath, JSON.stringify(secrets), { mode: 0o600, flag: 'wx' });
    // A PR head branch may be long or contain `/`; the PR number is a safe tag.
    const tag = plan.target === 'shared' ? runTag(runId, randomUUID()) : `${plan.target === 'pr' ? `pr-${plan.pr_number}` : plan.branch}-${randomUUID()}`;
    const childEnv = cloudflareEnvironment(plan, env);
    const args = deploymentArgs(plan, configPath, secretsPath, tag, { baseConfig: key });
    if (!await beforeApp(childEnv)) return { state: 'superseded' };
    execute(process.execPath, [wranglerBin, ...args], {
      cwd: dirname(configPath), env: childEnv,
      ...(nativePreview ? { stdio: ['ignore', 'ignore', 'inherit'] } : {}),
    });
    const after = await activeOrUndefined(cloudflare, workerPath);
    if (nativePreview) {
      const previewPath = `/accounts/${plan.project.account_id}/workers/workers/${plan.project.worker_name}/previews/${encodeURIComponent(plan.project.preview_name)}`;
      let preview, deployment;
      // With a key the Preview is always a new one, whose address may be listed late.
      const looks = key ? 11 : 6;
      for (let attempt = 0; attempt < looks; attempt++) {
        try {
          preview = await cloudflare(previewPath);
          deployment = await cloudflare(`${previewPath}/deployments/latest`);
        } catch (error) {
          if (!/^API request failed \(404\)/.test(error.message)) throw error;
        }
        if (deployment?.annotations?.['workers/tag'] === tag && (!key || !previewUrl || previewUrl(preview?.urls ?? []))) break;
        if (attempt < looks - 1) await pause(2000);
      }
      assert(preview?.name === plan.project.preview_name && typeof preview.id === 'string' && typeof deployment?.id === 'string', 'Cloudflare returned a different Preview deployment');
      // With `previewUrl` the caller judges the addresses, none at all included.
      assert(previewUrl || (Array.isArray(preview.urls) && preview.urls.length > 0), 'Cloudflare returned no Preview URL');
      assert(deployment.annotations?.['workers/tag'] === tag, 'Latest Preview deployment differs from the uploaded source');
      const bindings = deployment.env ?? {};
      assert(bindings && typeof bindings === 'object' && !Array.isArray(bindings), 'Cloudflare returned no Preview bindings');
      const deployed = Object.entries(bindings).filter(([, binding]) => binding?.type === 'secret_text' || binding?.type === 'secret_key');
      // Wrangler keeps a Preview's earlier secrets, so a removed staging token stays bound.
      assert(deployed.every(([name, binding]) => binding.type === 'secret_text' && [...previewSecrets, ...(key ? stagingKeyNames : stagingAccessNames)].includes(name)), 'Preview deployment contains an unexpected secret binding');
      assert(previewSecrets.every(name => bindings[name]?.type === 'secret_text'), 'Preview deployment is missing a required secret binding');
      assert(!key || stagingKeyNames.every(name => bindings[name]?.type === 'secret_text'), 'The Preview did not get the staging Worker\'s key from the Preview base settings. infra sets it and may have changed it during this run: run it again');
      assert(isDeepStrictEqual(after, before), 'Native Preview deployment unexpectedly changed active production');
      if (plan.target === 'shared') {
        const url = address(preview.urls);
        assert(url, `The shared Preview has no staging.<production address>: turn Preview on for the custom domain of ${plan.project.worker_name} (previews_enabled)`);
        return { state: 'deployed', staging_url: url };
      }
      if (plan.target !== 'pr') return { state: 'deployed', preview_name: preview.name, preview_id: preview.id, deployment_id: deployment.id };
      // Display only: an unexpected URL shape is dropped, never a failed deploy.
      return { state: 'deployed', preview_name: preview.name, preview_id: preview.id, deployment_id: deployment.id, preview_url: previewUrl ? previewUrl(preview.urls ?? []) : displayPreviewUrl(preview.urls[0]) };
    }
    assert(plan.target === 'production', 'Unsupported deployment target');
    assert(after?.versions?.length === 1 && after.versions[0].percentage === 100, 'Production version is not receiving 100% traffic');
    let uploaded;
    for (let attempt = 0; attempt < 6; attempt++) {
      uploaded = (await listVersions(cloudflare, workerPath)).find(version => version.annotations?.['workers/tag'] === tag);
      if (uploaded) break;
      await pause(2000);
    }
    assert(uploaded?.id === after.versions[0].version_id, 'Production active version differs from the uploaded source');
    const version = await cloudflare(`${workerPath}/versions/${after.versions[0].version_id}`);
    assertRequiredSecretBindings(version.resources?.bindings, config.secrets.required);
    return { state: 'deployed', version_id: after.versions[0].version_id };
  } finally { rmSync(directory, { recursive: true, force: true }); }
}

// Main switches the shared Preview on: `staging: true` in the workflow that calls
// the Vinext trigger. A pull request's own copy of that file proves nothing.
export const stagingOnMain = async (repo, github) =>
  workflowOnMain(repo, (await github(`/repos/${repo}/commits/main`)).sha, [/^\s*uses:.*\/vinext-deploy-trigger\.yml@/m, /^\s*staging:\s*true\s*(#.*)?$/m], github);

// Puts the bundle on the shared staging Preview. `plan` is a pull request's own
// (it wants the Preview, and the newest run wins) or a `shared` one, which only
// fills in when no open pull request is shown: with the next one, or with main.
async function deployShared(plan, options) {
  const { github, cloudflare, runId, previewSecrets } = options;
  assert(Number.isSafeInteger(runId) && runId > 0, 'A run id is required');
  const { repo, project } = plan;
  const number = plan.target === 'pr' ? plan.pr_number : plan.shown_pr;
  const view = { ...plan, target: 'shared', shown_pr: number, project: { ...project, preview_name: previewName } };
  if (!await stagingOnMain(repo, github)) return { state: 'off' };
  const { latest, shown } = await readPreview({ repo, account_id: project.account_id, worker: project.worker_name }, cloudflare, { main: true });
  if (plan.target === 'pr') {
    if (await isOutrun(shown, { repo, number, runId, github })) return { state: 'superseded', shown: shown.number };
  } else if (shown?.number && isShowable(await pullOf(repo, shown.number, github), repo)) {
    return { state: 'kept', shown: shown.number };
  }
  // The last look, before anything is deleted or uploaded.
  if (!await isCurrent(view, github)) return { state: 'superseded' };
  if (hasStaleSecrets(latest, [...previewSecrets, ...stagingAccessNames])) await removePreview(view, options);
  return deployNative(view, { ...options, beforeApp: () => isCurrent(view, github) });
}

// `stagingDeploy` is given when the site has a staging Worker: pull requests, dev and
// refreshes then go through it (staging-worker.mjs), and the live Worker loses its
// workers.dev addresses with main's next deploy. `stagingKey` comes with it and says
// whether that Worker has a key of its own, which then replaces the shared token.
export async function deploy(plan, { bundleRoot, envFile, wranglerBin, env = process.env, execute = run, github, cloudflare, runId, stagingDeploy, stagingKey, pause = ms => new Promise(r => setTimeout(r, ms)) }) {
  if (plan.target === 'pr') assertPullRequestPlan(plan);
  if (plan.target === 'pr' || plan.shown_pr) await assertBaseWorker(plan, github);
  else if (plan.target === 'staging') await assertGrantedByMain(plan, github);
  const values = readSecrets(envFile);
  const throughStaging = Boolean(stagingDeploy) && plan.target !== 'production' && plan.project.preview_mode === 'native';
  // Before anything is written or migrated: half a key stops the run here.
  const key = throughStaging && stagingKey ? await stagingKey(plan, { cloudflare, pause }) : false;
  const access = key ? undefined : stagingAccess(plan, env);
  const secrets = { ...selectValues(values, plan.project.runtime_secrets), ...access };
  const release = JSON.parse(readFileSync(join(bundleRoot, 'vinext-release.json'), 'utf8'));
  assert(isDeepStrictEqual(release, { repo: plan.repo, sha: plan.sha, target: plan.target, worker: plan.project.worker_name }), 'Artifact release does not match dispatch');
  const bundle = validateBundle(bundleRoot, stagingDeploy ? { ...plan, staging_worker: true } : plan);
  const { configPath } = bundle;
  validateD1Migrations(bundleRoot, plan);
  // A source that opted in to a static companion Worker must stage its assets.
  const assets = staticWorkerName(plan) && validateStaticWorker(bundleRoot);
  // Freshness is checked right before the app upload. When the source opted in
  // (production only), the static companion deploys first and freshness is
  // checked again, so a superseded release never reaches the app Worker.
  const beforeApp = async childEnv => {
    if (!await isCurrent(plan, github)) return false;
    // Both production paths have inspected the remote versions at this point.
    if (plan.target === 'production' && applyD1Migrations(plan, { bundleRoot, wranglerBin, env, execute }) &&
        !await isCurrent(plan, github)) return false;
    if (!assets) return true;
    deployStaticWorker(plan, { assets, wranglerBin, env: childEnv, execute });
    return isCurrent(plan, github);
  };
  // Re-sanitize on the clean runner, not just in the application build job.
  let config = stagingDeploy && plan.target === 'production' ? { ...bundle.config, workers_dev: false, preview_urls: false } : bundle.config;
  const previewSecrets = [...plan.project.runtime_secrets, ...Object.keys(access ?? {})];
  if (access) config = { ...wrapEntry(configPath, config), secrets: { required: previewSecrets } };
  else if (key) config = wrapEntry(configPath, config, { key });
  else if (usesStagingAccess(plan)) console.log('No staging access token is configured; this Preview cannot reach staging sites behind the login');
  writeFileSync(configPath, JSON.stringify(config));
  // A shared plan is checked in deployShared, once it is known what is shown.
  if (plan.target !== 'shared' && !await isCurrent(plan, github)) return { state: 'superseded' };
  // An unmerged PR's SQL never runs; prepare already refuses PR plans with migrations.
  const migrated = plan.target === 'staging' && applyD1Migrations(plan, { bundleRoot, wranglerBin, env, execute });
  if (migrated && !await isCurrent(plan, github)) return { state: 'superseded' };
  const native = { config, configPath, secrets, previewSecrets, key, wranglerBin, env, execute, github, cloudflare, pause, beforeApp, runId };
  if (throughStaging) return stagingDeploy(plan, native);
  if (plan.target === 'shared') {
    const result = await deployShared(plan, native);
    // For main a newer push asks again. Nothing does for a pull request, and a
    // closed one may still be up.
    assert(result.state !== 'superseded' || !plan.shown_pr, `#${plan.shown_pr} changed before it could take over, so staging was not updated. If its own run does not put it there, run the workflow by hand on main`);
    return result;
  }
  if (plan.target === 'pr' && plan.staging) {
    const result = await deployNative(plan, native);
    if (result.state !== 'deployed') return result;
    // The same bundle again. The pull request's own Preview is up, so a failure
    // here is reported beside it and fails the run at its end.
    const staging = await deployShared(plan, native).catch(error => {
      console.error(`The shared staging Preview was not updated: ${error.message}`);
      return { state: 'failed' };
    });
    return { ...result, staging_state: staging.state, staging_url: staging.staging_url ?? '', staging_shown: staging.shown ?? '' };
  }
  if (plan.project.preview_mode === 'native') return deployNative(plan, native);
  const workerPath = `/accounts/${plan.project.account_id}/workers/scripts/${plan.project.worker_name}`;
  const versionsForWorker = () => listVersions(cloudflare, workerPath);
  const active = async () => {
    const result = await cloudflare(`${workerPath}/deployments`);
    assert(Array.isArray(result.deployments) && result.deployments[0]?.versions?.length, 'Initialize the Worker once before enabling central deployments');
    return result.deployments[0];
  };
  const before = await active();
  const versions = await versionsForWorker();
  const latest = newest(versions);
  assert(latest, 'Initialize the Worker once before enabling central deployments');
  const priorPreview = newest(versions, 'dev');
  await checkVersions(plan, cloudflare, workerPath, latest, before, config);
  const directory = mkdtempSync(join(tmpdir(), 'vinext-secrets-'));
  try {
    const secretsPath = join(directory, 'secrets.json');
    writeFileSync(secretsPath, JSON.stringify(secrets), { mode: 0o600, flag: 'wx' });
    const tag = `${plan.branch}-${randomUUID()}`;
    const childEnv = cloudflareEnvironment(plan, env);
    const args = deploymentArgs(plan, configPath, secretsPath, tag);
    if (!await beforeApp(childEnv)) return { state: 'superseded' };
    execute(process.execPath, [wranglerBin, ...args], { cwd: dirname(configPath), env: childEnv });
    let uploaded;
    let afterVersions;
    for (let attempt = 0; attempt < 6; attempt++) {
      afterVersions = await versionsForWorker();
      uploaded = afterVersions.find(v => v.annotations?.['workers/tag'] === tag);
      if (uploaded) break;
      await pause(2000);
    }
    assert(uploaded?.id, 'Upload completed but version metadata could not be verified');
    const after = await active();
    if (plan.target === 'staging') {
      assert(isDeepStrictEqual(after, before), 'Staging upload unexpectedly changed active production');
      assert(newest(afterVersions, 'dev')?.id === uploaded.id, 'Dev alias did not point to the new version');
    } else {
      assert(after.versions.length === 1 && after.versions[0].version_id === uploaded.id && after.versions[0].percentage === 100, 'Production version is not receiving 100% traffic');
      assert(newest(afterVersions, 'dev')?.id === priorPreview?.id, 'Production deploy changed the dev preview alias');
      const version = await cloudflare(`${workerPath}/versions/${uploaded.id}`);
      assertRequiredSecretBindings(version.resources?.bindings, config.secrets.required);
    }
    return { state: 'deployed', version_id: uploaded.id };
  } finally { rmSync(directory, { recursive: true, force: true }); }
}

// A plain https origin (optionally with a path) that is safe to print in Markdown.
function safePreviewUrl(value) {
  return typeof value === 'string' && value.length <= 300 && /^https:\/\/[a-z0-9.-]+(?:\/[A-Za-z0-9._~\/-]*)?$/.test(value);
}

// Cloudflare's first Preview URL as a plain https URL, or '' if it is unusable.
function displayPreviewUrl(value) {
  if (typeof value !== 'string') return '';
  const url = /^[a-z][a-z0-9+.-]*:/i.test(value) ? value : `https://${value}`;
  return safePreviewUrl(url) ? url : '';
}

// Deletes a closed PR's Preview. A Preview that does not exist (the PR was
// always a draft, or it was already deleted) is a successful no-op. Cloudflare's
// API decides existence: wrangler's failure output is not machine-readable.
export async function deletePreview(plan, options) {
  assertPullRequestPlan(plan);
  return removePreview(plan, options);
}

export async function removePreview(plan, { wranglerBin, env = process.env, execute = run, cloudflare, pause = ms => new Promise(r => setTimeout(r, ms)) }) {
  const name = plan.project.preview_name;
  const previewPath = `/accounts/${plan.project.account_id}/workers/workers/${plan.project.worker_name}/previews/${encodeURIComponent(name)}`;
  const exists = async () => {
    try { await cloudflare(previewPath); return true; }
    catch (error) { if (notFound(error)) return false; throw error; }
  };
  if (!await exists()) return { state: 'absent', preview_name: name };
  // No bundle on this route: run from an empty directory so no stray Wrangler
  // configuration applies, and name the Worker explicitly.
  const directory = mkdtempSync(join(tmpdir(), 'vinext-preview-delete-'));
  try {
    const childEnv = cloudflareEnvironment(plan, env);
    delete childEnv.WRANGLER_CI_OVERRIDE_NAME;
    try {
      execute(process.execPath, [wranglerBin, 'preview', 'delete', '--name', name, '--worker-name', plan.project.worker_name, '--skip-confirmation'], { cwd: directory, env: childEnv });
    } catch (error) {
      if (await exists()) throw error;
      return { state: 'absent', preview_name: name };
    }
    for (let attempt = 0; attempt < 6; attempt++) {
      if (!await exists()) return { state: 'deleted', preview_name: name };
      if (attempt < 5) await pause(2000);
    }
    throw new Error('Cloudflare still lists the deleted Preview');
  } finally { rmSync(directory, { recursive: true, force: true }); }
}

export const previewCommentMarker = '<!-- vinext-preview -->';

const commentResults = {
  deployed: 'Deployed',
  failed: 'Failed',
  superseded: 'Superseded',
  removed: 'Removed',
  absent: 'Closed',
};

// A run link: the GitHub run page, or the ci.lascade.com sealed-log viewer the
// runner workflow links to (RUN_URL). Both forms carry no Markdown-active characters.
const runUrlPattern = /^(?:https:\/\/github\.com\/Lascade-Co\/[A-Za-z0-9_.-]+\/actions\/runs\/\d+(?:\/attempts\/\d+)?|https:\/\/ci\.lascade\.com\/\?repo=[A-Za-z0-9_.-]+&run=\d+&attempt=\d+)$/;

// The single PR comment. Every interpolated value is validated first, so the
// body cannot carry Markdown or HTML from the payload.
export function previewCommentBody(plan, { result, previewUrl, runUrl, staging = {}, stagingWorker = false, unseen }) {
  assert(plan?.target === 'pr' && Number.isInteger(plan.pr_number) && plan.pr_number >= 1 && plan.pr_number <= 9999999, 'Invalid PR Preview comment plan');
  assert(/^[a-f0-9]{40}$/.test(plan.sha), 'Invalid commit SHA');
  assert(Object.hasOwn(commentResults, result), 'Invalid comment result');
  assert(typeof runUrl === 'string' && runUrlPattern.test(runUrl), 'Invalid run URL');
  const name = `pr-${plan.pr_number}`;
  const commit = `\`${plan.sha.slice(0, 7)}\` (${plan.sha})`;
  const detail = {
    deployed: `${safePreviewUrl(previewUrl) ? `**Preview:** ${previewUrl}` : `Cloudflare did not report a usable Preview URL; see the [run log](${runUrl}).`}\n\n${stagingWorker ? 'Open it on a device with our WARP. Sign-in and payments work only on staging. If a new address does not open yet, its certificate may still be on its way: try again in a few minutes.\n\n' : 'Staff only (Cloudflare Access). '}Built from commit ${commit} with staging values.`,
    failed: `Commit ${commit} did not deploy. See the [run log](${runUrl}).`,
    superseded: `Commit ${commit} was superseded by a newer commit before it deployed.`,
    removed: `The pull request closed, so the \`${name}\` Preview was deleted. Last commit: ${commit}.`,
    absent: `The pull request closed and no Preview \`${name}\` was left to delete. Last commit: ${commit}.`,
  }[result];
  assert(unseen === undefined || /^[a-z0-9][a-z0-9-]{0,62}$/.test(unseen), 'Invalid Worker name');
  const { state, url, shown } = staging;
  // Only for a run that also went for the shared staging Preview.
  const note = result !== 'deployed' ? undefined : {
    deployed: safePreviewUrl(url) ? `**Staging:** ${url} shows this pull request now.` : undefined,
    superseded: /^[1-9][0-9]{0,6}$/.test(shown) ? `**Staging** was left alone: it shows #${shown}, from a newer run.` : undefined,
    off: '**Staging** was not updated: `main` does not switch it on yet.',
    failed: `**Staging** was not updated: that part failed. See the [run log](${runUrl}).`,
  }[state];
  return `${previewCommentMarker}\n### PR preview \`${name}\`: ${commentResults[result]}\n\n${detail}${note ? `\n\n${note}` : ''}${unseen ? `\n\nThe deploy token could not look at \`${unseen}\`. If \`${name}\` is still there, delete it by hand: \`wrangler preview delete --name ${name} --worker-name ${unseen}\`` : ''}\n\n[Run](${runUrl})\n`;
}

async function findPreviewComment(plan, github, appSlug) {
  for (let page = 1; page <= 100; page++) {
    const comments = await github(`/repos/${plan.repo}/issues/${plan.pr_number}/comments?per_page=100&page=${page}`);
    assert(Array.isArray(comments), 'Invalid comment list');
    // Only this app's bot account owns the comment; people and other apps may
    // quote the marker. `[` cannot appear in a user login, so this is exact.
    const found = comments.find(comment => comment?.user?.type === 'Bot' && comment.user.login === `${appSlug}[bot]` && typeof comment.body === 'string' && comment.body.startsWith(previewCommentMarker));
    if (found) return found;
    if (!comments.length) return undefined;
  }
  throw new Error('Comment history exceeded the pagination limit');
}

// Creates or edits the single marked PR comment. `overwrite: false` leaves an
// existing comment alone (a newer run owns it); `create: false` never adds one.
export function assertAppSlug(appSlug) {
  assert(typeof appSlug === 'string' && /^[a-z0-9][a-z0-9-]{0,99}$/.test(appSlug), 'Invalid GitHub app slug');
}

export async function upsertPreviewComment(plan, body, github, { appSlug, overwrite = true, create = true } = {}) {
  assert(plan?.target === 'pr' && Number.isInteger(plan.pr_number) && /^Lascade-Co\/[A-Za-z0-9_.-]+$/.test(plan.repo), 'Invalid PR Preview comment plan');
  assertAppSlug(appSlug);
  const existing = await findPreviewComment(plan, github, appSlug);
  if (existing) {
    if (!overwrite) return 'skipped';
    assert(Number.isSafeInteger(existing.id), 'Invalid comment id');
    await github(`/repos/${plan.repo}/issues/comments/${existing.id}`, { method: 'PATCH', body: JSON.stringify({ body }) });
    return 'updated';
  }
  if (!create) return 'skipped';
  await github(`/repos/${plan.repo}/issues/${plan.pr_number}/comments`, { method: 'POST', body: JSON.stringify({ body }) });
  return 'created';
}
