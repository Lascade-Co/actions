// The one staging Preview of a service, shared by all its pull requests. It
// shows one of them at a time: the one whose run is newest.
import { cpSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import { assert } from '../vinext/config.mjs';
import { run } from '../vinext/build.mjs';
import { address, hasStaleSecrets, isOutrun, isShowable, notFound, orNull, previewName, previewPath, pullOf, readPreview, runTag, showablePulls, shownMessage } from '../vinext/shared-preview.mjs';
import { bindingNames, previewConfig, previewsBeyond, settingsFor, targetsOf } from './contract.mjs';
import { checkArtifact, checkOwner, currentState, secretTypes } from './deploy.mjs';

export { isShowable, previewName, pullOf };
const wait = ms => new Promise(resolve => setTimeout(resolve, ms));

export const nextPull = async (repo, closed, github) => (await showablePulls(repo, github)).find(pull => pull.number !== closed);

const wranglerEnv = (info, env) => ({
  PATH: env.PATH, HOME: env.HOME, CLOUDFLARE_API_TOKEN: env.CLOUDFLARE_API_TOKEN,
  CLOUDFLARE_ACCOUNT_ID: info.account_id, WRANGLER_SEND_METRICS: 'false', CI: 'true',
});

async function deletePreview(info, { wranglerBin, env = process.env, execute = run, cloudflare, pause }) {
  // An empty folder, so no stray Wrangler configuration applies.
  const directory = mkdtempSync(join(tmpdir(), 'service-preview-delete-'));
  try {
    execute(process.execPath, [wranglerBin, 'preview', 'delete', '--name', previewName, '--worker-name', info.worker, '--skip-confirmation'],
      { cwd: directory, env: wranglerEnv(info, env) });
    for (let attempt = 0; attempt < 6; attempt++) {
      if (!await orNull(cloudflare(previewPath(info)))) return;
      await pause(2000);
    }
    throw new Error('Cloudflare still lists the deleted Preview');
  } finally { rmSync(directory, { recursive: true, force: true }); }
}

// A pull request closed. The Preview goes only if it shows that one.
export async function closeStaging({ repo, number, account_id, worker }, { github, cloudflare, pause = wait, ...options }) {
  const info = { repo, account_id, worker };
  // Asked of GitHub: it may have been reopened since.
  if ((await pullOf(repo, number, github)).state !== 'closed') return { state: 'kept' };
  const { preview, shown } = await readPreview(info, cloudflare);
  if (!preview) return { state: 'absent' };
  if (shown?.number !== number) return { state: 'kept', ...(shown ? { shown: shown.number } : {}) };
  await deletePreview(info, { ...options, cloudflare, pause });
  return { state: 'deleted' };
}

// The field of each binding type, as Cloudflare reports it, that names the resource.
const liveFields = {
  kv_namespace: ['kv_namespaces', 'namespace_id'], r2_bucket: ['r2_buckets', 'bucket_name'], d1: ['d1_databases', 'id'],
  service: ['services', 'service'], vpc_service: ['vpc_services', 'service_id'], workflow: ['workflows', 'workflow_name'],
  vectorize: ['vectorize', 'index_name'], queue: ['queues', 'queue_name'], analytics_engine: ['analytics_engine_datasets', 'dataset'],
  ratelimit: ['ratelimits', 'namespace_id'],
};
const liveTargets = versions => versions.flatMap(version => version.resources.bindings).flatMap(binding => {
  const [kind, field] = liveFields[binding.type] ?? [];
  return kind && binding[field] ? [`${kind}:${binding[field]}`.toLowerCase()] : [];
});

// Everything production reaches: as main declares it and as it is live.
function productionTargets(base, worker, versions) {
  const declared = [base, base.env?.production ?? {}].flatMap(settings => [...targetsOf(settings).keys()]);
  return new Set([...declared, ...liveTargets(versions), `services:${worker}`.toLowerCase()]);
}

async function productionSnapshot(info, cloudflare) {
  const path = `/accounts/${info.account_id}/workers/scripts/${info.worker}`;
  const [{ deployments }, secrets, { schedules }] = await Promise.all([`${path}/deployments`, `${path}/secrets`, `${path}/schedules`].map(url => cloudflare(url)));
  return { deployments, secrets: secrets.map(secret => secret.name).sort(), schedules: schedules.map(schedule => schedule.cron).sort() };
}

// Shows pull request `plan.pr_number` at `plan.sha` on the Preview. `base` is
// main's wrangler.jsonc. With `replaces`, a closed pull request, it does so only
// if the Preview shows that one, and a closed one never stays because its
// successor could not be shown.
export async function deployStaging(plan, wrangler, options) {
  try {
    return await showOnStaging(plan, wrangler, options);
  } catch (error) {
    const { replaces, env = process.env, pause = wait } = options;
    if (replaces) {
      await closeStaging({ repo: plan.repo, number: replaces, account_id: plan.account_id, worker: plan.deployments[0].worker }, { ...options, env, pause })
        .catch(failure => console.log(`The closed pull request may still be on staging: ${failure.message}`));
    }
    throw error;
  }
}

async function showOnStaging(plan, wrangler, { bundleRoot, secretsFile, base, replaces, runId, env = process.env, github, cloudflare, pause = wait, ...options }) {
  const { execute = run, wranglerBin } = options;
  assert(plan.account_id === env.CLOUDFLARE_ACCOUNT_ID, 'account_id in wrangler.jsonc is not the account this runner deploys to');
  assert(Number.isSafeInteger(runId) && runId > 0, 'A run id is required');
  const [deployment] = plan.deployments;
  const info = { repo: plan.repo, account_id: plan.account_id, worker: deployment.worker };
  // Main decides which Worker a pull request may show itself on, and whether any.
  assert(base?.name === deployment.worker && base.previews,
    `Staging is switched on by main: its wrangler.jsonc must name the Worker ${deployment.worker} and have a previews block`);
  const close = () => closeStaging({ ...info, number: replaces }, { ...options, env, github, cloudflare, pause });
  const current = async () => isShowable(await pullOf(plan.repo, plan.pr_number, github), plan.repo, plan.sha);
  // Reopened since this run was asked for: it keeps what it shows.
  if (replaces && (await pullOf(plan.repo, replaces, github)).state !== 'closed') return { state: 'kept' };
  if (!await current()) return replaces ? close() : { state: 'superseded' };
  checkArtifact(plan, wrangler, bundleRoot);

  let state;
  try {
    state = await currentState(plan, deployment, cloudflare);
  } catch (error) {
    if (!notFound(error)) throw error;
    // `wrangler preview` would create a missing Worker on its own.
    throw new Error(`Worker ${deployment.worker} does not exist: an admin creates it first. ${error.message}`);
  }
  checkOwner(plan, deployment, state, env.SERVICE_ADOPT);

  const settings = settingsFor(wrangler, deployment.env);
  const production = productionTargets(base, deployment.worker, state.versions);
  for (const [target, name] of targetsOf(settings.previews)) {
    assert(!production.has(target), `previews binding ${name} reaches the same resource as production`);
  }
  // Unmerged code could otherwise bind any resource of the account.
  const beyond = previewsBeyond(settings.previews, base.previews);
  assert(beyond.length === 0, `previews binding(s) not on main as written here: ${beyond.join(', ')}. Merge the binding into main first, or update your branch from main; only vars may differ`);

  // Only what the config requires is taken from Infisical staging.
  const values = secretsFile ? JSON.parse(readFileSync(secretsFile, 'utf8')) : {};
  const required = settings.secrets?.required ?? [];
  const missing = required.filter(name => !Object.hasOwn(values, name));
  assert(missing.length === 0, `Infisical staging has no value for: ${missing.join(', ')}`);
  const chosen = Object.fromEntries(required.map(name => [name, values[name]]));
  const ignored = Object.keys(values).length - required.length;
  if (ignored > 0) console.log(`${ignored} Infisical value(s) are not in secrets.required and are not sent`);
  const declared = bindingNames(settings.previews);
  assert(!required.some(name => declared.has(name)), 'A required secret is also a binding or var of the previews block');

  const { preview, latest, shown } = await readPreview(info, cloudflare);
  if (replaces) {
    if (!preview) return { state: 'absent' };
    if (shown?.number !== replaces) return { state: 'kept', ...(shown ? { shown: shown.number } : {}) };
  } else if (await isOutrun(shown, { repo: plan.repo, number: plan.pr_number, runId, github })) {
    return { state: 'superseded', shown: shown.number };
  }
  // The last look, before anything is deleted or uploaded.
  if (!await current()) return replaces ? close() : { state: 'superseded' };
  // Wrangler keeps a Preview's earlier secrets. Any we would not send now goes
  // with the Preview, which holds nothing that cannot be made again.
  if (hasStaleSecrets(latest, required)) await deletePreview(info, { ...options, env, cloudflare, pause });

  const before = await productionSnapshot(info, cloudflare);
  const work = mkdtempSync(join(tmpdir(), 'service-preview-'));
  try {
    const directory = join(work, 'upload');
    mkdirSync(directory);
    cpSync(join(bundleRoot, '0', 'bundle'), join(directory, 'bundle'), { recursive: true });
    writeFileSync(join(directory, 'wrangler.json'), JSON.stringify(previewConfig(wrangler, deployment)));
    const secretsPath = join(work, 'secrets.json');
    writeFileSync(secretsPath, JSON.stringify(chosen), { mode: 0o600 });
    const tag = runTag(runId, randomUUID());
    execute(process.execPath, [wranglerBin, 'preview', '--name', previewName, '--config', 'wrangler.json', '--json', '--ignore-base-config',
      '--tag', tag, '--message', shownMessage(plan.repo, plan.sha, plan.pr_number), ...(required.length ? ['--secrets-file', secretsPath] : [])],
    { cwd: directory, env: wranglerEnv(info, env), stdio: ['ignore', 'ignore', 'inherit'] });

    let shownNow, deployed;
    for (let attempt = 0; attempt < 6; attempt++) {
      shownNow = await orNull(cloudflare(previewPath(info)));
      deployed = await orNull(cloudflare(`${previewPath(info)}/deployments/latest`));
      if (deployed?.annotations?.['workers/tag'] === tag) break;
      await pause(2000);
    }
    assert(shownNow?.name === previewName && deployed?.annotations?.['workers/tag'] === tag, 'The Preview does not show what was just uploaded');
    const bindings = Object.entries(deployed.env ?? {});
    const secrets = bindings.filter(([, binding]) => secretTypes.includes(binding?.type)).map(([name]) => name);
    assert(isDeepStrictEqual(secrets.sort(), [...required].sort()), 'The Preview\'s secret bindings differ from the ones sent');
    const extra = bindings.filter(([name]) => !declared.has(name) && !required.includes(name)).length;
    assert(extra === 0, `The Preview has ${extra} binding(s) that are not declared in previews`);
    assert(isDeepStrictEqual(await productionSnapshot(info, cloudflare), before), 'The Preview upload changed production');
    const url = address(shownNow.urls);
    assert(url, `The Preview has no address: turn Preview on for the custom domain of ${deployment.worker} (previews_enabled)`);
    return { state: 'deployed', url, shown: plan.pr_number };
  } finally { rmSync(work, { recursive: true, force: true }); }
}
