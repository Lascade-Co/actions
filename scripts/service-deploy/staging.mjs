// Staging of a service. With a staging Worker (../vinext/staging-worker.mjs) each
// pull request has a Preview there, and the newest one is also that Worker's own
// deploy: stageAnywhere and closeAnywhere. Without one there is one Preview, on the
// live Worker, that shows one pull request at a time, the one whose run is newest.
import { cpSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import { assert } from '../vinext/config.mjs';
import { run } from '../vinext/build.mjs';
import { deletePreview as deletePullPreview } from '../vinext/deploy.mjs';
import { address, hasStaleSecrets, isOutrun, isShowable, notFound, orNull, previewName, previewPath, pullOf, readPreview, runTag, showablePulls, shownMessage } from '../vinext/shared-preview.mjs';
import { wrapEntry } from '../vinext/staging-access.mjs';
import { deployThroughStaging, emptyStaging, hasAddress, hasStagingWorker, shownOnStaging, stagingKey, stagingWorkerName } from '../vinext/staging-worker.mjs';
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

// What a pull request may upload, once every refusal has had its say. Nothing is
// written before this. `base` is main's wrangler.jsonc.
async function prepareUpload(plan, wrangler, { bundleRoot, secretsFile, base, env, cloudflare }) {
  const [deployment] = plan.deployments;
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
  return { required, chosen, declared };
}

// Main decides which Worker a pull request may show itself on, and whether any.
function checkBase(plan, { base, runId, env }) {
  const { worker } = plan.deployments[0];
  assert(plan.account_id === env.CLOUDFLARE_ACCOUNT_ID, 'account_id in wrangler.jsonc is not the account this runner deploys to');
  assert(Number.isSafeInteger(runId) && runId > 0, 'A run id is required');
  assert(base?.name === worker && base.previews,
    `Staging is switched on by main: its wrangler.jsonc must name the Worker ${worker} and have a previews block`);
  return { repo: plan.repo, account_id: plan.account_id, worker };
}

// Shows pull request `plan.pr_number` at `plan.sha` on the Preview. `base` is
// main's wrangler.jsonc. With `replaces`, a closed pull request, it does so only
// if the Preview shows that one, and a closed one never stays because its
// successor could not be shown.
export async function deployStaging(plan, wrangler, options) {
  try {
    return await showOnStaging(plan, wrangler, options);
  } catch (error) {
    const { replaces, base, env = process.env, pause = wait } = options;
    if (replaces && base?.name) {
      // Main names the Worker, whatever the next one's config says.
      await closeStaging({ repo: plan.repo, number: replaces, account_id: env.CLOUDFLARE_ACCOUNT_ID, worker: base.name }, { ...options, env, pause })
        .catch(failure => console.log(`The closed pull request may still be on staging: ${failure.message}`));
    }
    throw error;
  }
}

async function showOnStaging(plan, wrangler, { bundleRoot, secretsFile, base, replaces, runId, env = process.env, github, cloudflare, pause = wait, ...options }) {
  const { execute = run, wranglerBin } = options;
  const [deployment] = plan.deployments;
  const info = checkBase(plan, { base, runId, env });
  const close = () => closeStaging({ ...info, number: replaces }, { ...options, env, github, cloudflare, pause });
  const current = async () => isShowable(await pullOf(plan.repo, plan.pr_number, github), plan.repo, plan.sha);
  // Reopened since this run was asked for: it keeps what it shows.
  if (replaces && (await pullOf(plan.repo, replaces, github)).state !== 'closed') return { state: 'kept' };
  if (!await current()) return replaces ? close() : { state: 'superseded' };
  const { required, chosen, declared } = await prepareUpload(plan, wrangler, { bundleRoot, secretsFile, base, env, cloudflare });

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

// What the service's staging Worker shows, or undefined without one that is this
// repo's. An answer that says neither stops the run.
async function stagingWorkerOf({ repo, account_id, worker }, { cloudflare, pause }) {
  const name = stagingWorkerName(worker);
  if (!await hasStagingWorker({ account_id, worker }, cloudflare, { pause })) {
    console.log(`The deploy token could not look at ${name}, or there is no such Worker: staging stays on the live Worker's Preview.`);
    return undefined;
  }
  try {
    return await shownOnStaging({ repo, account_id, worker: name }, cloudflare);
  } catch (error) {
    if (error.code !== 'not-ours') throw error;
    console.log(`${error.message}. Staging stays on the live Worker's Preview.`);
    return undefined;
  }
}

// The upload config. With `key`, the entry that signs in to staging sites goes in front
// of the built one, as for a site: Wrangler uploads modules beside it only by a rule.
function signingConfig(wrangler, deployment, required, key, configPath) {
  const config = { ...previewConfig(wrangler, deployment), secrets: { required } };
  if (!key) return config;
  return { ...wrapEntry(configPath, config, { key }), rules: [{ type: 'ESModule', globs: ['staging-access-*.js', basename(config.main)] }] };
}

// Shows a pull request on the staging Worker: its own Preview, and staging if its
// run is the newest. As `successor` it only takes the place of one that is gone.
// `used`: the staging Worker has shown something before, so it has the address.
// Otherwise that is found out first; without it this throws `no-address`.
async function showOnWorker(plan, wrangler, options, { used, successor = false }) {
  const { bundleRoot, runId, env, github, cloudflare, pause, execute = run, wranglerBin } = options;
  const info = checkBase(plan, options);
  const current = async () => isShowable(await pullOf(plan.repo, plan.pr_number, github), plan.repo, plan.sha);
  if (!await current()) return { state: 'superseded' };
  const { required, chosen } = await prepareUpload(plan, wrangler, options);
  const key = await stagingKey({ repo: plan.repo, project: { account_id: plan.account_id, worker_name: info.worker } }, options);
  if (!used && !await hasAddress(info, plan.pr_number, { ...options, execute, env: wranglerEnv(info, env) })) {
    throw Object.assign(new Error(`${stagingWorkerName(info.worker)} does not have the address staging.<domain> with Preview on yet`), { code: 'no-address' });
  }
  const before = await productionSnapshot(info, cloudflare);
  const work = mkdtempSync(join(tmpdir(), 'service-staging-'));
  try {
    cpSync(join(bundleRoot, '0', 'bundle'), join(work, 'bundle'), { recursive: true });
    const view = {
      repo: plan.repo, sha: plan.sha, ...(successor ? { target: 'shared', shown_pr: plan.pr_number } : { target: 'pr', pr_number: plan.pr_number }),
      project: { account_id: plan.account_id, worker_name: info.worker, preview_mode: 'native', preview_name: `pr-${plan.pr_number}`, runtime_secrets: required },
    };
    const configPath = join(work, 'wrangler.json');
    const result = await deployThroughStaging(view, {
      config: signingConfig(wrangler, plan.deployments[0], required, key, configPath), configPath, key,
      secrets: chosen, previewSecrets: required, env: wranglerEnv(info, env), beforeApp: current, wranglerBin, execute, github, cloudflare, pause, runId, keepDrafts: true,
    });
    assert(isDeepStrictEqual(await productionSnapshot(info, cloudflare), before), 'The upload changed production');
    if (successor) return result.state === 'deployed' ? { state: 'deployed', shown: plan.pr_number, url: result.staging_url ?? '' } : { state: result.state, shown: result.shown };
    if (result.state === 'superseded') return { state: 'superseded' };
    // `previewed`: it is up at its own address, and staging shows something newer.
    const state = { deployed: 'deployed', failed: 'failed' }[result.staging_state] ?? 'previewed';
    return { state, shown: state === 'deployed' ? plan.pr_number : result.staging_shown, url: result.staging_url, preview: result.preview_url };
  } finally { rmSync(work, { recursive: true, force: true }); }
}

const withDefaults = options => ({ env: process.env, pause: wait, ...options });

const untilThen = error => console.log(`${error.message}. Until then staging stays on the live Worker's Preview.`);

// A pull request, on the staging Worker if the service has one.
export async function stageAnywhere(plan, wrangler, given) {
  const options = withDefaults(given);
  const found = await stagingWorkerOf(checkBase(plan, options), options);
  if (!found) return deployStaging(plan, wrangler, options);
  try {
    return await showOnWorker(plan, wrangler, options, { used: Boolean(found.shown) });
  } catch (error) {
    // Once it had the address, the live Worker is no place for a pull request.
    if (found.shown || error.code !== 'no-address') throw error;
    untilThen(error);
    return deployStaging(plan, wrangler, options);
  }
}

// A pull request closed. `next` is the one that takes its place, if any. A closed
// one never stays because its successor could not be shown, or because one of the
// two Workers gave an error: both are tried, then the first error is reported.
export async function closeAnywhere({ number, sha, ...info }, given, next) {
  const options = withDefaults(given);
  const wrangling = { ...options, env: wranglerEnv(info, options.env) };
  const leaveLive = () => closeStaging({ ...info, number }, options);
  const replaceLive = () => (next ? deployStaging(next.plan, next.wrangler, { ...options, replaces: number }) : leaveLive());
  // Asked of GitHub: it may have been reopened since.
  if ((await pullOf(info.repo, number, options.github)).state !== 'closed') return { state: 'kept' };
  const errors = [];
  const attempt = async (what, act) => {
    try { return await act(); }
    catch (error) {
      errors.push(error);
      console.log(`${what}: ${error.message}`);
      return undefined;
    }
  };
  const finish = outcome => {
    if (errors.length) throw errors[0];
    return outcome;
  };

  const found = await attempt('The staging Worker gave no clear answer', async () => await stagingWorkerOf(info, options) ?? 'none');
  if (found === 'none') return replaceLive();
  if (!found) {
    await attempt('The closed pull request may still be on the live Worker\'s Preview', leaveLive);
    return finish();
  }

  // What takes its place. Undefined: nothing did.
  const used = Boolean(found.shown);
  let outcome, live = leaveLive;
  if (next) {
    outcome = await attempt(`#${next.plan.pr_number} could not be shown`, async () => {
      try {
        const result = await showOnWorker(next.plan, next.wrangler, options, { used, successor: used });
        return result.state === 'superseded' ? undefined : result;
      } catch (error) {
        if (error.code === 'overtaken') return undefined;
        if (error.code !== 'no-address') throw error;
        untilThen(error);
        live = replaceLive;
        return undefined;
      }
    });
  }
  if (used && !outcome) {
    outcome = await attempt('Staging was not emptied', async () => {
      try { return await emptyStaging({ ...info, sha }, wrangling); }
      catch (error) { throw new Error(`${error.message}. Staging may still show #${number}: run this job again`); }
    });
  }
  await attempt(`pr-${number} was not deleted from the staging Worker`, () => deletePullPreview({
    target: 'pr', pr_number: number, project: { account_id: info.account_id, worker_name: stagingWorkerName(info.worker), preview_mode: 'native', preview_name: `pr-${number}`, runtime_secrets: [] },
  }, wrangling));
  // On the live Worker it leaves the Preview from before staging had the address.
  const there = await attempt('The live Worker\'s Preview was not cleared', live);
  return finish(outcome ?? there);
}
