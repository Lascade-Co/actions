// A site's staging Worker: <worker>-staging, whose custom domain staging.<domain>
// serves its own production, with each pull request's Preview one label below.
// `infra` makes it; until the deploy token can reach it, a site has none.
//
// cli.mjs hands deployThroughStaging to deploy(), so that deploy.mjs, which the
// service runner downloads too, does not import this file.
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import { assert, bindingKeys } from './config.mjs';
import { activeOrUndefined, assertRequiredSecretBindings, cloudflareEnvironment, deletePreview, deployNative, isCurrent, listVersions, newest } from './deploy.mjs';
import { isOutrun, isShowable, pullOf, runTag, shownMessage } from './shared-preview.mjs';

export const stagingWorkerName = worker => `${worker}-staging`;
const scriptPath = ({ account_id, worker }) => `/accounts/${account_id}/workers/scripts/${worker}`;

// The token may not reach the Worker (403) or there is none (404): both mean the
// site is not switched. Any other failure says nothing, so it stops the run.
export async function hasStagingWorker({ account_id, worker }, cloudflare) {
  const name = stagingWorkerName(worker);
  if (name.length > 63) return false;
  try {
    await cloudflare(`${scriptPath({ account_id, worker: name })}/deployments`);
    return true;
  } catch (error) {
    if (/^API request failed \((?:403|404)\)/.test(error.message)) return false;
    throw error;
  }
}

// The code and how it is built. Everything else on the staging Worker comes from
// `previews`, so a key that is not listed here is never carried over.
const codeKeys = ['account_id', 'compatibility_date', 'compatibility_flags', 'main', 'assets', 'rules', 'jsx_factory', 'jsx_fragment', 'no_bundle', 'exports', 'secrets'];
const stagingKeys = [...bindingKeys, 'vars', 'compatibility_date', 'compatibility_flags', 'observability', 'limits', 'placement', 'cache'];

// The Wrangler config for the staging Worker, from a bundle's sanitized one.
// `wrangler deploy` reads the top level and `wrangler preview` reads `previews`
// (and the top level for what `previews` lacks), so both hold the same values.
// It is a real deploy: nothing in it may start by itself.
export function stagingConfig(config, plan) {
  const { worker_name: live } = plan.project;
  const { previews } = config;
  assert(config.name === live, 'The bundle is not the live Worker\'s');
  assert(previews && typeof previews === 'object', 'A staging Worker needs a previews block in wrangler.jsonc');
  // Workflow names are shared across the account: a second Worker would take it over.
  assert(!previews.workflows?.length, 'previews names a Workflow, which can\'t be on a staging Worker; remove it from previews');
  assert((previews.durable_objects?.bindings ?? []).every(binding => binding.script_name), 'previews has a Durable Object class of this Worker, which can\'t be on a staging Worker yet; remove it from previews');
  const name = stagingWorkerName(live);
  const values = {};
  for (const key of stagingKeys) {
    if (key === 'workflows' || previews[key] === undefined) continue;
    values[key] = structuredClone(previews[key]);
  }
  if (values.queues) {
    if (values.queues.producers?.length) values.queues = { producers: values.queues.producers };
    else delete values.queues;
  }
  if (values.services) values.services = values.services.map(service => (service.service === live ? { ...service, service: name } : service));
  return {
    ...Object.fromEntries(codeKeys.filter(key => config[key] !== undefined).map(key => [key, config[key]])),
    ...values, name, workers_dev: false, preview_urls: false, previews: structuredClone(values),
  };
}

const isSecret = binding => binding.type === 'secret_text' || binding.type === 'secret_key';

// What the staging Worker shows, as its active version says. A version without a
// message (a secret was taken away) shows what the one before it did. Without any,
// it is the placeholder if it binds nothing. A Worker that is somebody else's is
// refused: a site's live Worker may have a name that ends like this too.
export async function shownOnStaging(info, cloudflare) {
  const path = scriptPath(info);
  const active = await activeOrUndefined(cloudflare, path);
  const versions = await listVersions(cloudflare, path);
  const id = active?.versions?.[0]?.version_id;
  if (!id) return { shown: undefined, secrets: [] };
  const byAge = versions.toSorted((a, b) => Date.parse(b.metadata?.created_on) - Date.parse(a.metadata?.created_on));
  const details = await Promise.all([...new Set([id, newest(versions)?.id ?? id])].map(version => cloudflare(`${path}/versions/${version}`)));
  const bindings = details.flatMap(version => version.resources?.bindings ?? []);
  const secrets = [...new Set(bindings.filter(isSecret).map(binding => binding.name))].sort();
  const notOurs = `The Worker ${info.worker} does not look like the staging Worker of ${info.repo}, so it is left alone. If it is, deploy to it once by hand with the message ${info.repo}@<commit> and the tag run-1-hand`;
  for (const version of [byAge.find(found => found.id === id), ...byAge].filter(Boolean)) {
    const message = version.annotations?.['workers/message'];
    if (!message) continue;
    const [, repo, number] = /^(Lascade-Co\/[A-Za-z0-9_.-]+)(?:#(\d{1,7}))?@[a-f0-9]{40}$/.exec(message) ?? [];
    const [, run] = /^run-(\d+)-/.exec(version.annotations['workers/tag'] ?? '') ?? [];
    if (repo?.toLowerCase() === info.repo.toLowerCase() && run) return { shown: { number: number && Number(number), run: Number(run) }, secrets };
    assert(!/^Lascade-Co\//i.test(message), notOurs);
  }
  assert(bindings.length === 0, notOurs);
  return { shown: undefined, secrets };
}

// The pull request's address on the staging Worker, if Cloudflare gave it.
const pullAddress = number => urls => urls.filter(url => typeof url === 'string').map(url => (/^[a-z]+:\/\//i.test(url) ? url : `https://${url}`).replace(/\/$/, ''))
  .find(url => new RegExp(`^https://pr-${number}\\.staging\\.[a-z0-9.-]+$`).test(url)) ?? '';

// Deploys the bundle to the staging Worker itself, so that staging.<domain> shows
// it. `plan` is a pull request's own (it wants the place, and the newest run wins)
// or a `shared` one, which only fills in when no open pull request is shown.
async function show(plan, { github, cloudflare, runId, previewSecrets, secrets, configPath, wranglerBin, env, execute, pause }) {
  assert(Number.isSafeInteger(runId) && runId > 0, 'A run id is required');
  const { repo, project } = plan;
  const worker = stagingWorkerName(project.worker_name);
  const info = { repo, account_id: project.account_id, worker };
  const path = scriptPath(info);
  const number = plan.target === 'pr' ? plan.pr_number : plan.shown_pr;
  const current = () => isCurrent({ ...plan, target: 'shared', shown_pr: number }, github);
  const { shown, secrets: held } = await shownOnStaging(info, cloudflare);
  if (plan.target === 'pr') {
    if (await isOutrun(shown, { repo, number, runId, github })) return { state: 'superseded', shown: shown.number };
  } else if (shown?.number && isShowable(await pullOf(repo, shown.number, github), repo)) {
    return { state: 'kept', shown: shown.number };
  }
  const { schedules } = await cloudflare(`${path}/schedules`);
  assert(Array.isArray(schedules) && schedules.length === 0, `The staging Worker ${worker} has a schedule, which would run unmerged code by itself; remove it in Cloudflare`);
  if (!await current()) return { state: 'superseded' };
  const directory = mkdtempSync(join(tmpdir(), 'vinext-staging-'));
  try {
    const childEnv = cloudflareEnvironment(plan, env);
    // Wrangler keeps the secrets a Worker has, so one that is not sent any more goes first.
    for (const name of held.filter(found => !previewSecrets.includes(found))) {
      execute(process.execPath, [wranglerBin, 'secret', 'delete', name, '--name', worker], { cwd: directory, env: childEnv });
    }
    const secretsPath = join(directory, 'secrets.json');
    writeFileSync(secretsPath, JSON.stringify(secrets), { mode: 0o600, flag: 'wx' });
    const tag = runTag(runId, randomUUID());
    // The last look before the upload.
    if (!await current()) return { state: 'superseded' };
    execute(process.execPath, [wranglerBin, 'deploy', '--config', configPath, '--secrets-file', secretsPath, '--tag', tag, '--message', shownMessage(repo, plan.sha, number)], { cwd: dirname(configPath), env: childEnv });
    let active, uploaded;
    for (let attempt = 0; attempt < 6; attempt++) {
      active = await activeOrUndefined(cloudflare, path);
      uploaded = (await listVersions(cloudflare, path)).find(version => version.annotations?.['workers/tag'] === tag);
      if (uploaded && active?.versions?.[0]?.version_id === uploaded.id) break;
      if (attempt < 5) await pause(2000);
    }
    assert(uploaded && active?.versions?.length === 1 && active.versions[0].version_id === uploaded.id && active.versions[0].percentage === 100, 'The staging Worker does not serve what was just uploaded');
    assertRequiredSecretBindings((await cloudflare(`${path}/versions/${uploaded.id}`)).resources?.bindings, previewSecrets);
    return { state: 'deployed' };
  } finally { rmSync(directory, { recursive: true, force: true }); }
}

// What deploy() does instead for a site with a staging Worker. Nothing here writes
// to the live Worker.
export async function deployThroughStaging(plan, { config, ...options }) {
  const { cloudflare, configPath } = options;
  const { repo, project } = plan;
  const worker = stagingWorkerName(project.worker_name);
  const livePath = scriptPath({ account_id: project.account_id, worker: project.worker_name });
  const before = await activeOrUndefined(cloudflare, livePath);
  // Before the first upload: refuses a Worker that is somebody else's.
  await shownOnStaging({ repo, account_id: project.account_id, worker }, cloudflare);
  writeFileSync(configPath, JSON.stringify(stagingConfig(config, plan)));
  const view = { ...plan, project: { ...project, worker_name: worker } };
  let result;
  if (plan.target === 'pr') {
    result = await deployNative(view, { ...options, previewUrl: pullAddress(plan.pr_number) });
    if (result.state === 'deployed') {
      assert(result.preview_url, `The Preview has no address pr-${plan.pr_number}.staging.<domain>: turn Preview on for the custom domain of ${worker}`);
      // The pull request's own address is up, so a failure here is reported beside it
      // and fails the run at its end.
      const staging = await show(plan, options).catch(error => {
        console.error(`Staging was not updated: ${error.message}`);
        return { state: 'failed' };
      });
      const staging_url = staging.state === 'deployed' ? result.preview_url.replace(`//pr-${plan.pr_number}.`, '//') : '';
      result = { ...result, staging_state: staging.state, staging_url, staging_shown: staging.shown ?? '' };
    }
  } else if (plan.target === 'shared') {
    result = await show(plan, options);
    // For main a newer push asks again. Nothing does for a pull request, and a
    // closed one may still be up.
    assert(result.state !== 'superseded' || !plan.shown_pr, `#${plan.shown_pr} changed before it could take over, so staging was not updated. If its own run does not put it there, run the workflow by hand on main`);
  } else {
    result = await deployNative(view, options);
  }
  assert(isDeepStrictEqual(await activeOrUndefined(cloudflare, livePath), before), 'The live Worker changed during this run, which only deploys to its staging Worker');
  return { ...result, staging_worker: true };
}

// A closed pull request's Preview, on the staging Worker and, from before the site
// had one, on the live Worker. Both are tried even if one fails.
export async function deletePreviews(plan, options) {
  const { project } = plan;
  const results = [], errors = [];
  for (const worker_name of [stagingWorkerName(project.worker_name), project.worker_name]) {
    try { results.push(await deletePreview({ ...plan, project: { ...project, worker_name } }, options)); }
    catch (error) { errors.push(error); }
  }
  if (errors.length) throw errors[0];
  return results.find(result => result.state === 'deleted') ?? results[0];
}
