// A site's staging Worker: <worker>-staging, whose custom domain staging.<domain>
// serves its own production, with each pull request's Preview one label below.
// `infra` makes it; until the deploy token can reach it, a site has none. The
// service runner uses this file for its services too.
//
// It imports deploy.mjs, so deploy() is handed deployThroughStaging by cli.mjs.
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import { assert, bindingKeys, stagingKeyNames } from './config.mjs';
import { activeOrUndefined, assertRequiredSecretBindings, cloudflareEnvironment, deletePreview, deployNative, isCurrent, listVersions, newest, removePreview } from './deploy.mjs';
import { hasStaleSecrets, isOutrun, isShowable, orNull, pullOf, runTag, shownMessage } from './shared-preview.mjs';
import { stagingAccessNames } from './staging-access.mjs';

export const stagingWorkerName = worker => `${worker}-staging`;
// Errors a caller may act on: `not-ours`, `no-address`, `overtaken`.
function check(condition, code, message) {
  if (!condition) throw Object.assign(new Error(message), { code });
}
const scriptPath = ({ account_id, worker }) => `/accounts/${account_id}/workers/scripts/${worker}`;

const wait = ms => new Promise(resolve => setTimeout(resolve, ms));
// A rate limit, a server's fault or a lost connection may pass; nothing else does.
const mayPass = error => /^API request failed \((?:429|5\d\d)\)/.test(error.message) || error instanceof TypeError || ['TimeoutError', 'AbortError'].includes(error.name);
async function patiently(ask, { pause = wait, stopped = () => false } = {}) {
  for (const delay of [500, 1000, undefined]) {
    try { return await ask(); }
    catch (error) {
      if (delay === undefined || !mayPass(error)) throw error;
      await pause(delay);
      if (stopped()) throw error;
    }
  }
}

// Whether the site has a staging Worker, for a run that may stop. A refusal (400,
// 401, 403) or a missing Worker (404) means it has none; any other answer that does
// not show a served version says nothing, so it throws.
export async function hasStagingWorker({ account_id, worker }, cloudflare, options) {
  const name = stagingWorkerName(worker);
  if (name.length > 63) return false;
  let result;
  try {
    result = await patiently(() => cloudflare(`${scriptPath({ account_id, worker: name })}/deployments`), options);
  } catch (error) {
    if (/^API request failed \((?:400|401|403|404)\)/.test(error.message)) return false;
    throw error;
  }
  assert(Array.isArray(result?.deployments) && typeof result.deployments[0]?.versions?.[0]?.version_id === 'string', `Cloudflare gave an unexpected answer about the Worker ${name}`);
  return true;
}

// The same for a production deploy, which must not depend on it: true only for a
// staging Worker that is there and is this site's. Never throws, and gives up after
// `limit` milliseconds.
export async function provenStagingWorker({ repo, account_id, worker }, cloudflare, { limit = 12000, pause, log = console.log } = {}) {
  let timer, over = false;
  const abandoned = new AbortController();
  const late = new Promise((_, reject) => { timer = setTimeout(() => { over = true; reject(new Error('no answer in time')); }, limit); });
  const asking = path => cloudflare(path, { signal: abandoned.signal });
  const ask = async () => {
    if (!await hasStagingWorker({ account_id, worker }, asking, { pause, stopped: () => over })) throw new Error('there is none, or the deploy token cannot reach it');
    await patiently(() => shownOnStaging({ repo, account_id, worker: stagingWorkerName(worker) }, asking), { pause, stopped: () => over });
  };
  try {
    await Promise.race([ask(), late]);
    return true;
  } catch (error) {
    log(`No staging Worker taken into account, so the live Worker keeps the addresses wrangler.jsonc gives it: ${error.message}`);
    return false;
  } finally {
    clearTimeout(timer);
    // A request that still hangs would keep the run open.
    abandoned.abort();
  }
}

// The code and how it is built. Everything else on the staging Worker comes from
// `previews`, so a key that is not listed here is never carried over.
const codeKeys = ['account_id', 'compatibility_date', 'compatibility_flags', 'main', 'assets', 'rules', 'jsx_factory', 'jsx_fragment', 'no_bundle', 'upload_source_maps', 'exports', 'secrets'];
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
  // Its class lives on the live Worker, with the live data, or needs one made here.
  assert((previews.durable_objects?.bindings ?? []).every(({ script_name }) => script_name && ![live, stagingWorkerName(live)].includes(script_name)), 'previews has a Durable Object class of this Worker, which can\'t be on a staging Worker yet; remove it from previews');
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
// it is the placeholder if it binds nothing but `infra`'s own key. A Worker that is
// somebody else's is refused: a site's live Worker may have a name that ends like this
// too.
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
    check(!/^Lascade-Co\//i.test(message), 'not-ours', notOurs);
  }
  // Part of a key passes here too: hasKey says what is wrong with it.
  check(bindings.every(binding => binding.type === 'secret_text' && stagingKeyNames.includes(binding.name)), 'not-ours', notOurs);
  return { shown: undefined, secrets };
}

// Whether a setting does anything: an empty one, or one that is switched off, doesn't.
const isSet = value => (value && typeof value === 'object'
  ? (value.enabled === false ? Object.values(value).some(part => part && typeof part === 'object' && isSet(part)) : Object.values(value).some(isSet))
  : ![undefined, null, false, ''].includes(value));

// Whether the staging Worker has a key of its own: the three secrets, on the Worker
// (`held`) and in the Preview base settings, from where a new Preview takes them. Only
// names are looked at. Half a key is refused, and so is anything else in the base
// settings of a Worker with a key, since every Preview would get that too. A deploy
// token that may not read those settings matters only when the Worker holds a key.
async function hasKey({ account_id, worker }, held, cloudflare, pause) {
  let found;
  try { found = await patiently(() => cloudflare(`/accounts/${account_id}/workers/workers/${worker}`), { pause }); }
  catch (error) {
    const keyed = stagingKeyNames.some(name => held.includes(name));
    check(!keyed || !/^API request failed \(403\)/.test(error.message), 'key', `The deploy token may not read the Preview base settings of ${worker} (403), which its staging key needs. Give the token the role Workers Admin for the whole account, then run this again`);
    if (keyed || !/^API request failed \((?:400|401|403|404)\)/.test(error.message)) throw error;
    console.log(`The deploy token could not read the Preview base settings of ${worker}, which holds no staging key: none is used.`);
    return false;
  }
  assert(found && typeof found === 'object' && !Array.isArray(found), `Cloudflare gave an unexpected answer about the Worker ${worker}`);
  const { env, ...others } = found.previews_base_config ?? {};
  const base = Object.fromEntries(Object.entries(env ?? {}).filter(([, binding]) => binding));
  const missing = {
    'on the Worker': stagingKeyNames.filter(name => !held.includes(name)),
    'in its Preview base settings': stagingKeyNames.filter(name => base[name]?.type !== 'secret_text'),
  };
  const places = Object.entries(missing).filter(([, names]) => names.length);
  if (Object.values(missing).every(names => names.length === stagingKeyNames.length)) return false;
  check(places.length === 0, 'key', `The staging key of ${worker} is incomplete: ${places.map(([place, names]) => `${names.join(', ')} missing ${place}`).join('; ')}. infra puts the key there and repairs it: let it run, then run this again`);
  const foreign = [...Object.keys(base).filter(name => !stagingKeyNames.includes(name)), ...Object.keys(others).filter(name => isSet(others[name]))];
  check(foreign.length === 0, 'key', `The Preview base settings of ${worker} also hold ${foreign.join(', ')}, which every Preview would get. Only the staging key, which infra sets, may be there: remove the rest in Cloudflare, then run this again`);
  return true;
}

// The same for deploy() and the service runner, before they prepare an upload.
export async function stagingKey({ repo, project }, { cloudflare, pause }) {
  const info = { repo, account_id: project.account_id, worker: stagingWorkerName(project.worker_name) };
  return hasKey(info, (await shownOnStaging(info, cloudflare)).secrets, cloudflare, pause);
}
// The bundle was made for one answer or the other.
const checkKey = async (info, held, { key = false, cloudflare, pause }) =>
  check(await hasKey(info, held, cloudflare, pause) === key, 'key', `infra ${key ? 'took the staging key from' : 'gave a staging key to'} ${info.worker} during this run: run it again`);

// Queue consumers are set on the queue, not in the config, so one put there by hand
// would keep running. The token may not reach queues; that is said, not refused.
async function consumedQueue({ account_id, worker }, cloudflare) {
  const seen = new Set();
  try {
    for (let page = 1; page <= 100; page++) {
      const queues = await cloudflare(`/accounts/${account_id}/queues?page=${page}`);
      assert(Array.isArray(queues), 'Cloudflare gave an unexpected list of queues');
      const fresh = queues.filter(queue => !seen.has(queue.queue_name));
      if (!fresh.length) return undefined;
      for (const { queue_name, consumers } of fresh) {
        if (consumers?.some(consumer => [consumer.script, consumer.script_name, consumer.service].includes(worker))) return queue_name;
        seen.add(queue_name);
      }
    }
    throw new Error('The list of queues has too many pages');
  } catch (error) {
    if (!/^API request failed \((?:400|401|403|404)\)/.test(error.message)) throw error;
    console.log('The deploy token could not look for queue consumers on the staging Worker.');
    return undefined;
  }
}

// The pull request's address on the staging Worker, if Cloudflare gave it.
const pullAddress = number => urls => urls.filter(url => typeof url === 'string').map(url => (/^[a-z]+:\/\//i.test(url) ? url : `https://${url}`).replace(/\/$/, ''))
  .find(url => new RegExp(`^https://pr-${number}\\.staging\\.[a-z0-9.-]+$`).test(url)) ?? '';

// Deploys the bundle to the staging Worker itself, so that staging.<domain> shows
// it. `plan` is a pull request's own (it wants the place, and the newest run wins)
// or a `shared` one, which only fills in when no open pull request is shown. With
// `empty` it is the placeholder, which only replaces a pull request that is gone.
// `keepDrafts` leaves any open one where it is, a draft or one with a new base too.
async function show(plan, { empty = false, keepDrafts = false, key = false, github, cloudflare, runId, previewSecrets, secrets, configPath, wranglerBin, env, execute, pause }) {
  assert(Number.isSafeInteger(runId) && runId > 0, 'A run id is required');
  const { repo, project } = plan;
  const worker = stagingWorkerName(project.worker_name);
  const info = { repo, account_id: project.account_id, worker };
  const path = scriptPath(info);
  const number = plan.target === 'pr' ? plan.pr_number : plan.shown_pr;
  const current = async () => empty || isCurrent({ ...plan, target: 'shared', shown_pr: number }, github);
  const { shown, secrets: held } = await shownOnStaging(info, cloudflare);
  if (plan.target === 'pr') {
    if (await isOutrun(shown, { repo, number, runId, github })) return { state: 'superseded', shown: shown.number };
  } else if (shown?.number) {
    const pull = await pullOf(repo, shown.number, github);
    if (keepDrafts ? pull.state === 'open' : isShowable(pull, repo)) return { state: 'kept', shown: shown.number };
  }
  if (empty && !shown?.number) return { state: 'absent' };
  const { schedules } = await cloudflare(`${path}/schedules`);
  assert(Array.isArray(schedules) && schedules.length === 0, `The staging Worker ${worker} has a schedule, which would run unmerged code by itself; remove it in Cloudflare`);
  const queue = await consumedQueue(info, cloudflare);
  assert(queue === undefined, `The staging Worker ${worker} consumes the queue ${queue}, which would run unmerged code by itself; remove that consumer in Cloudflare`);
  if (!await current()) return { state: 'superseded' };
  // The placeholder replaces a closed pull request whatever the state of the key.
  if (!empty) await checkKey(info, held, { key, cloudflare, pause });
  const keyNames = key ? stagingKeyNames : empty ? stagingKeyNames.filter(name => held.includes(name)) : [];
  const directory = mkdtempSync(join(tmpdir(), 'vinext-staging-'));
  try {
    const childEnv = cloudflareEnvironment(plan, env);
    // Wrangler keeps the secrets a Worker has, so one that is not sent any more goes
    // first. The Worker's own key is `infra`'s and stays.
    for (const name of held.filter(found => ![...previewSecrets, ...keyNames].includes(found))) {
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
    const { bindings } = (await cloudflare(`${path}/versions/${uploaded.id}`)).resources ?? {};
    check(!Array.isArray(bindings) || stagingKeyNames.every(name => keyNames.includes(name) === bindings.some(binding => binding.name === name)), 'key', `infra changed the staging key of ${worker} during this run: run it again`);
    assertRequiredSecretBindings(bindings, [...previewSecrets, ...keyNames]);
    return { state: 'deployed' };
  } finally { rmSync(directory, { recursive: true, force: true }); }
}

// What deploy() does instead for a site with a staging Worker. Nothing here writes
// to the live Worker.
export async function deployThroughStaging(plan, { config, ...options }) {
  const { cloudflare, configPath, key = false } = options;
  const { repo, project } = plan;
  const worker = stagingWorkerName(project.worker_name);
  const livePath = scriptPath({ account_id: project.account_id, worker: project.worker_name });
  const before = await activeOrUndefined(cloudflare, livePath);
  // Before the first upload: refuses a Worker that is somebody else's.
  const info = { repo, account_id: project.account_id, worker };
  await checkKey(info, (await shownOnStaging(info, cloudflare)).secrets, options);
  writeFileSync(configPath, JSON.stringify(stagingConfig(config, plan)));
  const view = { ...plan, project: { ...project, worker_name: worker } };
  if (plan.target !== 'shared') {
    // Wrangler keeps a Preview's earlier secrets, so one that holds any that is not
    // sent now goes first. It holds nothing that cannot be made again. With a key every
    // Preview does: only a new one gets the base settings, and so the host list of today.
    const latest = await orNull(cloudflare(`/accounts/${project.account_id}/workers/workers/${worker}/previews/${encodeURIComponent(project.preview_name)}/deployments/latest`));
    if (key || hasStaleSecrets(latest, [...options.previewSecrets, ...stagingAccessNames])) {
      if (!await options.beforeApp()) return { state: 'superseded', staging_worker: true };
      await removePreview(view, options);
    }
  }
  let result;
  if (plan.target === 'pr') {
    result = await deployNative(view, { ...options, previewUrl: pullAddress(plan.pr_number) });
    if (result.state === 'deployed') {
      check(result.preview_url, 'no-address', `The Preview has no address pr-${plan.pr_number}.staging.<domain>: turn Preview on for the custom domain of ${worker}`);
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
    if (result.state === 'deployed' && plan.shown_pr) {
      // Its own Preview, if it has one there, tells the address.
      const own = await orNull(cloudflare(`/accounts/${project.account_id}/workers/workers/${worker}/previews/pr-${plan.shown_pr}`));
      const url = pullAddress(plan.shown_pr)(own?.urls ?? []);
      if (url) result = { ...result, staging_url: url.replace(`//pr-${plan.shown_pr}.`, '//') };
    }
    // For main a newer push asks again. Nothing does for a pull request, and a
    // closed one may still be up.
    check(result.state !== 'superseded' || !plan.shown_pr, 'overtaken', `#${plan.shown_pr} changed before it could take over, so staging was not updated. If its own run does not put it there, run the workflow by hand on main`);
  } else {
    result = await deployNative(view, options);
  }
  assert(isDeepStrictEqual(await activeOrUndefined(cloudflare, livePath), before), 'The live Worker changed during this run, which only deploys to its staging Worker');
  return { ...result, staging_worker: true };
}

// The placeholder, as the other tool puts it there first, in an upload of its own.
async function withPlaceholder({ account_id, worker }, extra, use) {
  const directory = mkdtempSync(join(tmpdir(), 'staging-placeholder-'));
  try {
    writeFileSync(join(directory, 'placeholder.mjs'), "export default { fetch: () => new Response('Nothing is on staging yet.', { status: 404 }) };\n");
    const configPath = join(directory, 'wrangler.json');
    writeFileSync(configPath, JSON.stringify({ name: stagingWorkerName(worker), account_id, compatibility_date: '2025-09-01', main: 'placeholder.mjs', no_bundle: true, workers_dev: false, preview_urls: false, ...extra }));
    return await use(configPath);
  } finally { rmSync(directory, { recursive: true, force: true }); }
}

// Whether a pull request's Preview on the staging Worker has our address, for a
// staging Worker that has shown nothing yet. If its Preview does not say so, one with
// the placeholder is made to find out: no code or secret goes there before.
export async function hasAddress({ account_id, worker }, number, { cloudflare, pause = wait, execute, wranglerBin, env }) {
  const path = `/accounts/${account_id}/workers/workers/${stagingWorkerName(worker)}/previews/pr-${number}`;
  const found = async () => Boolean(pullAddress(number)((await orNull(cloudflare(path)))?.urls ?? []));
  if (await found()) return true;
  await withPlaceholder({ account_id, worker }, { previews: {} }, async configPath => {
    execute(process.execPath, [wranglerBin, 'preview', '--name', `pr-${number}`, '--config', configPath, '--json', '--ignore-base-config', '--message', 'placeholder', '--tag', `placeholder-${randomUUID().slice(0, 8)}`],
      { cwd: dirname(configPath), env, stdio: ['ignore', 'ignore', 'inherit'] });
  });
  // Cloudflare may list it a little later: 20 seconds in all.
  for (let look = 0; look <= 10; look++) {
    if (look > 0) await pause(2000);
    if (await found()) return true;
  }
  return false;
}

// Puts the placeholder back when staging shows a pull request that is gone, for a
// service, which has nothing else to show there. `worker` is the live one.
export async function emptyStaging({ repo, account_id, worker, sha }, options) {
  const plan = { target: 'shared', repo, sha, project: { account_id, worker_name: worker, runtime_secrets: [] } };
  const result = await withPlaceholder({ account_id, worker }, {}, configPath => show(plan, { ...options, empty: true, keepDrafts: true, configPath, secrets: {}, previewSecrets: [] }));
  return result.state === 'deployed' ? { state: 'cleared' } : result;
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
