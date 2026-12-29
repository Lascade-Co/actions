// Uploads the built bundles. Nothing from the source repo runs here, and the
// bundle is treated as untrusted: its build job ran the repo's code.
import { cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import { tmpdir } from 'node:os';
import { join, posix } from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import { assert } from '../vinext/config.mjs';
import { run } from '../vinext/build.mjs';
import { listVersions, newest } from '../vinext/deploy.mjs';
import { filesUnder, hashFile } from './build.mjs';
import { bindingKind, bindingNames, configBindings, entryName, saysDeployed, settingsFor, uploadConfig, uploadMessage } from './contract.mjs';

// Files Wrangler might read as settings have no place among the modules.
const forbidden = path => path.split('/').some(part => part.startsWith('.') || part.startsWith('wrangler.'));

// The file Wrangler would read as this module's source map, found the way
// Wrangler finds it: the upload reads whatever path the comment names.
function sourceMapComment(content) {
  const prefix = '//# sourceMappingURL=';
  const lines = content.split('\n');
  for (let i = lines.length - 1; i >= 0; i--) {
    const line = lines[i].trim();
    if (line.length === 0) continue;
    if (line.startsWith(prefix)) return line.slice(prefix.length).trim();
    if (!line.startsWith('//#') && !line.startsWith('//@')) return undefined;
  }
  return undefined;
}

export function checkArtifact(plan, wrangler, bundleRoot) {
  const manifest = JSON.parse(readFileSync(join(bundleRoot, 'manifest.json'), 'utf8'));
  assert(manifest.repo === plan.repo && manifest.sha === plan.sha, 'The artifact was built for another commit');
  const listed = Object.keys(manifest.files).sort();
  const present = filesUnder(bundleRoot, 'The artifact').filter(path => path !== 'manifest.json');
  assert(isDeepStrictEqual(present, listed), 'The artifact\'s files differ from its manifest');
  for (const path of listed) {
    const [, index, kind, rest] = /^(\d+)\/(bundle|assets)\/(.+)$/.exec(path) ?? [];
    const deployment = plan.deployments[index];
    assert(deployment && (kind === 'bundle' ? !forbidden(rest) : settingsFor(wrangler, deployment.env).assets), 'The artifact holds a file that does not belong in it');
    assert(hashFile(join(bundleRoot, path)) === manifest.files[path], 'An artifact file changed after the build');
    if (kind !== 'bundle') continue;
    const map = sourceMapComment(readFileSync(join(bundleRoot, path), 'utf8'));
    if (map === undefined) continue;
    const target = posix.join(posix.dirname(path), map);
    assert(!map.startsWith('data:') && target.startsWith(`${index}/bundle/`) && listed.includes(target),
      'The artifact has a module whose source map comment names something other than a file of its bundle');
  }
  plan.deployments.forEach((deployment, index) => {
    const entry = entryName(settingsFor(wrangler, deployment.env).main);
    assert(listed.includes(`${index}/bundle/${entry}`), `The artifact is missing ${entry}`);
  });
  // Repo files the build used; they only ever add to what counts as changed.
  return Array.isArray(manifest.bundled) ? manifest.bundled.filter(path => typeof path === 'string') : [];
}

const workerPath = (plan, worker) => `/accounts/${plan.account_id}/workers/scripts/${worker}`;

export const secretTypes = ['secret_text', 'secret_key'];
const secretsOf = version => version.resources.bindings.filter(binding => secretTypes.includes(binding.type)).map(binding => binding.name);
const counted = (count, noun) => `${count} ${noun}${count === 1 ? '' : 's'}`;

async function versionDetail(plan, deployment, id, cloudflare) {
  const version = await cloudflare(`${workerPath(plan, deployment.worker)}/versions/${id}`);
  assert(Array.isArray(version?.resources?.bindings), 'Cloudflare returned no version bindings');
  return version;
}

async function activeVersions(plan, deployment, cloudflare) {
  const { deployments } = await cloudflare(`${workerPath(plan, deployment.worker)}/deployments`);
  assert(Array.isArray(deployments), 'Unexpected answer from Cloudflare');
  return deployments[0]?.versions ?? [];
}

async function schedulesOf(plan, deployment, cloudflare) {
  const { schedules } = await cloudflare(`${workerPath(plan, deployment.worker)}/schedules`);
  assert(Array.isArray(schedules), 'Unexpected answer from Cloudflare');
  return schedules.map(schedule => schedule.cron);
}

// Every upload names its repo in the version message (Vinext's do too). Versions
// made by a secret change or the dashboard have none.
// GitHub names are not case sensitive, and a hand deploy may give a short commit.
const repoOf = version => /^(Lascade-Co\/[A-Za-z0-9_.-]+)@[a-f0-9]{7,40}\b/i.exec(version.annotations?.['workers/message'] ?? '')?.[1];
const sameRepo = (left, right) => left?.toLowerCase() === right.toLowerCase();
const ownerSearch = 100;
const folderOf = version => / folder=(\S+)/.exec(version.annotations?.['workers/message'] ?? '')?.[1] ?? '';
const newestFirst = history => history.toSorted((a, b) => Date.parse(b.metadata.created_on) - Date.parse(a.metadata.created_on));

// The Worker as it is now: the upload inherits from the latest version, and the
// active ones are what serves.
export async function currentState(plan, deployment, cloudflare) {
  const active = await activeVersions(plan, deployment, cloudflare);
  const listed = await cloudflare(`${workerPath(plan, deployment.worker)}/secrets`);
  assert(Array.isArray(listed), 'Unexpected answer from Cloudflare');
  const history = await listVersions(cloudflare, workerPath(plan, deployment.worker));
  const latest = newest(history);
  const ids = [...new Set([latest?.id, ...active.map(version => version.version_id)].filter(Boolean))];
  const versions = await Promise.all(ids.map(id => versionDetail(plan, deployment, id, cloudflare)));
  const recent = newestFirst(history).slice(0, ownerSearch);
  // The newest repo named in the history, past any secret changes, and every
  // repo the latest and active versions name.
  const named = [recent.find(repoOf), ...history.filter(version => ids.includes(version.id))].filter(version => version && repoOf(version));
  const owners = named.map(repoOf);
  const folders = named.filter(version => sameRepo(repoOf(version), plan.repo)).map(folderOf);
  const own = recent.find(version => sameRepo(repoOf(version), plan.repo));
  const uploaded = own && await versionDetail(plan, deployment, own.id, cloudflare);
  const service = await cloudflare(`/accounts/${plan.account_id}/workers/services/${deployment.worker}`);
  const deployedFrom = service?.default_environment?.script?.last_deployed_from;
  return { active, versions, latest: versions[0], owners, folders, uploaded, deployedFrom, listed: listed.map(secret => secret.name), schedules: await schedulesOf(plan, deployment, cloudflare) };
}

// One repo cannot take over another's Worker and its secrets by accident.
export function checkOwner(plan, deployment, { owners, folders }, adopt) {
  const other = owners.find(owner => !sameRepo(owner, plan.repo));
  assert(!other, `Worker ${deployment.worker} belongs to ${other}: it was deployed from there`);
  const entry = `${plan.repo}:${deployment.worker}`;
  const adopted = (adopt ?? '').split(/\s+/).includes(entry);
  // Within one repo, a mistaken name in a config must not replace another of its Workers.
  const from = folder => (folder ? `folder ${folder}` : 'the repo root');
  const elsewhere = folders.find(folder => folder !== (plan.folder ?? ''));
  assert(elsewhere === undefined || adopted,
    `Worker ${deployment.worker} was last deployed from ${from(elsewhere)} of this repo, not from ${from(plan.folder)}. To move it, an admin adds ${entry} to the actions variable SERVICE_ADOPT`);
  // The name alone is enough only for the repo root's own Worker.
  if (owners.length || (!plan.folder && deployment.worker === plan.repo.split('/')[1])) return;
  assert(adopted,
    `Worker ${deployment.worker} has no deploy from a repo yet. If it belongs here, an admin adds ${entry} to the actions variable SERVICE_ADOPT (production environment; entries are separated by spaces), then re-runs this. The entry can go after the first deploy`);
}

// Bindings and vars as `kind name`; secrets are handled on their own.
const settingsOf = version => version.resources.bindings
  .filter(binding => !secretTypes.includes(binding.type))
  .map(binding => `${bindingKind(binding.type)} ${binding.name}`);

// Everything that would make an upload destroy or take over something.
function checkWorker(plan, wrangler, deployment, state, adopt) {
  const { worker } = deployment;
  assert(state.active.length <= 1 && state.active.every(version => version.percentage === 100),
    `${worker} has a traffic split: finish or roll back the gradual deployment first`);
  checkOwner(plan, deployment, state, adopt);
  // --strict would abort at the upload, after earlier Workers went live.
  assert(state.deployedFrom !== 'api', `${worker} was last changed through the API, so Wrangler's --strict would abort its upload. An admin checks what changed and deploys once by hand without --strict: see docs/service-deployment.md`);

  const latest = state.latest ? secretsOf(state.latest) : [];
  const secrets = new Set([...state.versions.flatMap(secretsOf), ...state.listed]);
  const dropped = [...secrets].filter(name => !latest.includes(name)).length;
  assert(dropped === 0, `The latest version of ${worker} lacks ${counted(dropped, 'secret')} that it serves now, so an upload would drop ${dropped === 1 ? 'it' : 'them'}. Restore with \`wrangler versions secret put\`, or accept the loss with \`wrangler versions deploy\`: see docs/service-deployment.md`);

  const settings = settingsFor(wrangler, deployment.env);
  const clashes = [...bindingNames(settings)].filter(name => secrets.has(name)).length;
  assert(clashes === 0, `${clashes} binding(s) or var(s) of ${worker} have the name of a secret already on the Worker, and would replace it`);

  // Something only in Cloudflare was either dropped from the config, if the
  // repo's last upload had it, or else added by hand.
  const declared = configBindings(settings);
  const undeclared = [...new Set(state.versions.flatMap(settingsOf))].filter(binding => !declared.has(binding));
  // After a rollback a serving version of this repo holds what its newest upload
  // may not.
  const ours = state.versions.filter(version => sameRepo(repoOf(version), plan.repo));
  const uploaded = new Set([state.uploaded, ...ours].filter(Boolean).flatMap(settingsOf));
  const byHand = undeclared.filter(binding => !uploaded.has(binding));
  assert(byHand.length === 0, `${worker} has bindings or vars in Cloudflare that the config does not declare and the repo never uploaded: ${byHand.join(', ')}. Add them to the config, or remove them in Cloudflare`);
  if (undeclared.length) console.log(`${worker}: removed from the config, so this upload drops ${undeclared.join(', ')}`);

  assert(deployment.crons !== null || state.schedules.length === 0,
    `${worker} has schedules but its config has no triggers: list them in triggers.crons, or set it to [] to remove them`);
  return [...secrets];
}

// Errors give counts only: a secret's name can be personal.
export async function verify({ before, after, deployment }) {
  const lost = before.secrets.filter(name => !after.secrets.includes(name)).length;
  assert(lost === 0, `${lost} ${lost === 1 ? 'secret that should exist is' : 'secrets that should exist are'} missing from ${deployment.worker}`);
  assert(after.uploaded && after.versions.length === 1 && after.versions[0].version_id === after.uploaded && after.versions[0].percentage === 100,
    `The new version of ${deployment.worker} does not have 100% of traffic`);
  assert(deployment.crons === null || isDeepStrictEqual([...after.schedules].sort(), [...deployment.crons].sort()),
    `The schedules of ${deployment.worker} differ from triggers.crons`);
}

const tagged = async (plan, deployment, tag, cloudflare) =>
  (await listVersions(cloudflare, workerPath(plan, deployment.worker))).find(version => version.annotations?.['workers/tag'] === tag)?.id;

// Where the Worker whose upload or check failed ended up. `ran` says Wrangler
// reported success.
async function outcome(plan, deployment, tag, cloudflare, ran) {
  try {
    const uploaded = await tagged(plan, deployment, tag, cloudflare);
    if (!uploaded) return ran ? 'State unknown' : 'Not deployed';
    const active = await activeVersions(plan, deployment, cloudflare);
    return active.some(version => version.version_id === uploaded) ? 'Live but failed checks' : 'Uploaded but not serving';
  } catch {
    return 'State unknown';
  }
}

// Cloudflare can lag a few seconds behind an upload, so a failed check or a 5xx
// is tried again. Nothing else is.
async function confirm(plan, deployment, tag, secrets, cloudflare, pause) {
  const attempts = 6;
  let uploaded;
  for (let attempt = 1; ; attempt++) {
    let after;
    try {
      uploaded ??= await tagged(plan, deployment, tag, cloudflare);
      if (uploaded) {
        after = {
          uploaded,
          versions: await activeVersions(plan, deployment, cloudflare),
          secrets: secretsOf(await versionDetail(plan, deployment, uploaded, cloudflare)),
          schedules: await schedulesOf(plan, deployment, cloudflare),
        };
      }
    } catch (error) {
      if (attempt === attempts || !/^API request failed \(5/.test(error.message)) throw error;
      await pause(2000);
      continue;
    }
    try {
      assert(after, `The uploaded version of ${deployment.worker} was not found`);
      return await verify({ before: { secrets }, after, deployment });
    } catch (error) {
      if (attempt === attempts) throw error;
      await pause(2000);
    }
  }
}

// Files at the repo root that change what a folder's bundle holds.
const rootBuildFiles = ['package.json', 'pnpm-lock.yaml', 'pnpm-workspace.yaml', 'tsconfig.json'];
// GitHub lists at most this many files in a comparison.
const comparisonLimit = 300;

// The commit whose code is serving: from the serving version, back over secret
// changes only, since anything else put there by hand is unknown code.
async function servingCommit(plan, deployment, cloudflare) {
  const active = await activeVersions(plan, deployment, cloudflare);
  if (active.length !== 1 || active[0].percentage !== 100) return undefined;
  const history = newestFirst(await listVersions(cloudflare, workerPath(plan, deployment.worker)));
  const from = history.findIndex(version => version.id === active[0].version_id);
  if (from < 0) return undefined;
  for (const version of history.slice(from, from + ownerSearch)) {
    if (repoOf(version)) {
      return sameRepo(repoOf(version), plan.repo) && folderOf(version) === plan.folder
        ? /@([a-f0-9]{7,40})/i.exec(version.annotations['workers/message'])[1] : undefined;
    }
    if (version.annotations?.['workers/triggered_by'] !== 'secret') return undefined;
  }
  return undefined;
}

// Whether a folder's Worker needs a deploy: `since` is the serving commit when it
// does not, else `why` says what was in the way. Every doubt, a failed request
// included, deploys.
async function compareWithLive(plan, deployment, watched, cloudflare, github) {
  try {
    const commit = await servingCommit(plan, deployment, cloudflare);
    if (!commit) return { why: 'no serving commit' };
    if (deployment.crons !== null && !isDeepStrictEqual((await schedulesOf(plan, deployment, cloudflare)).sort(), [...deployment.crons].sort())) return { why: 'schedules differ' };
    // An upload that went live can still have failed afterwards.
    const statuses = await github(`/repos/${plan.repo}/commits/${commit}/statuses?per_page=100`);
    const last = statuses.find(status => status.context === `service-deploy/production/${plan.folder}`);
    if (last?.state !== 'success') return { why: `status of ${commit.slice(0, 12)} is ${last?.state ?? 'missing'}` };
    if (!saysDeployed(last.description)) return { why: `status of ${commit.slice(0, 12)} does not say it was deployed` };
    const { status, files } = await github(`/repos/${plan.repo}/compare/${commit}...${plan.sha}`);
    // Anything but a straight line forward would hide changes.
    if (!['ahead', 'identical'].includes(status)) return { why: `comparison is ${status}` };
    if (!Array.isArray(files) || files.length >= comparisonLimit) return { why: 'comparison is cut off' };
    const matters = name => typeof name === 'string' && watched.some(path => name === path || name.startsWith(`${path}/`));
    const changed = files.flatMap(file => [file.filename, file.previous_filename]).find(matters);
    return changed === undefined ? { since: commit } : { why: `changed: ${changed}` };
  } catch (error) {
    return { why: error.message };
  }
}

export async function deploy(plan, wrangler, { bundleRoot, secretsFile, wranglerBin, env = process.env, execute = run, github, cloudflare, pause = ms => new Promise(resolve => setTimeout(resolve, ms)) }) {
  // Every refusal comes before the first upload.
  assert(plan.account_id === env.CLOUDFLARE_ACCOUNT_ID, 'account_id in wrangler.jsonc is not the account this runner deploys to');
  const bundled = checkArtifact(plan, wrangler, bundleRoot);
  const superseded = async () => (await github(`/repos/${plan.repo}/commits/heads/main`)).sha !== plan.sha;
  // A folder is asked for after another deploy, so main may have moved on: the
  // newer commit gets its own request. Then skip what has not changed.
  if (plan.folder) {
    if (await superseded()) return { state: 'superseded' };
    const watched = [plan.folder, ...plan.watch, ...rootBuildFiles, ...bundled];
    const results = [];
    for (const deployment of plan.infisical_project_slug ? [] : plan.deployments) {
      const result = await compareWithLive(plan, deployment, watched, cloudflare, github);
      if (result.why) console.log(`${deployment.worker}: deploying, ${result.why}`);
      results.push(result);
    }
    if (results.length && results.every(result => result.since)) return { state: 'unchanged', since: results[0].since };
  }
  let values = secretsFile ? JSON.parse(readFileSync(secretsFile, 'utf8')) : {};
  // A folder or a staging service takes only what its config requires, so no
  // other name in the Infisical project arrives by surprise. A required name
  // Infisical lacks may already be on the Worker; Wrangler checks that.
  if (secretsFile && (plan.folder || plan.staging)) {
    const required = plan.deployments.flatMap(deployment => settingsFor(wrangler, deployment.env).secrets?.required ?? []);
    const all = Object.keys(values).length;
    values = Object.fromEntries(Object.entries(values).filter(([name]) => required.includes(name)));
    const ignored = all - Object.keys(values).length;
    if (ignored > 0) console.log(`${ignored} Infisical value(s) are not in secrets.required and are not sent`);
  }
  const names = Object.keys(values);
  for (const deployment of plan.deployments) {
    const taken = bindingNames(settingsFor(wrangler, deployment.env));
    const clashes = names.filter(name => taken.has(name)).length;
    assert(clashes === 0, `${clashes} Infisical value(s) are named like something that is also a binding or var of ${deployment.worker}`);
  }
  const secretsBefore = [];
  for (const deployment of plan.deployments) {
    let state;
    try {
      state = await currentState(plan, deployment, cloudflare);
    } catch (error) {
      if (!/^API request failed \((?:403|404)\)/.test(error.message)) throw error;
      throw new Error(`Worker ${deployment.worker} does not exist or the deploy token cannot reach it: an admin creates it first and adds it to the token. ${error.message}`);
    }
    secretsBefore.push(checkWorker(plan, wrangler, deployment, state, env.SERVICE_ADOPT));
  }
  if (await superseded()) return { state: 'superseded' };

  const results = {};
  const work = mkdtempSync(join(tmpdir(), 'service-deploy-'));
  try {
    let secretsPath;
    if (names.length) {
      secretsPath = join(work, 'secrets.json');
      writeFileSync(secretsPath, JSON.stringify(values), { mode: 0o600 });
    }
    const childEnv = {
      PATH: env.PATH, HOME: env.HOME, CLOUDFLARE_API_TOKEN: env.CLOUDFLARE_API_TOKEN,
      CLOUDFLARE_ACCOUNT_ID: plan.account_id, WRANGLER_SEND_METRICS: 'false', CI: 'true',
    };
    for (const [index, deployment] of plan.deployments.entries()) {
      const tag = `svc-${plan.sha.slice(0, 12)}-${randomUUID()}`;
      let ran = false;
      try {
        // Wrangler reads .env files beside its config, so this folder holds only what is written here.
        const directory = join(work, String(index));
        mkdirSync(directory);
        cpSync(join(bundleRoot, String(index), 'bundle'), join(directory, 'bundle'), { recursive: true });
        const config = uploadConfig(wrangler, deployment);
        if (config.assets) {
          // An empty assets folder does not survive packing.
          const source = join(bundleRoot, String(index), 'assets');
          mkdirSync(join(directory, 'assets'));
          if (existsSync(source)) cpSync(source, join(directory, 'assets'), { recursive: true });
        }
        writeFileSync(join(directory, 'wrangler.json'), JSON.stringify(config));
        // --strict: stop instead of overriding changes made outside Wrangler.
        execute(process.execPath, [wranglerBin, 'deploy', '--config', 'wrangler.json', '--no-bundle', '--strict', '--tag', tag,
          '--message', uploadMessage(plan), ...(secretsPath ? ['--secrets-file', secretsPath] : [])], { cwd: directory, env: childEnv });
        ran = true;
        await confirm(plan, deployment, tag, [...new Set([...secretsBefore[index], ...names])], cloudflare, pause);
        results[deployment.worker] = 'Live';
      } catch (error) {
        results[deployment.worker] = await outcome(plan, deployment, tag, cloudflare, ran);
        for (const later of plan.deployments.slice(index + 1)) results[later.worker] = 'Not deployed';
        const summary = Object.entries(Object.groupBy(Object.keys(results), worker => results[worker]))
          .map(([state, workers]) => `${state}: ${workers.join(', ')}.`).join(' ');
        throw new Error(`Deployment stopped, nothing was rolled back. ${summary} Cause: ${error.message}`);
      }
    }
    return { state: 'deployed' };
  } finally {
    rmSync(work, { recursive: true, force: true });
  }
}
