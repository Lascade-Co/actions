// Uploads the built bundles. Nothing from the source repo runs here, and the
// bundle is treated as untrusted: its build job ran the repo's code.
import { cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import { assert } from '../vinext/config.mjs';
import { run } from '../vinext/build.mjs';
import { listVersions } from '../vinext/deploy.mjs';
import { filesUnder, hashFile } from './build.mjs';
import { bindingNames, entryName, settingsFor, uploadConfig } from './contract.mjs';

// Files Wrangler might read as settings have no place among the modules.
const forbidden = path => path.split('/').some(part => part.startsWith('.') || part.startsWith('wrangler.'));

function checkArtifact(plan, wrangler, bundleRoot) {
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
  }
  plan.deployments.forEach((deployment, index) => {
    const entry = entryName(settingsFor(wrangler, deployment.env).main);
    assert(listed.includes(`${index}/bundle/${entry}`), `The artifact is missing ${entry}`);
  });
}

const workerPath = (plan, worker) => `/accounts/${plan.account_id}/workers/scripts/${worker}`;

async function snapshot(plan, deployment, cloudflare) {
  const path = workerPath(plan, deployment.worker);
  const [{ deployments }, secrets, { schedules }] = await Promise.all(
    [`${path}/deployments`, `${path}/secrets`, `${path}/schedules`].map(url => cloudflare(url)));
  assert(Array.isArray(deployments) && Array.isArray(secrets) && Array.isArray(schedules), 'Unexpected answer from Cloudflare');
  return { versions: deployments[0]?.versions ?? [], secrets: secrets.map(secret => secret.name), schedules: schedules.map(schedule => schedule.cron) };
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

// Where the Worker whose upload or check failed ended up.
async function outcome(plan, deployment, tag, cloudflare) {
  try {
    const uploaded = await tagged(plan, deployment, tag, cloudflare);
    if (!uploaded) return 'Not deployed';
    const { versions } = await snapshot(plan, deployment, cloudflare);
    return versions.some(version => version.version_id === uploaded) ? 'Live but failed checks' : 'Uploaded but not serving';
  } catch {
    return 'State unknown';
  }
}

export async function deploy(plan, wrangler, { bundleRoot, secretsFile, wranglerBin, env = process.env, execute = run, github, cloudflare, pause = ms => new Promise(resolve => setTimeout(resolve, ms)) }) {
  // Every refusal comes before the first upload.
  checkArtifact(plan, wrangler, bundleRoot);
  const values = secretsFile ? JSON.parse(readFileSync(secretsFile, 'utf8')) : {};
  const names = Object.keys(values);
  for (const deployment of plan.deployments) {
    const taken = bindingNames(settingsFor(wrangler, deployment.env));
    const clashes = names.filter(name => taken.has(name)).length;
    assert(clashes === 0, `${clashes} Infisical value(s) are named like something that is also a binding or var of ${deployment.worker}`);
  }
  const before = [];
  for (const deployment of plan.deployments) {
    try {
      before.push(await snapshot(plan, deployment, cloudflare));
    } catch (error) {
      if (!/^API request failed \((?:403|404)\)/.test(error.message)) throw error;
      throw new Error(`Worker ${deployment.worker} does not exist or the deploy token cannot reach it: an admin creates it first and adds it to the token. ${error.message}`);
    }
    assert(deployment.crons !== null || before.at(-1).schedules.length === 0,
      `${deployment.worker} has schedules but its config has no triggers: list them in triggers.crons, or set it to [] to remove them`);
  }
  if ((await github(`/repos/${plan.repo}/commits/main`)).sha !== plan.sha) return { state: 'superseded' };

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
      const tag = `svc-${plan.sha.slice(0, 12)}-${randomUUID()}`;
      try {
        execute(process.execPath, [wranglerBin, 'deploy', '--config', 'wrangler.json', '--no-bundle', '--tag', tag,
          '--message', `${plan.repo}@${plan.sha}`, ...(secretsPath ? ['--secrets-file', secretsPath] : [])], { cwd: directory, env: childEnv });
        let uploaded;
        for (let attempt = 0; attempt < 6 && !uploaded; attempt++) {
          if (attempt) await pause(2000);
          uploaded = await tagged(plan, deployment, tag, cloudflare);
        }
        const after = { ...await snapshot(plan, deployment, cloudflare), uploaded };
        await verify({ before: { secrets: [...new Set([...before[index].secrets, ...names])] }, after, deployment });
        results[deployment.worker] = 'Live';
      } catch (error) {
        results[deployment.worker] = await outcome(plan, deployment, tag, cloudflare);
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
