// Commands of the service deploy workflow. Each job reads the source files at
// the dispatched commit itself; no configuration travels between jobs.
import { appendFileSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join, posix } from 'node:path';
import { pathToFileURL } from 'node:url';
import { assert } from '../vinext/config.mjs';
import { request } from '../vinext/deploy.mjs';
import { loadSecrets } from '../vinext/secrets.mjs';
import { assertProjectSlugOnMain } from '../vinext/source.mjs';
import { build } from './build.mjs';
import { minimumWranglerVersion, plan, unchangedDescription, usableWranglerVersion, validatePayload } from './contract.mjs';
import { deploy } from './deploy.mjs';
import { closeAnywhere, isShowable, nextPull, pullOf, stageAnywhere } from './staging.mjs';
import { parseJsonc } from './jsonc.mjs';

const readFile = async (repo, sha, name, github) => {
  const file = await github(`/repos/${repo}/contents/${name}?ref=${sha}`);
  assert(file?.type === 'file' && file.encoding === 'base64' && file.size > 0 && file.size <= 100000, `Missing or oversized source ${name}`);
  return parseJsonc(Buffer.from(file.content, 'base64').toString('utf8'), name);
};
const configPath = folder => posix.join(folder ?? '', 'wrangler.jsonc');

// wrangler.jsonc is the folder's own; package.json is always the repo's.
const fetchSource = async ({ repo, sha, folder }, github) => ({
  pkg: await readFile(repo, sha, 'package.json', github),
  wrangler: await readFile(repo, sha, configPath(folder), github),
});

const readLocal = (root, name) => parseJsonc(readFileSync(join(root, name), 'utf8'), name);

const outputTo = env => (name, value) => {
  assert(!/[\r\n]/.test(String(value)), 'Workflow outputs must be single-line values');
  if (env.GITHUB_OUTPUT) appendFileSync(env.GITHUB_OUTPUT, `${name}=${value}\n`);
};

// Reports what a deploy came to, for the log and the report job.
export async function finish({ state, since = '', url = '', shown = '', preview = '' }, env, pull) {
  const output = outputTo(env);
  output('state', state);
  output('since', since);
  output('url', url);
  output('shown', shown);
  output('preview', preview);
  if (preview) console.log(`#${pull} is at ${preview}`);
  console.log({
    superseded: 'A newer commit or pull request stands; nothing was uploaded.', unchanged: `Unchanged since ${since}; nothing was uploaded.`,
    kept: 'Staging shows something else; it was left alone.', absent: 'There is no staging Preview.', deleted: 'The staging Preview was deleted.',
    previewed: `Staging was left alone${shown ? `: it shows #${shown}` : ''}.`, cleared: 'Nothing is on staging now.', failed: 'Staging was not updated.',
  }[state] ?? (pull === undefined ? 'Every Worker is live.' : `Staging shows #${shown}: ${url}`));
  // Its own address is up and told above.
  assert(state !== 'failed', 'The pull request has its own address, but staging was not updated');
}

export async function main(command, env = process.env) {
  const output = outputTo(env);
  const github = (path, options) => request(`https://api.github.com${path}`, env.GH_TOKEN, options);
  const cloudflare = async (path, options) => (await request(`https://api.cloudflare.com/client/v4${path}`, env.CLOUDFLARE_API_TOKEN, options)).result;
  const payload = JSON.parse(env.PAYLOAD_JSON);
  const source = validatePayload(payload);
  const describe = result => console.log(`Service deploy: ${result.repo} · ${result.deployments.map(d => d.worker).join(', ')}`);
  const mainHead = async () => (await github(`/repos/${source.repo}/commits/heads/main`)).sha;
  // A pull request only ever selects the staging path.
  const pull = source.pr_number;
  const closed = pull !== undefined && source.pr_action === 'closed';
  // When one closes, the next open one is built in its place, as itself.
  const asPull = next => (next ? { ...payload, sha: next.sha, pr_number: next.number, pr_action: 'synchronize' } : payload);
  const chosen = () => (env.NEXT_PR ? JSON.parse(env.NEXT_PR) : undefined);

  // Before anything of the repo is read for building. A close request builds
  // only when another pull request takes its place, and is checked then: it must
  // always be able to remove what is there.
  // For staging or a folder only: the slug must be one that main names.
  const checkSlug = async () => {
    if (source.project_slug && (source.staging || source.folder)) await assertProjectSlugOnMain(source.repo, await mainHead(), source.project_slug, github);
  };
  if (command === 'plan' && !closed) await checkSlug();

  if (command === 'preflight') {
    output('owner', source.owner);
    output('repo_name', source.repo_name);
  } else if (command === 'plan' && closed) {
    const found = await nextPull(source.repo, pull, github);
    const next = found && { number: found.number, sha: found.head.sha };
    let version = minimumWranglerVersion;
    if (next) {
      try {
        await checkSlug();
        const effective = asPull(next);
        const result = plan(effective, await fetchSource(validatePayload(effective), github));
        describe(result);
        version = result.wrangler_version;
        output('next', JSON.stringify(next));
        output('checkout', next.sha);
      } catch (error) {
        // The closed one still has to leave staging.
        console.log(`#${next.number} cannot be shown: ${error.message}`);
      }
    }
    output('wrangler_version', version);
  } else if (command === 'plan') {
    // A folder is asked for after another deploy, so main may have moved on.
    // Nothing of a commit it has left is read, built or deployed.
    if (source.folder && pull === undefined && await mainHead() !== source.sha) {
      output('superseded', 'true');
      console.log('A newer commit is on main; this one is not built.');
      return;
    }
    // Nothing of a pull request is read or built unless GitHub vouches for it.
    if (pull !== undefined && !isShowable(await pullOf(source.repo, pull, github), source.repo, source.sha)) {
      output('superseded', 'true');
      console.log(`#${pull} is not an open, ready pull request of this repo into main at this commit; nothing is built.`);
      return;
    }
    const result = plan(payload, await fetchSource(source, github));
    describe(result);
    assert(source.folder || pull !== undefined || await mainHead() === source.sha, 'The requested commit is not the head of main');
    output('wrangler_version', result.wrangler_version);
  } else if (command === 'version') {
    // What is installed here runs beside the Cloudflare token, so for a pull
    // request it is main's pin, never the pull request's.
    if (pull !== undefined) {
      const pkg = await readFile(source.repo, await mainHead(), 'package.json', github);
      output('wrangler_version', usableWranglerVersion(pkg.devDependencies?.wrangler ?? pkg.dependencies?.wrangler));
    } else {
      // No head check: the deploy command reports a superseded commit itself.
      output('wrangler_version', plan(payload, await fetchSource(source, github)).wrangler_version);
    }
  } else if (command === 'build') {
    const files = { pkg: readLocal(env.APP_ROOT, 'package.json'), wrangler: readLocal(env.APP_ROOT, configPath(source.folder)) };
    const result = plan(asPull(closed ? chosen() : undefined), files);
    describe(result);
    build(result, files.wrangler, { appRoot: env.APP_ROOT, bundleRoot: env.BUNDLE_ROOT, env });
  } else if (command === 'secrets') {
    if (!source.project_slug) return;
    rmSync(env.SECRETS_FILE, { force: true });
    const infisical_env = pull === undefined ? 'prod' : 'staging';
    const values = await loadSecrets({ infisical_project_slug: source.project_slug, infisical_env, infisical_path: '/' }, { env });
    writeFileSync(env.SECRETS_FILE, JSON.stringify(values), { mode: 0o600, flag: 'wx' });
  } else if (command === 'deploy') {
    assert(env.CLOUDFLARE_API_TOKEN && env.GH_TOKEN, 'Missing deployment credentials');
    const options = { bundleRoot: env.BUNDLE_ROOT, secretsFile: source.project_slug ? env.SECRETS_FILE : undefined, wranglerBin: env.WRANGLER_BIN, env, github, cloudflare };
    let outcome;
    if (pull === undefined) {
      const files = await fetchSource(source, github);
      const result = plan(payload, files);
      describe(result);
      outcome = await deploy(result, files.wrangler, options);
    } else {
      // Main says which Worker a pull request may be shown on.
      const base = await readFile(source.repo, await mainHead(), configPath(source.folder), github);
      const next = closed && env.BUILD_RESULT === 'success' ? chosen() : undefined;
      const staging = { ...options, base, runId: Number(env.RUN_ID) };
      const closing = () => {
        assert(typeof base.name === 'string' && /^[a-z0-9][a-z0-9-]{0,62}$/.test(base.name), 'main\'s wrangler.jsonc names no Worker');
        return { repo: source.repo, number: pull, sha: source.sha, account_id: env.CLOUDFLARE_ACCOUNT_ID, worker: base.name };
      };
      if (closed && !next) {
        outcome = await closeAnywhere(closing(), staging);
      } else {
        const effective = asPull(next);
        const files = await fetchSource(validatePayload(effective), github);
        const result = plan(effective, files);
        describe(result);
        outcome = closed
          ? await closeAnywhere(closing(), staging, { plan: result, wrangler: files.wrangler })
          : await stageAnywhere(result, files.wrangler, staging);
      }
    }
    // After a close, the address is that of the one that took its place.
    await finish(outcome, env, (closed && chosen()?.number) || pull);
  } else if (command === 'status') {
    assert(['pending', 'success', 'failure'].includes(env.STATUS_STATE), 'Invalid commit status');
    const staging = pull !== undefined;
    const description = {
      superseded: staging && env.DEPLOY_SHOWN ? `Superseded: staging shows #${env.DEPLOY_SHOWN}` : 'Superseded by a newer commit',
      unchanged: unchangedDescription(env.DEPLOY_SINCE ?? ''),
      deployed: staging ? 'This pull request is on staging' : undefined,
      previewed: `Only at its own address${env.DEPLOY_SHOWN ? `: staging shows #${env.DEPLOY_SHOWN}` : ''}`,
    }[env.DEPLOY_STATE] ?? (staging ? `Staging deploy: ${env.STATUS_STATE}` : `Service deploy: ${env.STATUS_STATE}`);
    const contextOf = kind => `service-deploy/${kind}${source.folder ? `/${source.folder}` : ''}`;
    // After a close, the status belongs to the pull request now shown.
    const commit = closed && env.NEXT_PR ? chosen().sha : source.sha;
    const report = body => github(`/repos/${source.repo}/statuses/${commit}`, { method: 'POST', body: JSON.stringify(body) });
    await report({ state: env.STATUS_STATE, context: contextOf(staging ? 'staging' : 'production'), target_url: env.STAGING_URL || env.STATUS_URL, description });
    if (staging && env.PREVIEW_URL) await report({ state: 'success', context: contextOf('preview'), target_url: env.PREVIEW_URL, description: 'This pull request has its own address' });
  } else {
    throw new Error('Expected preflight, plan, version, build, secrets, deploy or status');
  }
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  main(process.argv[2]).catch(error => {
    console.error(error.message);
    process.exitCode = 1;
  });
}
