// Commands of the service deploy workflow. Each job reads the source files at
// the dispatched commit itself; no configuration travels between jobs.
import { appendFileSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join, posix } from 'node:path';
import { pathToFileURL } from 'node:url';
import { assert } from '../vinext/config.mjs';
import { request } from '../vinext/deploy.mjs';
import { loadSecrets } from '../vinext/secrets.mjs';
import { build } from './build.mjs';
import { plan, unchangedDescription, validatePayload } from './contract.mjs';
import { deploy } from './deploy.mjs';
import { parseJsonc } from './jsonc.mjs';

// wrangler.jsonc is the folder's own; package.json is always the repo's.
async function fetchSource({ repo, sha, folder }, github) {
  const read = async name => {
    const file = await github(`/repos/${repo}/contents/${name}?ref=${sha}`);
    assert(file?.type === 'file' && file.encoding === 'base64' && file.size > 0 && file.size <= 100000, `Missing or oversized source ${name}`);
    return parseJsonc(Buffer.from(file.content, 'base64').toString('utf8'), name);
  };
  return { pkg: await read('package.json'), wrangler: await read(posix.join(folder ?? '', 'wrangler.jsonc')) };
}

const readLocal = (root, name) => parseJsonc(readFileSync(join(root, name), 'utf8'), name);

export async function main(command, env = process.env) {
  const output = (name, value) => {
    assert(!/[\r\n]/.test(String(value)), 'Workflow outputs must be single-line values');
    if (env.GITHUB_OUTPUT) appendFileSync(env.GITHUB_OUTPUT, `${name}=${value}\n`);
  };
  const github = (path, options) => request(`https://api.github.com${path}`, env.GH_TOKEN, options);
  const payload = JSON.parse(env.PAYLOAD_JSON);
  const source = validatePayload(payload);
  const describe = result => console.log(`Service deploy: ${result.repo} · ${result.deployments.map(d => d.worker).join(', ')}`);

  if (command === 'preflight') {
    output('owner', source.owner);
    output('repo_name', source.repo_name);
  } else if (command === 'plan') {
    const isHead = async () => (await github(`/repos/${source.repo}/commits/heads/main`)).sha === source.sha;
    // A folder is asked for after another deploy, so main may have moved on.
    // Nothing of a commit it has left is read, built or deployed.
    if (source.folder && !await isHead()) {
      output('superseded', 'true');
      console.log('A newer commit is on main; this one is not built.');
      return;
    }
    const result = plan(payload, await fetchSource(source, github));
    describe(result);
    assert(source.folder || await isHead(), 'The requested commit is not the head of main');
    output('wrangler_version', result.wrangler_version);
  } else if (command === 'version') {
    // No head check: the deploy command reports a superseded commit itself.
    output('wrangler_version', plan(payload, await fetchSource(source, github)).wrangler_version);
  } else if (command === 'build') {
    const files = { pkg: readLocal(env.APP_ROOT, 'package.json'), wrangler: readLocal(env.APP_ROOT, posix.join(source.folder ?? '', 'wrangler.jsonc')) };
    const result = plan(payload, files);
    describe(result);
    build(result, files.wrangler, { appRoot: env.APP_ROOT, bundleRoot: env.BUNDLE_ROOT, env });
  } else if (command === 'secrets') {
    if (!source.project_slug) return;
    rmSync(env.SECRETS_FILE, { force: true });
    const values = await loadSecrets({ infisical_project_slug: source.project_slug, infisical_env: 'prod', infisical_path: '/' }, { env });
    writeFileSync(env.SECRETS_FILE, JSON.stringify(values), { mode: 0o600, flag: 'wx' });
  } else if (command === 'deploy') {
    assert(env.CLOUDFLARE_API_TOKEN && env.GH_TOKEN, 'Missing deployment credentials');
    const files = await fetchSource(source, github);
    const result = plan(payload, files);
    describe(result);
    const cloudflare = async path => (await request(`https://api.cloudflare.com/client/v4${path}`, env.CLOUDFLARE_API_TOKEN)).result;
    const { state, since = '' } = await deploy(result, files.wrangler, {
      bundleRoot: env.BUNDLE_ROOT, secretsFile: source.project_slug ? env.SECRETS_FILE : undefined,
      wranglerBin: env.WRANGLER_BIN, env, github, cloudflare,
    });
    output('state', state);
    output('since', since);
    console.log({ superseded: 'A newer commit is on main; nothing was uploaded.', unchanged: `Unchanged since ${since}; nothing was uploaded.` }[state] ?? 'Every Worker is live.');
  } else if (command === 'status') {
    assert(['pending', 'success', 'failure'].includes(env.STATUS_STATE), 'Invalid commit status');
    const description = {
      superseded: 'Superseded by a newer commit',
      unchanged: unchangedDescription(env.DEPLOY_SINCE ?? ''),
    }[env.DEPLOY_STATE] ?? `Service deploy: ${env.STATUS_STATE}`;
    const context = `service-deploy/production${source.folder ? `/${source.folder}` : ''}`;
    await github(`/repos/${source.repo}/statuses/${source.sha}`, { method: 'POST', body: JSON.stringify({ state: env.STATUS_STATE, context, target_url: env.STATUS_URL, description }) });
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
