// What a pull request may take only once main has it: preview bindings and the
// Infisical project.
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { bindingKeys } from './config.mjs';
import { assertBaseWorker, assertGrantedByMain, assertProjectSlugOnMain, previewBindingsBeyond, resolveCleanup } from './source.mjs';
import { deploy } from './deploy.mjs';

const repo = 'Lascade-Co/example-web';
const sha = 'a'.repeat(40), baseSha = 'b'.repeat(40), mainSha = 'c'.repeat(40);
const account = 'd'.repeat(32);
const file = value => { const text = typeof value === 'string' ? value : JSON.stringify(value); return { type: 'file', encoding: 'base64', content: Buffer.from(text).toString('base64'), size: Buffer.byteLength(text) }; };
const config = previews => ({ name: 'example-web', account_id: account, ...(previews ? { previews } : {}) });
const bucket = { binding: 'DATA', bucket_name: 'example-previews' };
const plan = previews => ({ repo, sha, branch: 'feat/x', target: 'pr', pr_number: 42, project: { account_id: account, worker_name: 'example-web', preview_mode: 'native', preview_name: 'pr-42', preview_config: previews } });
const pull = { state: 'open', draft: false, head: { sha, repo: { full_name: repo } }, base: { ref: 'dev', sha: baseSha, repo: { full_name: repo } } };

function github({ main = config({}), workflow = '' } = {}) {
  return async path => {
    if (path === `/repos/${repo}/pulls/42`) return pull;
    if (path === `/repos/${repo}/commits/main`) return { sha: mainSha };
    // The base, dev here, grants more than main: it does not count.
    if (path === `/repos/${repo}/contents/wrangler.jsonc?ref=${baseSha}`) return file(config({ r2_buckets: [bucket], images: { binding: 'IMAGES' } }));
    if (path === `/repos/${repo}/contents/wrangler.jsonc?ref=${mainSha}`) return main ? file(main) : Promise.reject(new Error(`API request failed (404) at ${path}`));
    if (path === `/repos/${repo}/contents/.github/workflows?ref=${mainSha}`) return [{ type: 'dir', name: 'x' }, { type: 'file', name: 'notes.md' }, { type: 'file', name: 'deploy.yml' }];
    if (path === `/repos/${repo}/contents/.github/workflows/deploy.yml?ref=${mainSha}`) return file(workflow);
    return assert.fail(path);
  };
}

test('every kind of preview binding counts, field for field', () => {
  const samples = {
    kv_namespaces: [{ binding: 'KV', id: '1' }], r2_buckets: [bucket], d1_databases: [{ binding: 'DB', database_name: 'x', database_id: '1' }],
    services: [{ binding: 'API', service: 'api' }], vpc_services: [{ binding: 'NET', service_id: '1' }],
    durable_objects: { bindings: [{ name: 'ROOM', class_name: 'Room' }] }, images: { binding: 'IMAGES' }, ai: { binding: 'AI' },
    version_metadata: { binding: 'VERSION' }, analytics_engine_datasets: [{ binding: 'STATS', dataset: 'x' }], hyperdrive: [{ binding: 'PG', id: '1' }],
    vectorize: [{ binding: 'INDEX', index_name: 'x' }], queues: { producers: [{ binding: 'JOBS', queue: 'x' }] }, workflows: [{ binding: 'FLOW', name: 'x', class_name: 'Flow' }],
    secrets_store_secrets: [{ binding: 'KEY', store_id: '1', secret_name: 'x' }], ratelimits: [{ name: 'LIMIT', namespace_id: '1', simple: { limit: 1, period: 60 } }],
  };
  assert.deepEqual(Object.keys(samples).sort(), [...bindingKeys].sort());
  for (const [key, value] of Object.entries(samples)) {
    const name = /"(?:binding|name)":"([A-Z]+)"/.exec(JSON.stringify(value))[1];
    assert.deepEqual(previewBindingsBeyond({ [key]: value }, { [key]: value }), [], key);
    assert.deepEqual(previewBindingsBeyond({ [key]: value }, {}), [`${name} (${key})`], key);
    assert.deepEqual(previewBindingsBeyond({ [key]: value }, undefined), [`${name} (${key})`], key);
    const changed = JSON.parse(JSON.stringify(value).replace(/\}(\]?\}?)$/, ',"extra":1}$1'));
    assert.notDeepEqual(changed, value, key);
    assert.deepEqual(previewBindingsBeyond({ [key]: changed }, { [key]: value }), [`${name} (${key})`], `${key} changed`);
  }
});

test('fewer bindings, another order and settings that bind nothing are no reason to refuse', () => {
  const main = { r2_buckets: [bucket, { binding: 'OTHER', bucket_name: 'x' }], images: { binding: 'IMAGES' } };
  for (const previews of [{}, { r2_buckets: [] }, { r2_buckets: [main.r2_buckets[1], bucket] }, { observability: { enabled: true }, cache: { enabled: false } }, { r2_buckets: [{ bucket_name: bucket.bucket_name, binding: bucket.binding }] }]) {
    assert.deepEqual(previewBindingsBeyond(previews, main), []);
  }
  // A shape nobody expects is refused, never passed over.
  assert.deepEqual(previewBindingsBeyond({ queues: { producers: { binding: 'JOBS' } } }, {}), ['JOBS (queues)']);
  assert.deepEqual(previewBindingsBeyond({ r2_buckets: ['x'] }, main), ['one without a name (r2_buckets)']);
});

test('a pull request gets only bindings that main has, whatever its base branch has', async () => {
  const previews = { r2_buckets: [bucket], images: { binding: 'IMAGES' } };
  await assertGrantedByMain(plan(previews), github({ main: config(previews) }));
  await assert.rejects(assertGrantedByMain(plan(previews), github({ main: config({ images: { binding: 'IMAGES' } }) })),
    /not in previews on main as written here: DATA \(r2_buckets\)\. .*Merge that change to main on its own first.*update this branch from main/);
  // The check is part of the one before the build and before the upload.
  await assert.rejects(assertBaseWorker(plan(previews), github()), /DATA \(r2_buckets\), IMAGES \(images\)/);
});

const devPlan = project => ({ repo, sha: baseSha, branch: 'dev', target: 'staging', project: { account_id: account, worker_name: 'example-web', ...project } });
const native = previews => devPlan({ preview_mode: 'native', preview_name: 'stg', preview_config: previews, environments: { staging: { bindings: previews } } });
const alias = bindings => devPlan({ preview_mode: 'alias', environments: { staging: { bindings } } });

test('dev gets only what main has, before the build and before the upload', async () => {
  const uploading = plan => deploy(plan, {
    bundleRoot: '/none', envFile: '/none', wranglerBin: '/none', env: {}, github: github(),
    cloudflare: async () => assert.fail('no Cloudflare request'), execute: () => assert.fail('no upload'),
  });
  for (const plan of [native({ r2_buckets: [bucket] }), alias({ r2_buckets: [bucket] })]) await assert.rejects(uploading(plan), /DATA \(r2_buckets\)/);
  await assertGrantedByMain(native({ r2_buckets: [bucket] }), github({ main: config({ r2_buckets: [bucket] }) }));
});

const moved = [{ name: 'another-web' }, { account_id: 'e'.repeat(32) }];

test('dev deploys to the Worker and account that main names', async () => {
  for (const change of moved) for (const plan of [native({}), alias({})]) {
    const answers = github({ main: { ...config({}), ...change } });
    await assert.rejects(deploy(plan, {
      bundleRoot: '/none', envFile: '/none', wranglerBin: '/none', env: {}, github: answers,
      cloudflare: async () => assert.fail('no Cloudflare request'), execute: () => assert.fail('no upload'),
    }), /must be the Worker name and account_id in wrangler\.jsonc on main/, JSON.stringify(change));
  }
  // Before main has the file there is nothing to compare with.
  await assertGrantedByMain(native({}), github({ main: null }));
});

test('a pull request into dev deploys to the Worker and account that main names', async () => {
  // Its own file and dev's agree; main's does not.
  for (const change of moved) await assert.rejects(assertBaseWorker(plan({}), github({ main: { ...config({}), ...change } })), /must be the Worker name and account_id in wrangler\.jsonc on main/, JSON.stringify(change));
});

test('closing a pull request deletes only on the Worker and account that main names', async () => {
  const payload = { repo, sha, branch: 'feat/x', pr_number: 42, pr_action: 'closed', source_run_url: `https://github.com/${repo}/actions/runs/1` };
  const closing = main => {
    const answers = github({ main });
    return async path => {
      if (path === `/repos/${repo}/pulls/42`) return { ...pull, state: 'closed' };
      if (path === `/repos/${repo}/contents/package.json?ref=${baseSha}`) return file({ devDependencies: { wrangler: '4.176.0' } });
      if (path === `/repos/${repo}/git/commits/${baseSha}`) return { tree: { sha: 'f'.repeat(40) } };
      if (path === `/repos/${repo}/git/trees/${'f'.repeat(40)}`) return { tree: [] };
      return answers(path);
    };
  };
  for (const change of moved) await assert.rejects(resolveCleanup(payload, closing({ ...config({}), ...change })), /must be the Worker name and account_id in wrangler\.jsonc on main/, JSON.stringify(change));
  for (const main of [config({}), null]) assert.equal((await resolveCleanup(payload, closing(main))).plan.project.worker_name, 'example-web');
});

test('dev uses a previews block for Worker secrets declared on main', async () => {
  const main = { ...config(), env: { production: { secrets: { required: ['KEY'] } } } };
  await assert.rejects(assertGrantedByMain(alias({}), github({ main })), /dev needs a previews block/);
  await assertGrantedByMain({ ...alias({}), infisical_project_slug: 'example' }, github({ main }));
});

test('without a previews block, dev is held to env.staging on main', async () => {
  const main = { ...config(), env: { staging: { r2_buckets: [bucket] } } };
  await assertGrantedByMain(alias({ r2_buckets: [bucket] }), github({ main }));
  await assert.rejects(assertGrantedByMain(alias({ r2_buckets: [{ ...bucket, bucket_name: 'other' }] }), github({ main })), /not in env\.staging on main as written here: DATA/);
  // Leaving out the previews block is no way round it.
  await assert.rejects(assertGrantedByMain(alias({ r2_buckets: [bucket] }), github({ main: config({ images: { binding: 'IMAGES' } }) })), /DATA/);
});

test('a site\'s first previews block is told the way through', async () => {
  for (const main of [config(), null]) {
    await assert.rejects(assertGrantedByMain(plan({ images: { binding: 'IMAGES' } }), github({ main })), /main has no previews block yet\. Merge .* without pr_previews: true/);
  }
  // With nothing to bind there is nothing to grant.
  await assertGrantedByMain(plan({}), github({ main: config() }));
});

test('an unread main is not an empty one', async () => {
  const failing = async path => path.endsWith('/commits/main') ? { sha: mainSha } : Promise.reject(new Error(`API request failed (500) at ${path}`));
  await assert.rejects(assertGrantedByMain(plan({}), failing), /500/);
});

test('the Infisical project must be one that a workflow on main names', async () => {
  const check = (slug, workflow) => assertProjectSlugOnMain(repo, mainSha, slug, github({ workflow }));
  for (const line of ['      project_slug: example-web', "project_slug: 'example-web'  # ours"]) await check('example-web', `with:\n${line}\n`);
  for (const line of ['project_slug: example-web-two', '# project_slug: example-web', 'project_slug: other']) {
    await assert.rejects(check('example-web', line), /not written in any workflow file on main/, line);
  }
  // A site still moving here has no workflow folder on main at all.
  const none = async path => Promise.reject(new Error(`API request failed (404) at ${path}`));
  await assert.rejects(assertProjectSlugOnMain(repo, mainSha, 'example-web', none), /not written in any workflow file on main.*without the workflow's push trigger/);
});

test('a deploy refuses before anything is uploaded', async () => {
  await assert.rejects(deploy(plan({ r2_buckets: [bucket] }), {
    bundleRoot: '/none', envFile: '/none', wranglerBin: '/none', env: {}, github: github(),
    cloudflare: async () => assert.fail('no Cloudflare request'), execute: () => assert.fail('no upload'),
  }), /DATA \(r2_buckets\)/);
});

test("CLI prepare requires the request to match main's workflow", async t => {
  const root = mkdtempSync(join(tmpdir(), 'vinext-grants-'));
  const saved = { env: { ...process.env }, argv: process.argv[2], code: process.exitCode, fetch: globalThis.fetch };
  const errors = [], hosts = [];
  t.mock.method(console, 'error', line => errors.push(line));
  t.mock.method(console, 'log', () => {});
  let respond = github({ workflow: 'project_slug: example-web\n' });
  const wrangler = { ...config({}), env: { staging: { name: 'example-web' }, production: { name: 'example-web' } } };
  const pkg = { packageManager: 'pnpm@10.0.0', devDependencies: { wrangler: '4.176.0' }, scripts: { 'check:deploy': 'x', 'build:vinext': 'x' } };
  globalThis.fetch = async value => {
    const url = new URL(value);
    hosts.push(url.hostname);
    const path = `${url.pathname}${url.search}`;
    const body = url.hostname === 'infisical.example' ? (path.endsWith('/login') ? { accessToken: 't' } : { secrets: [] })
      : path.endsWith(`/contents/package.json?ref=${sha}`) ? file(pkg) : path.endsWith(`/contents/wrangler.jsonc?ref=${sha}`) ? file(wrangler)
        : path.endsWith(`/git/commits/${sha}`) ? { tree: { sha: baseSha } } : path.endsWith(`/git/trees/${baseSha}`) ? { tree: [] } : await respond(path);
    return new Response(JSON.stringify(body));
  };
  const run = async (slug, target = { sha, branch: 'feat/x', pr_number: 42, pr_action: 'opened' }) => {
    hosts.length = errors.length = 0;
    process.exitCode = undefined;
    process.argv[2] = 'prepare';
    Object.assign(process.env, {
      GITHUB_OUTPUT: join(root, 'out'), GH_TOKEN: 't', INFISICAL_DOMAIN: 'https://infisical.example', INFISICAL_CLIENT_ID: 'i', INFISICAL_CLIENT_SECRET: 's',
      PAYLOAD_JSON: JSON.stringify({ repo, ...target, project_slug: slug, source_run_url: `https://github.com/${repo}/actions/runs/1` }),
    });
    await import(`./cli.mjs?grants=${Math.random()}`);
    return process.exitCode;
  };
  try {
    assert.equal(await run('someone-elses'), 1);
    assert.match(errors.join(), /project_slug: someone-elses is not written/);
    assert.equal(hosts.includes('infisical.example'), false);
    // Neither does production or dev, and a site without a project asks nothing.
    for (const branch of ['main', 'dev']) {
      assert.equal(await run('someone-elses', { sha, branch }), 1, branch);
      assert.match(errors.join(), /project_slug: someone-elses is not written/, branch);
      assert.equal(hosts.includes('infisical.example'), false, branch);
      assert.equal(await run('example-web', { sha, branch }), undefined, errors.join());
      assert.equal(await run('', { sha, branch }), undefined, errors.join());
    }
    const trigger = '    uses: Lascade-Co/actions/.github/workflows/vinext-deploy-trigger.yml@main';
    for (const slug of [undefined, '']) {
      respond = github({ workflow: `${trigger}\n    with:\n      project_slug: "example-web" # selected\n` });
      assert.equal(await run(slug, { sha, branch: 'main' }), 1);
      assert.match(errors.join(), /request must match main's workflow/);
      assert.equal(hosts.includes('infisical.example'), false);
      assert.equal(await run(slug, { sha, branch: 'dev' }), undefined, errors.join());
      assert.equal(await run(slug), undefined, errors.join());
    }
    respond = github({ workflow: `${trigger}\n    with:\n      project_slug: ''\n      # project_slug: example-web` });
    assert.equal(await run('', { sha, branch: 'main' }), undefined, errors.join());
    respond = github({ workflow: 'project_slug: example-web\n' });
    assert.equal(await run('example-web'), undefined, errors.join());
    assert.equal(hosts.includes('infisical.example'), true);
    assert.match(readFileSync(join(root, 'out'), 'utf8'), /^plan=/m);
  } finally {
    globalThis.fetch = saved.fetch;
    for (const key of Object.keys(process.env)) if (!Object.hasOwn(saved.env, key)) delete process.env[key];
    process.argv[2] = saved.argv;
    process.exitCode = saved.code;
    rmSync(root, { recursive: true, force: true });
  }
});
