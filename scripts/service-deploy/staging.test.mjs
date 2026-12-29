import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { build } from './build.mjs';
import { plan } from './contract.mjs';
import { account, pkg, scratch, writeMeta } from './fixtures.test-helpers.mjs';
import { closeStaging, deployStaging, nextPull } from './staging.mjs';
import { stagingConfig } from './staging.test-helpers.mjs';

const repo = 'Lascade-Co/example-service';
const sha = 'a'.repeat(40);
const other = 'b'.repeat(40);
const pull = (number, head = sha, change = {}) => ({
  number, state: 'open', draft: false, user: { login: 'someone' },
  head: { sha: head, repo: { full_name: repo } }, base: { ref: 'main', repo: { full_name: repo } }, ...change,
});
// What the Preview shows after a run.
const showing = (number, run, { head = other, secrets = ['EXAMPLE_APP_CODE', 'EXAMPLE_ORIGIN'], message, tag } = {}) => ({
  id: 'd0',
  annotations: { 'workers/message': message ?? `${repo}#${number}@${head}`, 'workers/tag': tag ?? `run-${run}-x` },
  env: Object.fromEntries(secrets.map(name => [name, { type: 'secret_text' }])),
});
const liveVersion = (bindings = [{ type: 'kv_namespace', name: 'CACHE', namespace_id: 'production-cache' }]) => ({
  id: 'v1', metadata: { created_on: '2026-01-01T00:00:00Z' }, annotations: { 'workers/message': `${repo}@${'c'.repeat(40)}` },
  resources: { bindings },
});

function world(t, {
  wrangler = stagingConfig(), base = stagingConfig(), pulls = [pull(12)], latest, exists = latest !== undefined, urls = ['https://staging.plugin.example.com'],
  values = { EXAMPLE_APP_CODE: 'code', EXAMPLE_ORIGIN: 'origin', EXAMPLE_UNUSED: 'x' }, live = liveVersion(), runId = 500,
  replaces, number = 12, worker = true, adopt = `${repo}:example-plugin`, touch, fault,
} = {}) {
  const box = scratch(t);
  box.write('app/worker.ts', 'x');
  const request = { repo, sha, source_run_url: `https://github.com/${repo}/actions/runs/1`, staging: true, pr_number: number, pr_action: 'synchronize' };
  const deployPlan = plan(request, { pkg: pkg(), wrangler });
  build(deployPlan, wrangler, {
    appRoot: box.path('app'), bundleRoot: box.path('bundle'), env: {},
    execute: (command, args) => {
      const out = args[args.indexOf('--outdir') + 1];
      mkdirSync(out, { recursive: true });
      writeFileSync(join(out, 'worker.js'), 'export default {};');
      writeMeta(args, ['worker.js'], ['worker.ts']);
    },
  });
  box.write('secrets.json', JSON.stringify(values));
  let preview = exists ? { id: 'p', name: 'staging', urls } : null;
  let deployment = latest;
  const production = { active: 'v1', schedules: [] };
  const commands = [];
  const byNumber = Object.fromEntries(pulls.map(item => [item.number, item]));
  const notFound = path => { throw new Error(`API request failed (404) at ${path}`); };
  const cloudflare = async path => {
    fault?.(path);
    if (path.includes('/previews/staging')) {
      if (!preview) notFound(path);
      return path.endsWith('/deployments/latest') ? deployment ?? notFound(path) : preview;
    }
    if (!worker) notFound(path);
    if (path.includes('/services/')) return { default_environment: { script: { last_deployed_from: 'wrangler' } } };
    if (path.endsWith('/deployments')) return { deployments: [{ versions: [{ version_id: production.active, percentage: 100 }] }] };
    if (path.endsWith('/secrets')) return [{ name: 'LIVE_SECRET' }];
    if (path.endsWith('/schedules')) return { schedules: production.schedules.map(cron => ({ cron })) };
    const version = { ...live, resources: { bindings: [...live.resources.bindings, { type: 'secret_text', name: 'LIVE_SECRET' }] } };
    if (path.includes('/versions?')) return { items: path.endsWith('&page=1') ? [version] : [] };
    return version;
  };
  const github = async path => {
    const wanted = /^\/repos\/Lascade-Co\/example-service\/pulls\/(\d+)$/.exec(path)?.[1];
    if (wanted && byNumber[wanted]) return byNumber[wanted];
    throw new Error(`Unexpected ${path}`);
  };
  const execute = (command, args, options) => {
    if (args[2] === 'delete') {
      commands.push({ delete: true, args, options });
      preview = null;
      deployment = undefined;
      return;
    }
    const config = JSON.parse(readFileSync(join(options.cwd, 'wrangler.json'), 'utf8'));
    const secretsAt = args[args.indexOf('--secrets-file') + 1];
    const secrets = args.includes('--secrets-file') ? JSON.parse(readFileSync(secretsAt, 'utf8')) : {};
    commands.push({ args, options, config, secrets, files: readdirSync(options.cwd, { recursive: true }).map(String).sort() });
    preview = { id: 'p', name: 'staging', urls };
    deployment = {
      id: 'd1',
      annotations: { 'workers/message': args[args.indexOf('--message') + 1], 'workers/tag': args[args.indexOf('--tag') + 1] },
      env: Object.fromEntries([
        ...(config.previews.vpc_services ?? []).map(binding => [binding.binding, { type: 'vpc_service' }]),
        ...Object.keys(config.previews.vars ?? {}).map(name => [name, { type: 'plain_text' }]),
        ...Object.keys(secrets).map(name => [name, { type: 'secret_text' }]),
      ]),
    };
    touch?.({ production, deployment });
  };
  const options = {
    bundleRoot: box.path('bundle'), secretsFile: box.path('secrets.json'), wranglerBin: '/tools/wrangler.js', execute, github, cloudflare,
    pause: async () => {}, runId, base, replaces,
    env: { PATH: '/bin', HOME: '/home/x', CLOUDFLARE_API_TOKEN: 't', CLOUDFLARE_ACCOUNT_ID: account, SERVICE_ADOPT: adopt, GITHUB_EVENT_PATH: '/event', CI_COMMIT_SHA: 'x' },
  };
  return { box, commands, run: () => deployStaging(deployPlan, wrangler, options), options };
}

const untouched = async (t, options, result) => {
  const made = world(t, options);
  assert.deepEqual(await made.run(), result);
  assert.deepEqual(made.commands, []);
};
const refused = async (t, options, pattern) => {
  const made = world(t, options);
  await assert.rejects(made.run(), pattern);
  assert.deepEqual(made.commands, []);
};

test('a pull request is shown on the one staging Preview', async t => {
  const made = world(t);
  assert.deepEqual(await made.run(), { state: 'deployed', url: 'https://staging.plugin.example.com', shown: 12 });
  const [call] = made.commands;
  assert.match(call.args[call.args.indexOf('--tag') + 1], /^run-500-/);
  assert.deepEqual(call.args.slice(0, 8), ['/tools/wrangler.js', 'preview', '--name', 'staging', '--config', 'wrangler.json', '--json', '--ignore-base-config']);
  assert.equal(call.args[call.args.indexOf('--message') + 1], `${repo}#12@${sha}`);
  assert.deepEqual(call.files, ['bundle', 'bundle/worker.js', 'wrangler.json']);
  assert.equal(call.config.vars, undefined);
  assert.equal(call.config.kv_namespaces, undefined);
  assert.deepEqual(Object.keys(call.options.env).sort(), ['CI', 'CLOUDFLARE_ACCOUNT_ID', 'CLOUDFLARE_API_TOKEN', 'HOME', 'PATH', 'WRANGLER_SEND_METRICS']);
  // Only the names the config requires become secrets.
  assert.deepEqual(call.secrets, { EXAMPLE_APP_CODE: 'code', EXAMPLE_ORIGIN: 'origin' });
});

test('only an open, ready pull request of this repo into main, at its head, is shown', async t => {
  for (const change of [{ state: 'closed' }, { draft: true }, { head: { sha: other, repo: { full_name: repo } } },
    { head: { sha, repo: { full_name: 'Someone/fork' } } }, { base: { ref: 'dev', repo: { full_name: repo } } }]) {
    await untouched(t, { pulls: [pull(12, sha, change)] }, { state: 'superseded' });
  }
});

test('main\'s config decides the Worker and switches staging on', async t => {
  await refused(t, { base: { ...stagingConfig(), name: 'example-elsewhere' } }, /switched on by main/);
  const { previews, ...off } = stagingConfig();
  await refused(t, { base: off }, /switched on by main/);
  await refused(t, { base: null }, /switched on by main/);
});

test('a Worker that does not exist, or belongs to another repo, gets no Preview', async t => {
  await refused(t, { worker: false }, /does not exist/);
  await refused(t, { live: { ...liveVersion(), annotations: { 'workers/message': `Lascade-Co/other@${sha}` } } }, /belongs to Lascade-Co\/other/);
});

test('nothing production is bound to reaches the Preview, whatever the pull request\'s config says', async t => {
  const reaching = () => {
    const wrangler = stagingConfig();
    delete wrangler.kv_namespaces;
    wrangler.previews.kv_namespaces = [{ binding: 'CACHE', id: 'production-cache' }];
    return wrangler;
  };
  // Declared on main but not seen live, and seen live but not declared on main.
  await refused(t, { wrangler: reaching(), live: liveVersion([]) }, /CACHE reaches the same resource as production/);
  await refused(t, { wrangler: reaching(), base: { ...stagingConfig(), kv_namespaces: [] } }, /same resource as production/);
});

test('production\'s own id in capitals is still production\'s', async t => {
  const wrangler = stagingConfig();
  delete wrangler.kv_namespaces;
  wrangler.previews.kv_namespaces = [{ binding: 'CACHE', id: 'PRODUCTION-CACHE' }];
  await refused(t, { wrangler, base: structuredClone(wrangler), live: liveVersion() }, /same resource as production/);
});

// Unmerged code gets only what main already grants.
const withPreviews = change => {
  const wrangler = stagingConfig();
  change(wrangler.previews);
  return wrangler;
};
const granted = () => withPreviews(previews => {
  previews.d1_databases = [{ binding: 'DB', database_name: 'example-staging', database_id: 'staging-db' }];
  previews.services = [{ binding: 'API', service: 'example-api', entrypoint: 'Public' }];
  previews.ai = { binding: 'AI' };
  previews.durable_objects = { bindings: [{ name: 'ROOM', class_name: 'Room' }] };
});

test('a preview binding that main does not have, field for field, is refused', async t => {
  for (const [change, name] of [
    [p => { p.d1_databases.push({ binding: 'OTHER', database_name: 'x', database_id: 'other-db' }); }, /OTHER/],
    [p => { p.d1_databases[0].database_id = 'someone-elses-db'; }, /DB/],
    [p => { p.services[0].entrypoint = 'Private'; }, /API/],
    [p => { p.services[0].entrypoint = 'public'; }, /API/],
    [p => { delete p.services[0].entrypoint; }, /API/],
    [p => { p.services[0].binding = 'Api'; }, /Api/],
    [p => { p.ai = { binding: 'OTHER_AI' }; }, /OTHER_AI/],
    [p => { p.version_metadata = { binding: 'META' }; }, /META/],
    [p => { p.durable_objects.bindings[0].class_name = 'room'; }, /ROOM/],
  ]) {
    const wrangler = granted();
    change(wrangler.previews);
    await refused(t, { wrangler, base: granted() }, new RegExp(`not on main.*${name.source}.*[Mm]erge.*or update your branch from main`, 's'));
  }
});

test('vars may differ, ids may be written in another case, and a binding may be dropped', async t => {
  for (const change of [
    p => { p.vars = { MODE: 'other', EXTRA: 'y' }; },
    p => { p.d1_databases[0].database_id = 'STAGING-DB'; },
    p => { delete p.services; },
  ]) {
    const wrangler = granted();
    change(wrangler.previews);
    assert.equal((await world(t, { wrangler, base: granted() }).run()).state, 'deployed');
  }
});

test('a required value missing from Infisical staging stops before anything is written', async t => {
  await refused(t, { values: { EXAMPLE_APP_CODE: 'code' } }, /EXAMPLE_ORIGIN/);
  const clash = stagingConfig();
  clash.secrets.required.push('MODE');
  await refused(t, { wrangler: clash, values: { EXAMPLE_APP_CODE: 'c', EXAMPLE_ORIGIN: 'o', MODE: 'x' } }, /also a binding or var/);
});

test('the newest run wins between two pull requests', async t => {
  const both = [pull(12), pull(13, other)];
  await untouched(t, { pulls: both, latest: showing(13, 900) }, { state: 'superseded', shown: 13 });
  for (const options of [
    { pulls: both, latest: showing(13, 100) },
    // The one shown has closed since: its Preview gives way.
    { pulls: [pull(12), pull(13, other, { state: 'closed' })], latest: showing(13, 900) },
    // A re-run of the same pull request at its current head.
    { latest: showing(12, 900) },
    // Created, but nothing deployed to it yet.
    { exists: true },
  ]) assert.equal((await world(t, options).run()).state, 'deployed');
});

const close = (made, number = 13, state = 'closed') => closeStaging(
  { repo, number, account_id: account, worker: 'example-plugin' }, { ...made.options, github: async () => ({ state }) });

test('a Preview that cannot be read is neither replaced nor deleted', async t => {
  for (const latest of [
    showing(13, 100, { message: 'by hand' }),
    showing(13, 100, { message: `Lascade-Co/other#13@${sha}` }),
    showing(13, 100, { tag: 'by-hand' }),
    { id: 'd', env: {} },
  ]) {
    await refused(t, { latest }, /does not say which pull request/);
    const made = world(t, { latest });
    await assert.rejects(close(made), /does not say which pull request/);
    assert.deepEqual(made.commands, []);
  }
  await refused(t, { latest: showing(13, 100), fault: path => { if (path.endsWith('/latest')) throw new Error(`API request failed (502) at ${path}`); } }, /502/);
});

test('secrets an earlier run left that this one does not send are cleared by starting the Preview again', async t => {
  const made = world(t, { latest: showing(12, 100, { secrets: ['EXAMPLE_APP_CODE', 'OLD_SECRET'] }) });
  assert.equal((await made.run()).state, 'deployed');
  assert.deepEqual(made.commands.map(call => Boolean(call.delete)), [true, false]);
});

// The pull request can change while the runner reads: the last look comes before
// anything is deleted or uploaded.
test('a pull request that changes between the two looks is not shown, and nothing is deleted', async t => {
  for (const [change, expected] of [
    [{ head: { sha: other, repo: { full_name: repo } } }, { state: 'superseded' }],
    [{ state: 'closed' }, { state: 'superseded' }],
    [{ draft: true }, { state: 'superseded' }],
  ]) {
    const made = world(t, { latest: showing(12, 100, { secrets: ['OLD_SECRET'] }) });
    const first = pull(12);
    let looks = 0;
    made.options.github = async () => (looks++ === 0 ? first : { ...first, ...change });
    assert.deepEqual(await made.run(), expected);
    assert.deepEqual(made.commands, []);
    assert.equal(looks, 2);
  }
});

test('a run that changes production, or binds something not declared, fails', async t => {
  await assert.rejects(world(t, { touch: ({ production }) => { production.schedules = ['* * * * *']; } }).run(), /changed production/);
  await assert.rejects(world(t, { touch: ({ deployment }) => { deployment.env.EXTRA = { type: 'kv_namespace' }; } }).run(), /not declared/);
  await assert.rejects(world(t, { touch: ({ deployment }) => { delete deployment.env.EXAMPLE_ORIGIN; } }).run(), /secret/);
  await assert.rejects(world(t, { urls: [] }).run(), /no address.*custom domain/s);
});

test('closing deletes the Preview only when it shows that pull request', async t => {
  const shown = world(t, { latest: showing(13, 100) });
  assert.deepEqual(await close(shown), { state: 'deleted' });
  assert.deepEqual(shown.commands[0].args.slice(1), ['preview', 'delete', '--name', 'staging', '--worker-name', 'example-plugin', '--skip-confirmation']);
  for (const [options, number, state, result] of [
    [{ latest: showing(14, 100) }, 13, 'closed', { state: 'kept', shown: 14 }],
    [{ latest: showing(13, 100) }, 13, 'open', { state: 'kept' }],
    [{ exists: true }, 13, 'closed', { state: 'kept' }],
    [{}, 13, 'closed', { state: 'absent' }],
  ]) {
    const made = world(t, options);
    assert.deepEqual(await close(made, number, state), result);
    assert.deepEqual(made.commands, []);
  }
});

test('the next pull request takes the closed one\'s place without a gap', async t => {
  const pulls = [pull(12), pull(13, other, { state: 'closed' })];
  const made = world(t, { pulls, replaces: 13, latest: showing(13, 100) });
  assert.equal((await made.run()).state, 'deployed');
  assert.deepEqual(made.commands.map(call => Boolean(call.delete)), [false]);
  // Something else is shown: closing changes nothing.
  await untouched(t, { pulls: [...pulls, pull(14, other)], replaces: 13, latest: showing(14, 100) }, { state: 'kept', shown: 14 });
  // The next one moved on meanwhile: the closed code still has to go.
  const moved = world(t, { pulls: [pull(12, other), pulls[1]], replaces: 13, latest: showing(13, 100) });
  assert.deepEqual(await moved.run(), { state: 'deleted' });
});

test('when the next one cannot be shown, the closed one still leaves', async t => {
  const made = world(t, { pulls: [pull(12), pull(13, other, { state: 'closed' })], replaces: 13, latest: showing(13, 100), values: {} });
  await assert.rejects(made.run(), /EXAMPLE_APP_CODE/);
  assert.deepEqual(made.commands.map(call => Boolean(call.delete)), [true]);
});

test('a close that arrives after a reopen changes nothing', async t => {
  await untouched(t, { pulls: [pull(12), pull(13, other)], replaces: 13, latest: showing(13, 900) }, { state: 'kept' });
});

test('the next pull request is the most recently updated one that may be shown', async () => {
  const listed = [
    pull(20, sha, { draft: true }), pull(21, sha, { head: { sha, repo: { full_name: 'Someone/fork' } } }),
    pull(22, sha, { user: { login: 'dependabot[bot]' } }), pull(13), pull(23), pull(24),
  ];
  const asked = [];
  const github = async path => { asked.push(path); return listed; };
  assert.equal((await nextPull(repo, 13, github)).number, 23);
  assert.deepEqual(asked, ['/repos/Lascade-Co/example-service/pulls?state=open&base=main&sort=updated&direction=desc&per_page=100']);
  assert.equal(await nextPull(repo, 13, async () => [listed[0]]), undefined);
});
