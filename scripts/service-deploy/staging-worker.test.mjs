// A service with a staging Worker: pull requests go there, the newest one also as
// that Worker's own deploy. The live Worker is only read.
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { stagingKeyNames } from '../vinext/config.mjs';
import { build } from './build.mjs';
import { plan } from './contract.mjs';
import { account, pkg, scratch, writeMeta } from './fixtures.test-helpers.mjs';
import { closeAnywhere, stageAnywhere } from './staging.mjs';
import { stagingConfig } from './staging.test-helpers.mjs';

const repo = 'Lascade-Co/example-service';
const live = 'example-plugin', stage = 'example-plugin-staging';
const [sha, other] = ['a', 'b'].map(letter => letter.repeat(40));
const pull = (number, change = {}) => ({
  number, state: 'open', draft: false, user: { login: 'someone' },
  head: { sha, repo: { full_name: repo } }, base: { ref: 'main', repo: { full_name: repo } }, ...change,
});
const closed = number => pull(number, { state: 'closed' });
const label = (number, commit = other) => `${repo}#${number}@${commit}`;

// `shown`: what the staging Worker's own deploy shows, or nothing for the
// placeholder. `old`: the pull request on the live Worker's Preview `staging`.
function world(t, {
  number = 12, wrangler = stagingConfig(), base = stagingConfig(), folder, pulls = [pull(12)], shown, old, previews = [], status, foreign = false, addressed = true, unaddressed = [], fault = () => {}, keyed, held = [],
  values = { EXAMPLE_APP_CODE: 'code', EXAMPLE_ORIGIN: 'origin', EXAMPLE_UNUSED: 'x' }, runId = 500, on = () => {},
} = {}) {
  const box = scratch(t);
  box.write(folder ? `app/${folder}/worker.ts` : 'app/worker.ts', 'x');
  const request = { repo, sha, source_run_url: `https://github.com/${repo}/actions/runs/1`, staging: true, pr_number: number, pr_action: 'synchronize', ...(folder ? { folder } : {}) };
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
  let clock = 1.7e12, serial = 0;
  const version = (message, tag, bindings = []) => ({
    id: `v${++serial}`, metadata: { created_on: new Date(clock += 1000).toISOString() },
    annotations: { ...(message ? { 'workers/message': message } : {}), ...(tag ? { 'workers/tag': tag } : {}) }, resources: { bindings },
  });
  const secret = name => ({ type: 'secret_text', name });
  const workers = {
    [live]: { versions: [version(`${repo}@${other}${folder ? ` folder=${folder}` : ''}`, undefined, [{ type: 'kv_namespace', name: 'CACHE', namespace_id: 'production-cache' }, secret('LIVE_SECRET')])], previews: {} },
    [stage]: { versions: [foreign ? version(`Lascade-Co/another@${other}`) : version()], previews: Object.fromEntries(previews.map(name => [name, version(label(name.slice(3)))])) },
  };
  if (shown) workers[stage].versions.unshift(version(shown.number ? label(shown.number) : `${repo}@${other}`, `run-${shown.run}-x`, ['EXAMPLE_APP_CODE', 'EXAMPLE_ORIGIN'].map(secret)));
  if (old) workers[live].previews.staging = { ...version(label(old), 'run-1-x'), env: {} };
  if (held.length) workers[stage].versions.unshift(version(undefined, undefined, [...workers[stage].versions[0].resources.bindings, ...held.map(secret)]));
  if (keyed) workers[stage].base = keyed;
  const state = { box, workers, pulls, calls: [], uploads: [], lines: [], waited: 0 };
  for (const method of ['log', 'error']) t.mock.method(console, method, line => state.lines.push(line));
  const fail = (code, path) => { throw new Error(`API request failed (${code}) at ${path}`); };
  const cloudflare = async path => {
    on({ path, state });
    fault(path);
    if (path.endsWith(`/services/${live}`)) return { default_environment: { script: { last_deployed_from: 'wrangler' } } };
    if (path.includes('/queues?')) return [];
    const whole = /\/workers\/workers\/([a-z0-9-]+)$/.exec(path)?.[1];
    if (whole) return { id: 'w', name: whole, previews_base_config: workers[whole].base };
    const [, worker, rest] = /\/workers\/(?:scripts|workers)\/([a-z0-9-]+)\/(.+)$/.exec(path) ?? assert.fail(path);
    if (worker === stage && status) fail(status, path);
    const found = workers[worker] ?? fail(404, path);
    if (rest === 'deployments') return { deployments: [{ versions: [{ version_id: found.versions[0].id, percentage: 100 }] }] };
    if (rest === 'secrets') return found.versions[0].resources.bindings.filter(item => item.type === 'secret_text').map(({ name }) => ({ name }));
    if (rest === 'schedules') return { schedules: [] };
    if (rest.startsWith('versions?')) return { items: rest.endsWith('&page=1') ? found.versions : [] };
    if (rest.startsWith('versions/')) return found.versions.find(item => rest.endsWith(`/${item.id}`)) ?? fail(404, path);
    const [, name, latest] = /^previews\/([a-z0-9-]+)(\/deployments\/latest)?$/.exec(rest) ?? assert.fail(path);
    const preview = found.previews[name] ?? fail(404, path);
    const late = state.addressAfter !== undefined && state.waited >= state.addressAfter && state.uploads.length > 0;
    const urls = worker === live ? (addressed ? [] : ['https://staging.plugin.example.com']) : addressed || late ? [`https://${name}.staging.plugin.example.com`] : unaddressed;
    return latest ? preview : { id: 'p', name, urls };
  };
  const github = async path => state.pulls.find(item => item.number === Number(/\/pulls\/(\d+)$/.exec(path)?.[1])) ?? assert.fail(path);
  const execute = (_node, args, options) => {
    const [command, action] = args.slice(1), value = flag => args[args.indexOf(flag) + 1];
    for (const key of ['GITHUB_EVENT_PATH', 'SERVICE_ADOPT']) assert.equal(options.env[key], undefined, key);
    if (action === 'delete') {
      const worker = command === 'secret' ? value('--name') : value('--worker-name');
      state.calls.push(`${command} delete ${command === 'secret' ? args[3] : value('--name')} on ${worker}`);
      if (command === 'preview') delete workers[worker].previews[value('--name')];
      else workers[worker].versions.unshift(version(undefined, undefined, workers[worker].versions[0].resources.bindings.filter(item => item.name !== args[3])));
    } else {
      const configPath = value('--config').startsWith('/') ? value('--config') : join(options.cwd, value('--config'));
      const config = JSON.parse(readFileSync(configPath, 'utf8')), sent = args.includes('--secrets-file') ? JSON.parse(readFileSync(value('--secrets-file'), 'utf8')) : {};
      state.calls.push(`${command}${command === 'preview' ? ` ${value('--name')}` : ''} to ${config.name}`);
      state.uploads.push({ args: args.slice(1), config, sent, files: readdirSync(join(configPath, '..')), main: readFileSync(join(configPath, '..', config.main), 'utf8') });
      const kept = command === 'deploy' ? workers[config.name].versions[0].resources.bindings.filter(item => item.type === 'secret_text' && !Object.hasOwn(sent, item.name)) : [];
      const made = version(value('--message'), value('--tag'), [...kept, ...Object.keys(sent).map(secret)]);
      const earlier = workers[config.name].previews[value('--name')]?.env ?? (args.includes('--ignore-base-config') ? {} : workers[config.name].base?.env ?? {});
      if (command === 'deploy') workers[config.name].versions.unshift(made);
      else workers[config.name].previews[value('--name')] = { ...made, env: { ...earlier, ...Object.fromEntries(Object.keys(sent).map(name => [name, { type: 'secret_text' }])), ...Object.fromEntries((config.previews.vpc_services ?? []).map(({ binding }) => [binding, { type: 'vpc_service' }])), ...Object.fromEntries(Object.keys(config.previews.vars ?? {}).map(name => [name, { type: 'plain_text' }])) } };
    }
    on({ command, state });
  };
  const options = {
    bundleRoot: box.path('bundle'), secretsFile: box.path('secrets.json'), wranglerBin: '/tools/wrangler.js', execute, github, cloudflare, pause: async ms => { state.waited += ms; }, runId, base,
    env: { PATH: '/bin', HOME: '/home/x', CLOUDFLARE_API_TOKEN: 't', CLOUDFLARE_ACCOUNT_ID: account, SERVICE_ADOPT: `${repo}:${live}`, GITHUB_EVENT_PATH: '/event' },
  };
  const settle = promise => promise.catch(error => ({ error: error.message }));
  state.deploy = change => settle(stageAnywhere(deployPlan, wrangler, { ...options, ...change }));
  // `next`: the plan of the pull request that takes the closed one's place, if any.
  state.close = (which, next = false) => settle(closeAnywhere({ repo, number: which, sha: other, account_id: account, worker: live }, options, next ? { plan: deployPlan, wrangler } : undefined));
  return state;
}
const shows = state => state.workers[stage].versions.find(item => item.annotations['workers/message'])?.annotations['workers/message'];
const untouchedLive = state => state.calls.every(call => !new RegExp(`(?:to|on) ${live}$`).test(call));

test('a pull request gets its own address and then staging, and the live Worker is only read', async t => {
  const state = world(t, { old: 9 }), before = structuredClone(state.workers[live]);
  assert.deepEqual(await state.deploy(), { state: 'deployed', shown: 12, url: 'https://staging.plugin.example.com', preview: 'https://pr-12.staging.plugin.example.com' });
  // The placeholder first, to learn whether the address is there.
  assert.deepEqual(state.calls, [`preview pr-12 to ${stage}`, `preview pr-12 to ${stage}`, `deploy to ${stage}`]);
  assert.deepEqual([state.uploads[0].sent, state.uploads[0].config.previews], [{}, {}]);
  assert.deepEqual(state.workers[live], before);
  assert.equal(shows(state), label(12, sha));
});

test('it gets the values of previews and the listed secrets, a VPC service with the same id among them', async t => {
  const state = world(t, { shown: { run: 1 } });
  await state.deploy();
  const [{ config, sent, files, main }] = state.uploads;
  assert.deepEqual(state.uploads[1].config, config);
  assert.deepEqual([sent, state.uploads[1].sent], [{ EXAMPLE_APP_CODE: 'code', EXAMPLE_ORIGIN: 'origin' }, { EXAMPLE_APP_CODE: 'code', EXAMPLE_ORIGIN: 'origin' }]);
  assert.equal(config.name, stage);
  for (const level of [config, config.previews]) {
    assert.deepEqual(level.vpc_services, [{ binding: 'backend-network', service_id: 'backend-service' }]);
    assert.deepEqual(level.vars, { MODE: 'vpc', SHOP: 'on' });
  }
  assert.doesNotMatch(JSON.stringify(config), /production|public|triggers|assets/);
  assert.deepEqual([config.workers_dev, config.preview_urls, config.no_bundle], [false, false, true]);
  assert.deepEqual(files.sort(), ['bundle', 'wrangler.json']);
  assert.equal(main, 'export default {};');
});

test('a service in a folder goes the same way', async t => {
  const state = world(t, { folder: 'deploy/example', shown: { run: 1 } });
  assert.equal((await state.deploy()).state, 'deployed', state.lines.join('\n'));
  assert.deepEqual(state.calls, [`preview pr-12 to ${stage}`, `deploy to ${stage}`]);
});

test('without a staging Worker that is this repo\'s, the pull request takes today\'s path', async t => {
  for (const options of [...[400, 401, 403, 404].map(status => ({ status })), { foreign: true }]) {
    const state = world(t, { ...options, addressed: false });
    assert.deepEqual(await state.deploy(), { state: 'deployed', url: 'https://staging.plugin.example.com', shown: 12 }, JSON.stringify(options));
    assert.deepEqual(state.calls, [`preview staging to ${live}`]);
    assert.match(state.lines.join('\n'), /example-plugin-staging/);
  }
  const unclear = world(t, { status: 500 });
  assert.match((await unclear.deploy()).error, /500/);
  assert.deepEqual(unclear.calls, []);
});

test('until the staging Worker has the address, it stays with the live Worker\'s Preview', async t => {
  for (const unaddressed of [undefined, null, [], ['https://x.example.com']]) {
    const state = world(t, { addressed: false, unaddressed, old: 12 });
    assert.deepEqual(await state.deploy(), { state: 'deployed', url: 'https://staging.plugin.example.com', shown: 12 }, String(unaddressed));
    assert.deepEqual(state.calls, [`preview pr-12 to ${stage}`, `preview staging to ${live}`]);
    // Neither the pull request's code nor a secret went to the staging Worker.
    assert.deepEqual([state.uploads[0].sent, state.uploads[0].main.includes('Nothing is on staging yet.')], [{}, true]);
  }
  const state = world(t, { addressed: false, old: 12 });
  await state.deploy();
  // Closing it takes both away, and nothing is deployed to the staging Worker.
  state.calls.length = 0;
  state.pulls = [closed(12)];
  assert.deepEqual(await state.close(12), { state: 'deleted' });
  assert.deepEqual(state.calls, [`preview delete pr-12 on ${stage}`, `preview delete staging on ${live}`]);
});

test('the newest run wins, and the older one keeps its own address', async t => {
  const both = [pull(12), pull(13)];
  const late = world(t, { pulls: both, shown: { number: 13, run: 900 } });
  assert.deepEqual(await late.deploy(), { state: 'previewed', shown: 13, url: '', preview: 'https://pr-12.staging.plugin.example.com' });
  assert.deepEqual(late.calls, [`preview pr-12 to ${stage}`]);
  for (const options of [{ pulls: both, shown: { number: 13, run: 1 } }, { pulls: [pull(12), closed(13)], shown: { number: 13, run: 900 } }, { shown: { run: 900 } }]) {
    assert.equal((await world(t, options).deploy()).state, 'deployed', JSON.stringify(options));
  }
});

test('a pull request that is gone uploads nothing; one that goes in between keeps off staging', async t => {
  for (const change of [{ state: 'closed' }, { draft: true }, { base: { ref: 'dev', repo: { full_name: repo } } }, { head: { sha: other, repo: { full_name: repo } } }]) {
    const state = world(t, { pulls: [pull(12, change)], shown: { run: 1 } });
    assert.deepEqual([await state.deploy(), state.calls], [{ state: 'superseded' }, []]);
  }
  const state = world(t, { shown: { run: 1 }, on: ({ command, state: now }) => { if (command === 'preview') now.pulls = [closed(12)]; } });
  assert.equal((await state.deploy()).state, 'previewed');
  assert.deepEqual(state.calls, [`preview pr-12 to ${stage}`]);
});

test('everything that is refused today is refused before an upload, and more', async t => {
  const using = change => { const wrangler = stagingConfig(); change(wrangler.previews); return wrangler; };
  const both = change => ({ wrangler: using(change), base: using(change) });
  const room = script_name => previews => { previews.durable_objects = { bindings: [{ name: 'ROOM', class_name: 'Room', script_name }] }; };
  for (const [options, reason] of [
    [{ base: { ...stagingConfig(), name: 'example-elsewhere' } }, /switched on by main/],
    [{ wrangler: using(previews => { previews.vpc_services[0].service_id = 'another'; }) }, /not on main/],
    [{ values: {} }, /EXAMPLE_APP_CODE/],
    [both(previews => { previews.workflows = [{ binding: 'FLOW', name: 'example-flow', class_name: 'Flow' }]; }), /Workflow/],
    [both(room(live)), /Durable Object/],
    [both(room(undefined)), /Durable Object/],
  ]) {
    const state = world(t, { ...options, shown: { run: 1 } });
    assert.match((await state.deploy()).error ?? '', reason);
    assert.deepEqual(state.calls, []);
  }
});

test('a Workflow in previews is refused only where the staging Worker takes the deploy', async t => {
  const flow = () => { const wrangler = stagingConfig(); wrangler.previews.workflows = [{ binding: 'FLOW', name: 'example-flow', class_name: 'Flow' }]; return wrangler; };
  const before = world(t, { wrangler: flow(), base: flow(), addressed: false });
  assert.equal((await before.deploy()).state, 'deployed', before.lines.join());
  assert.equal(before.calls.at(-1), `preview staging to ${live}`);
  const after = world(t, { wrangler: flow(), base: flow() });
  assert.match((await after.deploy()).error, /Workflow/);
  assert.equal(untouchedLive(after), true);
});

test('an address that takes a while to show is waited for, up to about 20 seconds', async t => {
  // Cloudflare lists it `after` this many milliseconds.
  for (const [after, last] of [[0, `deploy to ${stage}`], [6000, `deploy to ${stage}`], [18000, `deploy to ${stage}`], [60000, `preview staging to ${live}`]]) {
    const state = world(t, { addressed: false, old: 12 });
    state.addressAfter = after;
    assert.equal((await state.deploy()).state, 'deployed', String(after));
    assert.equal(state.calls.at(-1), last, String(after));
    if (after === 60000) assert.ok(state.waited >= 18000 && state.waited <= 22000, String(state.waited));
  }
});

test('a Preview that has the address already is not replaced by the placeholder', async t => {
  const state = world(t, { previews: ['pr-12'] });
  assert.equal((await state.deploy()).state, 'deployed');
  assert.deepEqual(state.calls, [`preview pr-12 to ${stage}`, `deploy to ${stage}`]);
  assert.deepEqual(state.uploads.map(upload => upload.main), ['export default {};', 'export default {};']);
});

test('a pull request that is gone keeps its Preview, old secret or not', async t => {
  let looks = 0;
  const state = world(t, { shown: { run: 1 }, previews: ['pr-12'], on: ({ path, state: now }) => { if (path?.endsWith('/previews/pr-12/deployments/latest') && looks++ === 0) now.pulls = [closed(12)]; } });
  state.workers[stage].previews['pr-12'].env = { GONE_SECRET: { type: 'secret_text' } };
  assert.deepEqual([await state.deploy(), state.calls], [{ state: 'superseded' }, []]);
});

test('a secret that is no longer sent goes with the Preview that held it', async t => {
  const state = world(t, { shown: { run: 1 }, previews: ['pr-12'] });
  state.workers[stage].previews['pr-12'].env = { EXAMPLE_APP_CODE: { type: 'secret_text' }, GONE_SECRET: { type: 'secret_text' } };
  assert.equal((await state.deploy()).state, 'deployed', state.lines.join());
  assert.deepEqual(state.calls.slice(0, 2), [`preview delete pr-12 on ${stage}`, `preview pr-12 to ${stage}`]);
});

test('an error while reading the staging Worker is not taken for another repo\'s Worker', async t => {
  const state = world(t, { fault: path => { if (path.includes(`/scripts/${stage}/versions`)) throw new Error(`API request failed (502) at ${path}`); } });
  assert.match((await state.deploy()).error, /502/);
  assert.deepEqual(state.calls, []);
});

test('once staging has the address, nothing goes to the live Worker, even if the staging Worker lost it', async t => {
  const state = world(t, { shown: { run: 1 }, addressed: false });
  assert.match((await state.deploy()).error, /pr-12\.staging\.<domain>/);
  assert.equal(untouchedLive(state), true);
});

test('a change of the live Worker fails the run, its secrets and schedules included', async t => {
  for (const change of [versions => versions.unshift({ ...versions[0], id: 'changed' }), versions => { versions[0].resources.bindings.push({ type: 'secret_text', name: 'NEW' }); }]) {
    let done = false;
    const state = world(t, { on: ({ command, state: now }) => { if (command === 'deploy' && !done) { done = true; change(now.workers[live].versions); } } });
    assert.match((await state.deploy()).error, /live Worker changed|changed production/);
  }
});

test('when only the staging part fails, the pull request\'s own address is still told', async t => {
  const state = world(t, { on: ({ command }) => { if (command === 'deploy') throw new Error('no upload'); } });
  assert.deepEqual(await state.deploy(), { state: 'failed', shown: '', url: '', preview: 'https://pr-12.staging.plugin.example.com' });
  assert.match(state.lines.join('\n'), /no upload/);
});

test('closing the shown one empties staging and takes its Previews away', async t => {
  const state = world(t, { shown: { number: 13, run: 1 }, previews: ['pr-13', 'pr-12'], old: 13, pulls: [closed(13)] });
  assert.deepEqual(await state.close(13), { state: 'cleared' });
  assert.deepEqual(state.calls, [`secret delete EXAMPLE_APP_CODE on ${stage}`, `secret delete EXAMPLE_ORIGIN on ${stage}`, `deploy to ${stage}`, `preview delete pr-13 on ${stage}`, `preview delete staging on ${live}`]);
  const [{ config, sent, main }] = state.uploads;
  assert.deepEqual(sent, {});
  assert.deepEqual(Object.keys(config).sort(), ['account_id', 'compatibility_date', 'main', 'name', 'no_bundle', 'preview_urls', 'workers_dev']);
  const worker = await import(`data:text/javascript,${encodeURIComponent(main)}`);
  const response = await worker.default.fetch();
  assert.deepEqual([response.status, await response.text()], [404, 'Nothing is on staging yet.']);
  // The next pull request goes there whatever its run.
  state.pulls = [pull(12)];
  assert.equal((await state.deploy({ runId: 2 })).state, 'deployed');
});

test('the next pull request takes the closed one\'s place without a gap', async t => {
  const state = world(t, { shown: { number: 13, run: 900 }, previews: ['pr-13', 'pr-12'], pulls: [pull(12), closed(13)] });
  assert.deepEqual(await state.close(13, true), { state: 'deployed', shown: 12, url: 'https://staging.plugin.example.com' });
  assert.deepEqual(state.calls, [`deploy to ${stage}`, `preview delete pr-13 on ${stage}`]);
  assert.equal(shows(state), label(12, sha));
});

test('the first close after the address moved puts the next one on the staging Worker', async t => {
  const state = world(t, { old: 13, pulls: [pull(12), closed(13)] });
  assert.equal((await state.close(13, true)).state, 'deployed', state.lines.join());
  assert.deepEqual(state.calls, [`preview pr-12 to ${stage}`, `preview pr-12 to ${stage}`, `deploy to ${stage}`, `preview delete staging on ${live}`]);
  assert.equal(shows(state), label(12, sha));
  // Before that, it takes the closed one's place on the live Worker.
  const early = world(t, { old: 13, addressed: false, pulls: [pull(12), closed(13)] });
  assert.equal((await early.close(13, true)).state, 'deployed');
  assert.deepEqual(early.calls, [`preview pr-12 to ${stage}`, `preview staging to ${live}`]);
  // Changed meanwhile, or not fit to be shown: only the closed one goes.
  const changed = world(t, { old: 13, pulls: [pull(12, { draft: true }), closed(13)] });
  assert.deepEqual([await changed.close(13, true), changed.calls], [{ state: 'deleted' }, [`preview delete staging on ${live}`]]);
  const unfit = world(t, { old: 13, pulls: [pull(12), closed(13)], values: {} });
  assert.match((await unfit.close(13, true)).error, /EXAMPLE_APP_CODE/);
  assert.deepEqual(unfit.calls, [`preview delete staging on ${live}`]);
});

test('a close tries both Workers before it reports an error', async t => {
  const failing = part => path => { if (path.includes(part)) throw new Error(`API request failed (500) at ${path}`); };
  for (const shown of [undefined, { number: 13, run: 1 }]) {
    const own = world(t, { shown, old: 13, previews: ['pr-13'], pulls: [closed(13)], fault: failing(`/${stage}/previews/pr-13`) });
    assert.match((await own.close(13)).error, /500/);
    assert.equal(own.calls.at(-1), `preview delete staging on ${live}`);
    const old = world(t, { shown, old: 13, previews: ['pr-13'], pulls: [closed(13)], fault: failing(`/${live}/previews/staging`) });
    assert.match((await old.close(13)).error, /500/);
    assert.equal(old.calls.at(-1), `preview delete pr-13 on ${stage}`);
  }
});

test('if emptying staging stops half way, the error says what to do, and the same run repairs it', async t => {
  let broken = true;
  const state = world(t, { shown: { number: 13, run: 1 }, old: 13, previews: ['pr-13'], pulls: [closed(13)], on: ({ command }) => { if (broken && command === 'deploy') throw new Error('no upload'); } });
  assert.match((await state.close(13)).error, /no upload.*may still show #13.*[Rr]un this job again/s);
  assert.deepEqual([Object.keys(state.workers[stage].previews), Object.keys(state.workers[live].previews)], [[], []]);
  broken = false;
  state.calls.length = 0;
  state.workers[stage].versions = state.workers[stage].versions.filter(version => version.annotations['workers/message'] !== `${repo}@${other}`);
  assert.deepEqual(await state.close(13), { state: 'cleared' });
  assert.deepEqual(state.calls, [`deploy to ${stage}`]);
});

test('a draft that staging shows stays there when another one closes, as today', async t => {
  for (const next of [false, true]) {
    const state = world(t, { shown: { number: 14, run: 1 }, pulls: [pull(12), closed(13), pull(14, { draft: true })] });
    assert.deepEqual([await state.close(13, next), state.calls], [{ state: 'kept', shown: 14 }, []]);
  }
});

test('when the next one cannot be shown, the closed one still leaves', async t => {
  const failing = world(t, { shown: { number: 13, run: 1 }, pulls: [pull(12), closed(13)], previews: ['pr-13'], values: {} });
  assert.match((await failing.close(13, true)).error, /EXAMPLE_APP_CODE/);
  assert.equal(shows(failing), `${repo}@${other}`);
  assert.deepEqual(Object.keys(failing.workers[stage].previews), []);
  const moved = world(t, { shown: { number: 13, run: 1 }, pulls: [pull(12, { draft: true }), closed(13)] });
  assert.deepEqual(await moved.close(13, true), { state: 'cleared' });
});

test('closing another one changes nothing but its own Preview; a reopened one keeps everything', async t => {
  for (const next of [false, true]) {
    const state = world(t, { shown: { number: 14, run: 1 }, previews: ['pr-13'], pulls: [pull(12), closed(13), pull(14)] });
    assert.deepEqual(await state.close(13, next), { state: 'kept', shown: 14 });
    assert.deepEqual(state.calls, [`preview delete pr-13 on ${stage}`]);
  }
  const reopened = world(t, { shown: { number: 13, run: 1 }, previews: ['pr-13'], pulls: [pull(13)] });
  assert.deepEqual([await reopened.close(13), reopened.calls], [{ state: 'kept' }, []]);
});

test('closing when staging is empty already deploys nothing', async t => {
  const state = world(t, { shown: { run: 1 }, previews: ['pr-13'], pulls: [closed(13)] });
  assert.deepEqual([await state.close(13), state.calls], [{ state: 'absent' }, [`preview delete pr-13 on ${stage}`]]);
});

test('closing without a staging Worker is today\'s, and an unclear answer does not keep the closed one up', async t => {
  for (const status of [403, 404]) {
    const state = world(t, { status, old: 13, pulls: [closed(13)] });
    assert.deepEqual([await state.close(13), state.calls], [{ state: 'deleted' }, [`preview delete staging on ${live}`]]);
    assert.match(state.lines.join('\n'), /could not look at example-plugin-staging|no staging Worker/);
  }
  const taken = world(t, { status: 404, old: 13, addressed: false, pulls: [pull(12), closed(13)] });
  assert.equal((await taken.close(13, true)).state, 'deployed');
  assert.deepEqual(taken.calls, [`preview staging to ${live}`]);
  const unclear = world(t, { status: 503, old: 13, pulls: [closed(13)] });
  assert.match((await unclear.close(13)).error, /503/);
  assert.deepEqual(unclear.calls, [`preview delete staging on ${live}`]);
});

test('no run of a pull request writes to the live Worker once staging has the address', async t => {
  for (const run of [state => state.deploy(), state => state.close(13), state => state.close(13, true)]) {
    const state = world(t, { shown: { number: 13, run: 1 }, pulls: [pull(12), closed(13)] });
    await run(state);
    assert.ok(state.calls.length > 0 && untouchedLive(state), state.calls.join());
  }
});

// ---- A key of the staging Worker's own ----

const keyBase = () => ({ env: Object.fromEntries(stagingKeyNames.map(name => [name, { type: 'secret_text' }])) });
const withKey = change => ({ held: stagingKeyNames, keyed: keyBase(), ...change });
const all = [...stagingKeyNames, 'EXAMPLE_APP_CODE', 'EXAMPLE_ORIGIN'].sort();
const secretsOf = state => state.workers[stage].versions[0].resources.bindings.map(item => item.name).sort();

test('a service keeps its staging Worker\'s key, its Previews get it, and its entry signs in with it', async t => {
  for (const [shown, calls] of [[{ run: 1 }, [`preview pr-12 to ${stage}`, `deploy to ${stage}`]], [undefined, [`preview pr-12 to ${stage}`, `preview delete pr-12 on ${stage}`, `preview pr-12 to ${stage}`, `deploy to ${stage}`]]]) {
    const state = world(t, withKey({ shown }));
    assert.equal((await state.deploy()).state, 'deployed', state.lines.join('\n'));
    assert.deepEqual(state.calls, calls);
    // The placeholder that asks for the address gets no key.
    assert.deepEqual(state.uploads.map(({ args }) => args.includes('--ignore-base-config')), shown ? [false, false] : [true, false, false]);
    const { config, sent, main } = state.uploads.at(-1);
    assert.deepEqual(sent, { EXAMPLE_APP_CODE: 'code', EXAMPLE_ORIGIN: 'origin' });
    assert.equal(config.main, 'bundle/staging-access-entry.js');
    assert.match(main, /staging-access-install\.js/);
    assert.deepEqual(config.rules, [{ type: 'ESModule', globs: ['staging-access-*.js', 'worker.js'] }]);
    assert.deepEqual(secretsOf(state), all);
    assert.deepEqual(Object.entries(state.workers[stage].previews['pr-12'].env).filter(([, item]) => item.type === 'secret_text').map(([name]) => name).sort(), all);
  }
});

test('half a key stops a pull request of a service before anything is made, and names infra', async t => {
  for (const options of [{ held: stagingKeyNames.slice(0, 2), keyed: keyBase() }, { held: stagingKeyNames }, { keyed: keyBase() }]) {
    const state = world(t, options);
    assert.match((await state.deploy()).error, /staging key of example-plugin-staging is incomplete.*infra/);
    assert.deepEqual(state.calls, []);
  }
});

test('the placeholder comes back with the key still on it, even half of one', async t => {
  for (const held of [stagingKeyNames, stagingKeyNames.slice(0, 2)]) {
    const state = world(t, { shown: { number: 13, run: 1 }, pulls: [closed(13)], held, keyed: keyBase() });
    assert.deepEqual(await state.close(13), { state: 'cleared' });
    assert.deepEqual(state.calls, [`secret delete EXAMPLE_APP_CODE on ${stage}`, `secret delete EXAMPLE_ORIGIN on ${stage}`, `deploy to ${stage}`]);
    assert.deepEqual(secretsOf(state), [...held].sort());
  }
  // The next one can't be shown with half a key, and the closed one still goes.
  const state = world(t, { shown: { number: 13, run: 1 }, pulls: [pull(12), closed(13)], held: stagingKeyNames.slice(1), keyed: keyBase() });
  assert.match((await state.close(13, true)).error, /incomplete/);
  assert.equal(shows(state), `${repo}@${other}`);
});

test('the next pull request takes a closed one\'s place on a Worker with a key', async t => {
  const state = world(t, withKey({ shown: { number: 13, run: 1 }, pulls: [pull(12), closed(13)] }));
  assert.equal((await state.close(13, true)).state, 'deployed', state.lines.join('\n'));
  assert.deepEqual(secretsOf(state), all);
});

test('a service may not use the names of the key', () => {
  const request = { repo, sha, source_run_url: `https://github.com/${repo}/actions/runs/1`, staging: true, pr_number: 12, pr_action: 'synchronize' };
  for (const name of stagingKeyNames) for (const change of [
    config => { config.secrets.required.push(name); }, config => { config.vars[name] = 'x'; }, config => { config.previews.vars[name] = 'x'; }, config => { config.kv_namespaces[0].binding = name; },
  ]) {
    const wrangler = stagingConfig();
    change(wrangler);
    assert.throws(() => plan(request, { pkg: pkg(), wrangler }), /reserved for the staging Worker's own key|looks like a secret/);
  }
});
