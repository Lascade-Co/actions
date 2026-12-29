import test from 'node:test';
import assert from 'node:assert/strict';
import { execFile, execFileSync } from 'node:child_process';
import { createServer } from 'node:http';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { readFileSync } from 'node:fs';
import { waitForArtifact } from './handover.mjs';
import { scratch } from './fixtures.test-helpers.mjs';

const env = { GITHUB_API_URL: 'https://api.example.com', GITHUB_REPOSITORY: 'Lascade-Co/actions', GITHUB_RUN_ID: '7', GITHUB_RUN_ATTEMPT: '2', GH_TOKEN: 't' };

// `answers` is what each look at the run finds: the artifact or not, and the
// other job's state. A `drop` fails that request like a lost connection.
function run(t, answers, { failures = [] } = {}) {
  const box = scratch(t);
  box.write('in/recipient.pub', 'age1example\n');
  execFileSync('zip', ['-q', '-j', box.path('a.zip'), box.path('in/recipient.pub')]);
  const asked = [];
  const pauses = [];
  let look = 0;
  let now = 0;
  const fetcher = async (url, options = {}) => {
    const { pathname, search } = new URL(url);
    asked.push({ pathname, search, options, at: now });
    const reply = body => ({ ok: true, status: 200, json: async () => body, arrayBuffer: async () => body });
    const failure = failures.shift();
    if (failure === 'drop') throw new TypeError('fetch failed');
    if (failure) return { ok: false, status: failure, json: async () => ({}) };
    const answer = answers[Math.min(look, answers.length - 1)];
    const listed = answer.listed ?? (answer.there ? [{ name: 'wanted', expired: false, archive_download_url: 'https://api.example.com/zip' }] : []);
    if (pathname.endsWith('/artifacts')) { look += 1; return reply({ artifacts: listed }); }
    if (pathname.endsWith('/jobs')) {
      const current = answers[Math.min(look - 1, answers.length - 1)];
      return reply({ jobs: current.absent ? [] : [{ name: 'other', status: current.status ?? 'in_progress', conclusion: current.conclusion ?? null }] });
    }
    if (pathname === '/zip') {
      if (answer.cut?.shift()) return { ok: true, status: 200, arrayBuffer: async () => { throw new TypeError('terminated'); } };
      return reply(readFileSync(box.path('a.zip')));
    }
    throw new Error(`Unexpected ${pathname}`);
  };
  const wait = () => waitForArtifact({
    name: 'wanted', peer: 'other', directory: box.path('out'), env, fetcher,
    pause: async ms => { pauses.push(ms); now += ms; }, clock: () => now, seconds: 60, queuedSeconds: 600,
  });
  return { box, asked, pauses, wait, elapsed: () => now };
}
const times = (count, answer) => Array.from({ length: count }, () => answer);
const running = {};
const there = { there: true };
const queued = { status: 'queued' };
const ended = (conclusion = 'failure') => ({ status: 'completed', conclusion });

test('waits for an artifact of this run and unpacks it, asking every 15 seconds', async t => {
  const made = run(t, [running, running, there]);
  await made.wait();
  assert.equal(readFileSync(made.box.path('out/recipient.pub'), 'utf8'), 'age1example\n');
  assert.equal(made.asked[0].pathname, '/repos/Lascade-Co/actions/actions/runs/7/artifacts');
  assert.equal(made.asked[0].search, '?name=wanted&per_page=100');
  assert.ok(made.asked.some(call => call.pathname === '/repos/Lascade-Co/actions/actions/runs/7/attempts/2/jobs'));
  assert.deepEqual(made.pauses, [15000, 15000]);
});

test('only the artifact of that name that has not expired is taken', async t => {
  const url = 'https://api.example.com/zip';
  for (const listed of [[{ name: 'wanted-too', expired: false, archive_download_url: url }], [{ name: 'wanted', expired: true, archive_download_url: url }]]) {
    const made = run(t, [{ listed }]);
    await assert.rejects(made.wait(), /did not arrive/);
    assert.equal(made.asked.some(call => call.pathname === '/zip'), false);
  }
});

test('the clock starts when the other job runs; a queue has its own, longer limit', async t => {
  // Ten minutes would end it if queueing counted against the one minute of running.
  await run(t, [...times(20, queued), ...times(3, running), there]).wait();
  await run(t, [...times(10, { absent: true }), there]).wait();
  await assert.rejects(run(t, [queued]).wait(), /was still waiting for a runner after 600 seconds.*Re-run all jobs/s);
  const slow = run(t, [...times(8, queued), running]);
  await assert.rejects(slow.wait(), /did not arrive within 60 seconds.*Re-run all jobs/s);
  assert.equal(slow.elapsed(), 8 * 15000 + 60000);
});

test('when the other job has ended, a few more looks are taken before giving up', async t => {
  for (const conclusion of ['failure', 'success', 'skipped']) {
    const made = run(t, [ended(conclusion)]);
    await assert.rejects(made.wait(), new RegExp(`other job ended \\(${conclusion}\\).*Re-run all jobs`, 's'));
    assert.equal(made.elapsed(), 30000);
  }
  // The list can show an upload some seconds after its job has ended.
  await run(t, [ended('success'), ended('success'), ended('success'), { ...ended('success'), there: true }]).wait();
});

test('a server error or a lost connection is waited out, a refusal is not', async t => {
  await run(t, [there], { failures: [502, 503] }).wait();
  await run(t, [there], { failures: ['drop', undefined, 'drop'] }).wait();
  await run(t, [running, there], { failures: [undefined, 'drop'] }).wait();
  // Cut off in the middle of the download.
  await run(t, [{ there: true, cut: [true] }]).wait();
  const refused = run(t, [there], { failures: [403] });
  await assert.rejects(refused.wait(), /403/);
  assert.equal(refused.asked.length, 1);
});

test('a download has longer than a question', async t => {
  const limits = [];
  const timeout = AbortSignal.timeout.bind(AbortSignal);
  t.mock.method(AbortSignal, 'timeout', ms => { limits.push(ms); return timeout(ms); });
  await run(t, [there]).wait();
  assert.deepEqual(limits, [30000, 600000]);
});

// The command line the workflow uses, against a server on this machine.
test('the workflow\'s command waits for the name it is given', async t => {
  const box = scratch(t);
  box.write('in/recipient.pub', 'age1example\n');
  execFileSync('zip', ['-q', '-j', box.path('a.zip'), box.path('in/recipient.pub')]);
  const asked = [];
  const server = createServer((request, response) => {
    asked.push(request.url);
    if (request.url === '/zip') return response.end(readFileSync(box.path('a.zip')));
    response.setHeader('content-type', 'application/json');
    return response.end(JSON.stringify({ artifacts: [{ name: 'wanted', expired: false, archive_download_url: `http://127.0.0.1:${server.address().port}/zip` }] }));
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => server.close());
  const script = fileURLToPath(new URL('./handover.mjs', import.meta.url));
  await promisify(execFile)(process.execPath, [script, 'wait', 'wanted', box.path('out'), 'other'], {
    env: { ...env, GITHUB_API_URL: `http://127.0.0.1:${server.address().port}`, PATH: process.env.PATH }, timeout: 20000,
  });
  assert.equal(asked[0], '/repos/Lascade-Co/actions/actions/runs/7/artifacts?name=wanted&per_page=100');
  assert.equal(readFileSync(box.path('out/recipient.pub'), 'utf8'), 'age1example\n');
});
