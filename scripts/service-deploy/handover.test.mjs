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

// `answers` is what each look at the run finds: the artifact or not, and the other job's state.
function run(t, answers, { failures = [] } = {}) {
  const box = scratch(t);
  box.write('in/recipient.pub', 'age1example\n');
  execFileSync('zip', ['-q', '-j', box.path('a.zip'), box.path('in/recipient.pub')]);
  const asked = [];
  let look = 0;
  const fetcher = async (url, options = {}) => {
    const { pathname, search } = new URL(url);
    asked.push({ pathname, search, options });
    const reply = body => ({ ok: true, status: 200, json: async () => body, arrayBuffer: async () => body });
    const failure = failures.shift();
    if (failure) return { ok: false, status: failure, json: async () => ({}) };
    const answer = answers[Math.min(look, answers.length - 1)];
    if (pathname.endsWith('/artifacts')) return reply({ artifacts: answer.there ? [{ name: 'wanted', expired: false, archive_download_url: 'https://api.example.com/zip' }] : [] });
    if (pathname.endsWith('/jobs')) { look += 1; return reply({ jobs: [{ name: 'other', status: answer.status ?? 'in_progress', conclusion: answer.conclusion ?? null }] }); }
    if (pathname === '/zip') return reply(readFileSync(box.path('a.zip')));
    throw new Error(`Unexpected ${pathname}`);
  };
  let now = 0;
  const wait = () => waitForArtifact({ name: 'wanted', peer: 'other', directory: box.path('out'), env, fetcher, pause: async ms => { now += ms; }, clock: () => now, seconds: 60 });
  return { box, asked, wait };
}

test('waits for an artifact of this run and unpacks it', async t => {
  const made = run(t, [{}, {}, { there: true }]);
  await made.wait();
  assert.equal(readFileSync(made.box.path('out/recipient.pub'), 'utf8'), 'age1example\n');
  assert.equal(made.asked[0].pathname, '/repos/Lascade-Co/actions/actions/runs/7/artifacts');
  assert.equal(made.asked[0].search, '?name=wanted&per_page=100');
  assert.ok(made.asked.some(call => call.pathname === '/repos/Lascade-Co/actions/actions/runs/7/attempts/2/jobs'));
});

test('gives up at once when the other job has ended without it, and says how to run again', async t => {
  for (const conclusion of ['failure', 'success', 'skipped']) {
    const made = run(t, [{ status: 'completed', conclusion }]);
    await assert.rejects(made.wait(), new RegExp(`other job ended \\(${conclusion}\\).*Re-run all jobs`, 's'));
  }
  // It may upload and end between the two looks.
  const late = run(t, [{ status: 'completed', conclusion: 'success' }, { there: true }]);
  await late.wait();
});

test('gives up after its time with the same advice', async t => {
  await assert.rejects(run(t, [{}]).wait(), /did not arrive within 60 seconds.*Re-run all jobs/s);
});

test('a server error is waited out, a refusal is not', async t => {
  await run(t, [{ there: true }], { failures: [502, 503] }).wait();
  await assert.rejects(run(t, [{ there: true }], { failures: [403] }).wait(), /403/);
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
