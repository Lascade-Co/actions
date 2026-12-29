// Waits for an artifact that another job of this run is making, and unpacks it.
// The two jobs run side by side: see "The source hand-over" in
// docs/service-deployment.md.
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { execFileSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

const again = 'Start it again with "Re-run all jobs": "Re-run failed jobs" leaves the other job out.';

// GitHub is asked this often, and a little more often once the other job ended.
const every = 15000;
// How long, and how often, to go on looking after the other job has ended.
const lingering = 30000;
const lingerEvery = 10000;
const question = 30000;
const download = 600000;

// `seconds` counts from when the other job is first seen running; until then it
// is waiting for a runner, which has its own limit.
export async function waitForArtifact({ name, peer, directory, env = process.env, fetcher = fetch, pause = ms => new Promise(resolve => setTimeout(resolve, ms)), clock = Date.now, seconds = 600, queuedSeconds = 1800 }) {
  const run = `${env.GITHUB_API_URL}/repos/${env.GITHUB_REPOSITORY}/actions/runs/${env.GITHUB_RUN_ID}`;
  // A lost connection and a server error are asked again; a refusal ends at once.
  const get = async (url, read, limit = question) => {
    let response;
    try {
      response = await fetcher(url, { headers: { Authorization: `Bearer ${env.GH_TOKEN}`, Accept: 'application/vnd.github+json' }, signal: AbortSignal.timeout(limit) });
    } catch {
      return null;
    }
    if (response.status >= 500) return null;
    if (!response.ok) throw new Error(`GitHub refused to show this run's ${name} (HTTP ${response.status})`);
    try { return await read(response); } catch { return null; }
  };
  const json = response => response.json();
  const find = async () => (await get(`${run}/artifacts?name=${encodeURIComponent(name)}&per_page=100`, json))
    ?.artifacts.find(artifact => artifact.name === name && !artifact.expired);
  const unpack = bytes => {
    const work = mkdtempSync(join(tmpdir(), 'handover-'));
    try {
      const archive = join(work, 'artifact.zip');
      writeFileSync(archive, Buffer.from(bytes));
      mkdirSync(directory, { recursive: true });
      execFileSync('unzip', ['-q', '-o', archive, '-d', directory]);
    } finally { rmSync(work, { recursive: true, force: true }); }
  };

  const asked = clock();
  let running, ended, conclusion;
  for (;;) {
    const artifact = await find();
    if (artifact) {
      const bytes = await get(artifact.archive_download_url, response => response.arrayBuffer(), download);
      if (bytes) return unpack(bytes);
    } else {
      const job = (await get(`${run}/attempts/${env.GITHUB_RUN_ATTEMPT}/jobs?per_page=100`, json))?.jobs.find(found => found.name === peer);
      if (job?.status === 'completed') {
        ended ??= clock();
        conclusion = job.conclusion;
      } else if (job?.status === 'in_progress') running ??= clock();
    }
    // The list can show an upload some seconds after the job that made it ended.
    if (ended !== undefined) {
      if (clock() - ended >= lingering) throw new Error(`The ${peer} job ended (${conclusion}) without ${name}. ${again}`);
    } else if (running !== undefined) {
      if (clock() - running >= seconds * 1000) throw new Error(`${name} did not arrive within ${seconds} seconds. ${again}`);
    } else if (clock() - asked >= queuedSeconds * 1000) {
      throw new Error(`The ${peer} job was still waiting for a runner after ${queuedSeconds} seconds. ${again}`);
    }
    await pause(ended === undefined ? every : lingerEvery);
  }
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  const [command, name, directory, peer] = process.argv.slice(2);
  const usage = command === 'wait' && name && directory && peer;
  (usage ? waitForArtifact({ name, directory, peer }) : Promise.reject(new Error('Usage: handover.mjs wait <artifact> <directory> <other job>'))).catch(error => {
    console.error(error.message);
    process.exitCode = 1;
  });
}
