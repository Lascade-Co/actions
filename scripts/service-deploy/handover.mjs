// Waits for an artifact that another job of this run is making, and unpacks it.
// The two jobs run side by side: see "The source hand-over" in
// docs/service-deployment.md.
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { execFileSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

const again = 'Start it again with "Re-run all jobs": "Re-run failed jobs" leaves the other job out.';

export async function waitForArtifact({ name, peer, directory, env = process.env, fetcher = fetch, pause = ms => new Promise(resolve => setTimeout(resolve, ms)), clock = Date.now, seconds = 600 }) {
  const run = `${env.GITHUB_API_URL}/repos/${env.GITHUB_REPOSITORY}/actions/runs/${env.GITHUB_RUN_ID}`;
  const deadline = clock() + seconds * 1000;
  // A server error is waited out like an absence; a refusal ends at once.
  const get = async url => {
    const response = await fetcher(url, { headers: { Authorization: `Bearer ${env.GH_TOKEN}`, Accept: 'application/vnd.github+json' }, signal: AbortSignal.timeout(30000) });
    if (response.status >= 500) return null;
    if (!response.ok) throw new Error(`GitHub refused to show this run's ${name} (HTTP ${response.status})`);
    return response;
  };
  const find = async () => {
    const response = await get(`${run}/artifacts?name=${encodeURIComponent(name)}&per_page=100`);
    return response && (await response.json()).artifacts.find(artifact => artifact.name === name && !artifact.expired);
  };
  for (;;) {
    let artifact = await find();
    if (!artifact) {
      const response = await get(`${run}/attempts/${env.GITHUB_RUN_ATTEMPT}/jobs?per_page=100`);
      const job = response && (await response.json()).jobs.find(found => found.name === peer);
      if (job?.status === 'completed') {
        // It may have uploaded and ended between the two looks.
        artifact = await find();
        if (!artifact) throw new Error(`The ${peer} job ended (${job.conclusion}) without ${name}. ${again}`);
      }
    }
    if (artifact) {
      const response = await get(artifact.archive_download_url);
      if (response) {
        const work = mkdtempSync(join(tmpdir(), 'handover-'));
        try {
          const archive = join(work, 'artifact.zip');
          writeFileSync(archive, Buffer.from(await response.arrayBuffer()));
          mkdirSync(directory, { recursive: true });
          execFileSync('unzip', ['-q', '-o', archive, '-d', directory]);
          return;
        } finally { rmSync(work, { recursive: true, force: true }); }
      }
    }
    if (clock() >= deadline) throw new Error(`${name} did not arrive within ${seconds} seconds. ${again}`);
    await pause(5000);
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
