// The deploy runners download their scripts one by one, by a list in every job. A
// file that a job's script imports but its list lacks fails every deploy there.
import test from 'node:test';
import assert from 'node:assert/strict';
import { cpSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import { join, posix } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../../', import.meta.url));
const read = path => readFileSync(join(root, path), 'utf8');

const runners = {
  'service-deploy-runner.yml': {
    entries: { plan: ['cli'], source: ['cli', 'handover'], build: ['cli', 'handover'], deploy: ['cli'], report: ['cli'] },
    folder: 'scripts/service-deploy',
    // Read only to wrap a site's Preview, which no service has.
    unused: ['scripts/vinext/staging-access-fetch.mjs'],
  },
  'vinext-deploy-runner.yml': {
    entries: { prepare: ['cli'], build: ['cli'], deploy: ['cli'], 'cleanup-source': ['cli'], cleanup: ['cli'] },
    folder: 'scripts/vinext',
    unused: [],
  },
};

// Every job that downloads scripts: its list, and the scripts it starts.
function jobsOf(workflow) {
  const parts = read(`.github/workflows/${workflow}`).split('\njobs:\n')[1].split(/^ {2}([a-z-]+):\n/m).slice(1);
  const jobs = {};
  for (let i = 0; i < parts.length; i += 2) {
    const lists = [...parts[i + 1].matchAll(/for file in ([^;]+);/g)];
    assert.ok(lists.length <= 1, `${parts[i]} has more than one list`);
    if (!lists.length) { assert.doesNotMatch(parts[i + 1], /node control\//, parts[i]); continue; }
    jobs[parts[i]] = {
      list: [...lists[0][1].matchAll(/(scripts\/[a-z-]+)\/\{([^}]+)\}\.mjs/g)].flatMap(([, folder, names]) => names.split(',').map(name => `${folder}/${name}.mjs`)),
      entries: [...new Set([...parts[i + 1].matchAll(/node control\/(scripts\/\S+\.mjs)/g)].map(match => match[1]))].sort(),
    };
  }
  return jobs;
}

// What a script needs beside it: its imports, theirs, and files read by address.
function neededBy(entries) {
  const needed = new Set();
  const visit = path => {
    if (needed.has(path)) return;
    needed.add(path);
    const text = read(path);
    for (const pattern of [/^(?:import|export)\b[^;]*?\bfrom '(\.[^']+)'/gm, /^import '(\.[^']+)'/gm, /\bimport\('(\.[^']+)'\)/g, /new URL\('(\.[^']+)', import\.meta\.url\)/g]) {
      // Code written into a site's bundle also has imports, of files made there.
      for (const [, specifier] of text.replace(/`[^`]*`/g, '``').matchAll(pattern)) visit(posix.join(posix.dirname(path), specifier));
    }
  };
  entries.forEach(visit);
  return [...needed].sort();
}

for (const [workflow, { entries, folder, unused }] of Object.entries(runners)) {
  const jobs = jobsOf(workflow);

  test(`${workflow}: every job lists every file its scripts import`, () => {
    assert.deepEqual(Object.fromEntries(Object.entries(jobs).map(([job, found]) => [job, found.entries])),
      Object.fromEntries(Object.entries(entries).map(([job, names]) => [job, names.map(name => `${folder}/${name}.mjs`)])));
    // The lists are one and the same: what any of the jobs needs.
    const all = neededBy(Object.values(jobs).flatMap(found => found.entries)).filter(path => !unused.includes(path));
    for (const [job, { list }] of Object.entries(jobs)) assert.deepEqual([...list].sort(), all, job);
  });

  // The same with Node itself: only the listed files, then each one left out.
  test(`${workflow}: the scripts start with the listed files, and with none of them missing`, t => {
    const directory = mkdtempSync(join(tmpdir(), 'runner-files-'));
    t.after(() => rmSync(directory, { recursive: true, force: true }));
    const missing = (files, entry) => {
      const place = mkdtempSync(join(directory, 'run-'));
      for (const path of files) cpSync(join(root, path), join(place, path), { recursive: true });
      // Without arguments or environment each script stops before it does anything.
      const { stderr, status } = spawnSync(process.execPath, [entry], { cwd: place, env: { PATH: process.env.PATH }, encoding: 'utf8' });
      assert.notEqual(status, 0, entry);
      return /ERR_MODULE_NOT_FOUND|Cannot find module/.test(stderr);
    };
    const distinct = new Map(Object.values(jobs).map(({ list, entries: started }) => [JSON.stringify([list, started]), { list, started }]));
    for (const { list, started } of distinct.values()) {
      for (const entry of started) assert.equal(missing(list, entry), false, entry);
      // A file read by address instead of imported is only missed later on.
      const imported = neededBy(started).filter(path => list.includes(path) && !path.endsWith('/staging-access-fetch.mjs'));
      for (const left of imported) {
        assert.ok(started.some(entry => missing(list.filter(path => path !== left), entry)), `${left} was not missed`);
      }
    }
  });
}
