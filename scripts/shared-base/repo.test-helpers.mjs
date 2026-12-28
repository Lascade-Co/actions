// Throwaway git repos for the shared-base tests. No user or system git config, so
// local identity and signing cannot change what the tests see.
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { pathToFileURL, fileURLToPath } from 'node:url';

const env = {
  ...process.env,
  GIT_CONFIG_GLOBAL: '/dev/null',
  GIT_CONFIG_NOSYSTEM: '1',
  GIT_AUTHOR_NAME: 'Test',
  GIT_AUTHOR_EMAIL: 'test@example.com',
  GIT_COMMITTER_NAME: 'Test',
  GIT_COMMITTER_EMAIL: 'test@example.com',
};

export function sandbox(t) {
  const root = mkdtempSync(join(tmpdir(), 'shared-base-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  return {
    repo(name) {
      const dir = join(root, name);
      mkdirSync(dir);
      const repo = open(dir);
      repo.git('init', '-q', '-b', 'main');
      return repo;
    },
    clone(source, name, ...args) {
      const dir = join(root, name);
      open(root).git('clone', '-q', ...args, pathToFileURL(source.dir).href, dir);
      return open(dir);
    },
  };
}

function open(dir) {
  const git = (...args) => execFileSync('git', args, { cwd: dir, env, encoding: 'utf8', stdio: 'pipe' }).trim();
  const write = (files) => {
    for (const [path, content] of Object.entries(files)) {
      if (content === null) {
        rmSync(join(dir, path));
        continue;
      }
      mkdirSync(dirname(join(dir, path)), { recursive: true });
      writeFileSync(join(dir, path), content);
    }
  };
  const commit = (files, message = 'change') => {
    write(files);
    git('add', '-A');
    git('commit', '-q', '-m', message);
    return git('rev-parse', 'HEAD');
  };
  const script = (name, ...args) =>
    spawnSync(process.execPath, [fileURLToPath(new URL(`./${name}`, import.meta.url)), ...args], { cwd: dir, env, encoding: 'utf8' });
  return { dir, git, write, commit, script };
}
