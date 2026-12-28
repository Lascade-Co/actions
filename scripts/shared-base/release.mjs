// Commits the folder of HEAD, and nothing else, as the next commit on the local `release` branch.
// Usage: node release.mjs <folder> <trailer>, from the root of a base repo. Pushing is the caller's job.
// Downloaded and run on its own by base-release.yml: keep it self-contained.
import { execFileSync } from 'node:child_process';

const run = (args, input) => execFileSync('git', args, { encoding: 'utf8', stdio: 'pipe', input }).trim();
const git = (...args) => run(args);

function fail(message) {
  console.error(message);
  process.exit(1);
}

const [folder, trailer, ...extra] = process.argv.slice(2);
if (extra.length || !/^[a-z][a-z0-9-]*$/.test(folder ?? '') || !/^[A-Za-z][A-Za-z0-9-]*$/.test(trailer ?? '')) {
  fail('Usage: node release.mjs <folder> <trailer>');
}

if (git('rev-parse', '--is-shallow-repository') === 'true') {
  fail('This is a shallow clone, so the release history is incomplete. Check out with fetch-depth: 0 (or run git fetch --unshallow).');
}

// Sites get these bytes as they are, so a CRLF file would reach every one of them.
function crlfFiles() {
  try {
    // -I skips binary files. git grep exits 1 when nothing matches.
    return git('grep', '-I', '-l', '-z', '--basic-regexp', '-e', '\r$', 'HEAD', '--', folder)
      .split('\0')
      .filter(Boolean)
      .map((match) => match.slice('HEAD:'.length));
  } catch (error) {
    if (error.status === 1) return [];
    throw error;
  }
}

const crlf = crlfFiles();
if (crlf.length) {
  fail(`These files have CRLF line endings. Convert them to LF:\n${crlf.map((file) => `  ${file}`).join('\n')}`);
}

function commitAt(ref) {
  try {
    return git('rev-parse', '--verify', '--quiet', `${ref}^{commit}`);
  } catch {
    return null;
  }
}

function versionAt(commit) {
  const version = git('show', `${commit}:${folder}/VERSION`);
  if (!/^[1-9][0-9]*$/.test(version)) fail(`${folder}/VERSION must be a whole number, starting at 1.`);
  return Number(version);
}

// A local branch can be ahead of origin (an unpushed release); a fresh clone has only origin's.
const previous = commitAt('refs/heads/release') ?? commitAt('refs/remotes/origin/release');
if (previous && git('ls-tree', '--name-only', previous) !== folder) {
  fail(`The release branch must hold only ${folder}/. It was not written by this script.`);
}

const tree = git('rev-parse', `HEAD:${folder}`);
if (previous && git('rev-parse', `${previous}:${folder}`) === tree) {
  git('update-ref', 'refs/heads/release', previous);
  console.log(`${folder}/ is unchanged since release ${versionAt(previous)}.`);
  process.exit(0);
}

const version = versionAt('HEAD');
const expected = previous ? versionAt(previous) + 1 : 1;
if (version !== expected) {
  fail(`${folder}/ changed, so ${folder}/VERSION must be ${expected}, not ${version}.`);
}

const root = run(['mktree'], `040000 tree ${tree}\t${folder}\n`);
const commit = git(
  'commit-tree', root,
  ...(previous ? ['-p', previous] : []),
  '-m', `Release ${version}`,
  '-m', `${trailer}: ${version}`,
);
git('update-ref', 'refs/heads/release', commit);
console.log(`Release ${version}: ${commit}`);
