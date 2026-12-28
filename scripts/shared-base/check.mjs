// Fails unless the shared folder in HEAD is exactly the released one.
// Usage: node check.mjs <folder> <trailer>, from the root of the repo that joined a base.
// Downloaded and run on its own by web-checks.yml: keep it self-contained.
import { execFileSync } from 'node:child_process';

const git = (...args) => execFileSync('git', args, { encoding: 'utf8', stdio: 'pipe' }).trim();

function fail(message) {
  console.error(message);
  process.exit(1);
}

const [folder, trailer, ...extra] = process.argv.slice(2);
if (extra.length || !/^[a-z][a-z0-9-]*$/.test(folder ?? '') || !/^[A-Za-z][A-Za-z0-9-]*$/.test(trailer ?? '')) {
  fail('Usage: node check.mjs <folder> <trailer>');
}

let version;
try {
  version = git('show', `HEAD:${folder}/VERSION`);
} catch {
  fail(`${folder}/VERSION is not committed. Run this from the repo root, after merging the base's release branch.`);
}
if (!/^[1-9][0-9]*$/.test(version)) fail(`${folder}/VERSION must hold a release number. Restore the released file.`);

if (git('rev-parse', '--is-shallow-repository') === 'true') {
  fail('This is a shallow clone, so the release commit cannot be looked up. Check out with fetch-depth: 0 (or run git fetch --unshallow).');
}

// The message alone proves nothing: a squash commit can repeat the trailer.
// A release commit also holds nothing but the folder.
const releases = git('log', '--format=%H', '--extended-regexp', `--grep=^${trailer}: ${version}$`, 'HEAD')
  .split('\n')
  .filter(Boolean)
  .filter((commit) => {
    const entries = git('ls-tree', commit).split('\n');
    return entries.length === 1 && entries[0].startsWith('040000 tree ') && entries[0].endsWith(`\t${folder}`);
  });

if (!releases.length) {
  if (!git('log', '-1', '--format=%H', '--extended-regexp', `--grep=^${trailer}: [0-9]+$`, 'HEAD')) {
    fail(
      `No commit here has a "${trailer}:" trailer, so the base's release branch was never merged.\n` +
        `A site made from the template merges it once:\n` +
        `  git fetch <base repo URL> release\n` +
        `  git merge --allow-unrelated-histories FETCH_HEAD\n` +
        `If files conflict, take the release's side. Use a merge commit, never a squash.`,
    );
  }
  fail(
    `No release commit for "${trailer}: ${version}" in this history.\n` +
      `The update was probably squashed or rebased: merge the base's release branch with a merge commit.\n` +
      `If ${folder}/VERSION was edited by hand, restore it.`,
  );
}

const head = git('rev-parse', `HEAD:${folder}`);
if (!releases.some((commit) => git('rev-parse', `${commit}:${folder}`) === head)) {
  const files = git('diff', '--name-only', '--no-renames', '-z', `${releases[0]}:${folder}`, head)
    .split('\0')
    .filter(Boolean);
  fail(
    `${folder}/ differs from release ${version}:\n` +
      files.map((file) => `  ${folder}/${file}`).join('\n') +
      '\nUndo these changes here and make them in the base repo instead. To restore the released folder:\n' +
      `  git restore --source=${releases[0]} --staged --worktree -- ${folder}\n` +
      'Then commit.',
  );
}

console.log(`${folder}/ matches release ${version}.`);
