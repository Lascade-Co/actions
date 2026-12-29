// Finds the one helper submodule a site may use, and prints where it goes and the pinned commit
// as step outputs. Usage: node helper.mjs <helper repo name>, from the root of the site.
// Reads the commit, never the working tree, and runs none of the site's code.
// Downloaded and run on its own by web-checks.yml: keep it self-contained.
import { execFileSync } from 'node:child_process';

const git = (...args) => execFileSync('git', args, { encoding: 'utf8', stdio: 'pipe' });

function fail(message) {
  console.error(message);
  process.exit(1);
}

const [helper, ...extra] = process.argv.slice(2);
if (extra.length || !/^[A-Za-z0-9][A-Za-z0-9_.-]*$/.test(helper ?? '') || helper.endsWith('.git')) {
  fail('Usage: node helper.mjs <helper repo name>, without the organization');
}

let settings;
try {
  settings = git('config', '--blob', 'HEAD:.gitmodules', '--null', '--list').split('\0').filter(Boolean);
} catch {
  fail('This commit has no readable .gitmodules. Remove the helper input from checks.yml if the site has no helper.');
}

const modules = new Map();
for (const setting of settings) {
  const [, name, key, value] = /^submodule\.([^\n]+)\.([a-z0-9-]+)\n([^]*)$/.exec(setting) ?? fail('Invalid .gitmodules: only submodule sections are allowed.');
  const module = modules.get(name) ?? modules.set(name, {}).get(name);
  if (key in module && (key === 'path' || key === 'url')) fail(`Invalid .gitmodules: a submodule has more than one ${key}.`);
  module[key] = value;
}
if (modules.size !== 1) fail(`The checks fetch exactly one submodule, and .gitmodules has ${modules.size}.`);

const [{ path = '', url = '' }] = modules.values();
if (![`git@github.com:Lascade-Co/${helper}`, `https://github.com/Lascade-Co/${helper}`].includes(url.replace(/\.git$/, ''))) {
  fail(`The submodule is not Lascade-Co/${helper}, the only helper checks.yml names.`);
}
if (!/^[A-Za-z0-9_][A-Za-z0-9_.-]*(?:\/[A-Za-z0-9_][A-Za-z0-9_.-]*)*$/.test(path)) fail('Invalid submodule path in .gitmodules.');

const sha = /^160000 commit ([a-f0-9]{40})\t/.exec(git('ls-tree', 'HEAD', '--', path))?.[1];
if (!sha) fail(`${path} is not a pinned submodule in this commit.`);

console.log(`path=${path}\nsha=${sha}`);
