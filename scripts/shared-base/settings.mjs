// Turns the placeholder settings of a site's checks.yml into lines for $GITHUB_ENV.
// Usage: node settings.mjs < settings. One NAME=value per line; blank lines and # comments are skipped.
// Messages name the line or the setting, never the value.
// Downloaded and run on its own by web-checks.yml: keep it self-contained.
import { readFileSync } from 'node:fs';

// The names the deploy runner refuses too (scripts/vinext/config.mjs): they would change the runner, not the site.
const reserved = /^(?:NODE_|NPM_|PNPM_|YARN_|GITHUB_|GH_|ACTIONS_|RUNNER_|CLOUDFLARE_|WRANGLER_|INFISICAL_|CI$|PATH$|HOME$|BASH_ENV$|ENV$)/;

function fail(message) {
  console.error(message);
  process.exit(1);
}

const settings = new Map();
for (const [index, text] of readFileSync(0, 'utf8').split(/\r?\n/).entries()) {
  const line = text.trim();
  if (!line || line.startsWith('#')) continue;
  const [, name, value] = /^([A-Z][A-Z0-9_]*)=([^\r\0]+)$/.exec(line) ?? fail(`Placeholder settings, line ${index + 1}: expected NAME=value.`);
  if (reserved.test(name)) fail(`${name} is reserved for the runner and cannot be a placeholder setting.`);
  if (settings.has(name)) fail(`${name} is set twice in the placeholder settings.`);
  settings.set(name, value);
}
if (!settings.size) fail('The placeholder settings are empty. Remove the build_env input or add NAME=value lines.');

for (const [name, value] of settings) console.log(`${name}=${value}`);
console.error(`Placeholder settings: ${[...settings.keys()].join(', ')}`);
