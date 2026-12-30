import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { basename, dirname, extname, join, posix } from 'node:path';
import { assert, resourceBindingNames } from './config.mjs';

// The Cloudflare Access service token that lets previews past the staging
// login. It is one central token, so it never comes from a project's Infisical.
export const stagingAccessNames = ['STAGING_ACCESS_CLIENT_ID', 'STAGING_ACCESS_CLIENT_SECRET'];

// Only native Previews: their secrets stay out of the Worker's version history.
// A legacy alias upload would leave them there and fail the next production deploy.
export const usesStagingAccess = plan => ['staging', 'pr', 'shared'].includes(plan.target) && plan.project.preview_mode === 'native';

export function stagingAccess(plan, env) {
  if (!usesStagingAccess(plan)) return undefined;
  const present = stagingAccessNames.filter(name => env[name]?.trim());
  if (!present.length) return undefined;
  assert(present.length === stagingAccessNames.length, 'The staging access token is incomplete; set both of its secrets');
  const { runtime_secrets, asset_binding, environments } = plan.project;
  const used = new Set([...runtime_secrets, asset_binding, ...resourceBindingNames(environments.staging.bindings)]);
  for (const name of stagingAccessNames) assert(!used.has(name), `The project already uses the name ${name}`);
  return Object.fromEntries(stagingAccessNames.map(name => [name, env[name]]));
}

// Puts an entry in front of the built one that replaces global fetch before any
// application module loads. The new files share the built entry's extension, so
// the bundle's own module rules upload them. With `key` it signs in with the staging
// Worker's own key instead of the shared token.
export function wrapEntry(configPath, config, { key = false } = {}) {
  const directory = join(dirname(configPath), dirname(config.main));
  const extension = extname(config.main);
  const file = name => `staging-access-${name}${extension}`;
  const built = JSON.stringify(`./${basename(config.main)}`).replaceAll('"', "'");
  const files = {
    [file('fetch')]: readFileSync(new URL('./staging-access-fetch.mjs', import.meta.url), 'utf8'),
    [file('install')]: key ? `import { env } from 'cloudflare:workers';
import { withStagingKey } from './${file('fetch')}';
globalThis.fetch = withStagingKey(globalThis.fetch, env);
` : `import { env } from 'cloudflare:workers';
import { createStagingFetch } from './${file('fetch')}';
globalThis.fetch = createStagingFetch(globalThis.fetch, () => ({ id: env.${stagingAccessNames[0]}, secret: env.${stagingAccessNames[1]} }));
`,
    // Modules run in import order, so the install comes first.
    [file('entry')]: `import './${file('install')}';
export * from ${built};
export { default } from ${built};
`,
  };
  for (const name of Object.keys(files)) assert(!existsSync(join(directory, name)), `The bundle already contains ${name}`);
  for (const [name, contents] of Object.entries(files)) writeFileSync(join(directory, name), contents, { flag: 'wx' });
  return { ...config, main: posix.join(dirname(config.main), file('entry')) };
}
