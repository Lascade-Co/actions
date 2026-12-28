import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';

// Invented service used by the service-deploy tests.
export const sha = 'a'.repeat(40);
export const account = '0'.repeat(32);
export const payload = () => ({ repo: 'Lascade-Co/example-service', sha, source_run_url: 'https://github.com/Lascade-Co/example-service/actions/runs/1' });
export const pkg = () => ({
  packageManager: 'pnpm@10.33.4',
  scripts: { 'check:deploy': 'tsc --noEmit' },
  devDependencies: { wrangler: '4.176.0' },
});
export const single = () => ({
  $schema: './node_modules/wrangler/config-schema.json',
  name: 'example-service',
  account_id: account,
  main: 'src/worker.ts',
  compatibility_date: '2026-10-13',
  compatibility_flags: ['nodejs_compat'],
  workers_dev: false,
  preview_urls: false,
  observability: { enabled: true },
});
export const several = () => {
  const { main, name, ...shared } = single();
  return {
    ...shared,
    env: {
      one: { name: 'example-one', main: 'src/one.ts', kv_namespaces: [{ binding: 'CACHE', id: '1'.repeat(32) }] },
      two: { name: 'example-two', main: 'src/two.ts', triggers: { crons: ['*/5 * * * *'] }, vars: { MODE: 'two' } },
    },
  };
};

// A scratch folder with helpers, removed after the test.
export function scratch(t) {
  const root = mkdtempSync(join(tmpdir(), 'service-deploy-test-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const write = (path, content) => {
    mkdirSync(dirname(join(root, path)), { recursive: true });
    writeFileSync(join(root, path), content);
  };
  return { root, write, path: (...parts) => join(root, ...parts) };
}

// Stands in for `wrangler deploy --dry-run --outdir`.
export function fakeBundler({ map = true, seen = [] } = {}) {
  return (command, args, options) => {
    seen.push({ command, args, options });
    const out = args[args.indexOf('--outdir') + 1];
    const env = args.includes('--env') ? args[args.indexOf('--env') + 1] : null;
    const entry = env === null ? 'worker.js' : `${env}.js`;
    mkdirSync(out, { recursive: true });
    writeFileSync(join(out, entry), `export default {}; // ${env}`);
    if (map) writeFileSync(join(out, `${entry}.map`), '{}');
    writeFileSync(join(out, 'README.md'), 'generated');
    writeMeta(args, [entry, `${entry}.map`]);
  };
}

// Wrangler's `--metafile`: the files it bundled and the files it wrote.
export function writeMeta(args, outputs, inputs = []) {
  if (!args.includes('--metafile')) return;
  writeFileSync(args[args.indexOf('--metafile') + 1], JSON.stringify({
    inputs: Object.fromEntries(inputs.map(path => [path, {}])),
    outputs: Object.fromEntries(outputs.map(name => [`../out/${name}`, {}])),
  }));
}
