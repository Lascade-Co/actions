import test from 'node:test';
import assert from 'node:assert/strict';
import { plan, previewConfig, validatePayload } from './contract.mjs';
import { account, pkg, sha } from './fixtures.test-helpers.mjs';
import { folderPayload } from './folder.test-helpers.mjs';
import { stagingConfig } from './staging.test-helpers.mjs';

const request = (change = {}) => ({
  repo: 'Lascade-Co/example-service', sha, source_run_url: 'https://github.com/Lascade-Co/example-service/actions/runs/1',
  staging: true, ...change,
});
const make = (wrangler = stagingConfig(), payload = request()) => plan(payload, { pkg: pkg(), wrangler });
const refused = (change, pattern, payload) => {
  const wrangler = stagingConfig();
  change(wrangler);
  assert.throws(() => make(wrangler, payload), pattern);
};

test('a pull request is only understood from a service with staging', () => {
  const source = validatePayload(request({ pr_number: 12, pr_action: 'opened' }));
  assert.deepEqual([source.staging, source.pr_number, source.pr_action], [true, 12, 'opened']);
  const { staging, ...off } = request();
  assert.throws(() => validatePayload({ ...off, pr_number: 12, pr_action: 'opened' }), /Unsupported request field: pr_number/);
  for (const bad of [{ staging: 'yes' }, { pr_number: '12', pr_action: 'opened' }, { pr_number: 0, pr_action: 'opened' },
    { pr_number: 12, pr_action: 'labeled' }, { pr_number: 12 }, { pr_action: 'closed' }]) {
    assert.throws(() => validatePayload(request(bad)), undefined, JSON.stringify(bad));
  }
  assert.equal('staging' in validatePayload(off), false);
});

test('a previews block is accepted only with staging, and staging needs one', () => {
  assert.equal(make().staging, true);
  const { staging, ...off } = request();
  assert.throws(() => make(stagingConfig(), off), /Unsupported key in wrangler\.jsonc: previews/);
  refused(w => { delete w.previews; }, /previews block/);
  refused(w => { delete w.main; w.env = { a: { name: 'a', main: 'a.ts' } }; }, /single Worker/);
  refused(w => { w.env = { local: { name: 'example-local' } }; }, /single Worker/);
});

test('the previews block follows the same rules as production', () => {
  for (const key of ['unsafe', 'secrets', 'env', 'routes', 'define', 'tail_consumers', 'containers', 'build']) {
    refused(w => { w.previews[key] = {}; }, new RegExp(`previews\\.${key}|${key}`));
  }
  refused(w => { w.previews.vars.API_TOKEN = 'x'; }, /previews\.vars.*looks like a secret/);
  refused(w => { w.previews.kv_namespaces = [{ binding: 'K' }]; }, /previews\.kv_namespaces K needs id/);
  refused(w => { w.previews.d1_databases = [{ binding: 'D', database_id: 'x', migrations_dir: 'sql' }]; }, /migrations are not applied/);
  refused(w => { w.previews.queues = { consumers: [{ queue: 'q' }] }; }, /consumers/);
});

test('assets are refused with staging, since a Preview would run without them', () => {
  refused(w => { w.assets = { directory: 'public', run_worker_first: true }; }, /assets are not supported with staging/);
});

test('a preview may not reach anything production is bound to', () => {
  const both = (production, preview = production) => w => { Object.assign(w, production); Object.assign(w.previews, preview); };
  const cases = [
    both({ kv_namespaces: [{ binding: 'A', id: 'one' }] }, { kv_namespaces: [{ binding: 'OTHER', id: 'one' }] }),
    both({ r2_buckets: [{ binding: 'B', bucket_name: 'b' }] }),
    both({ d1_databases: [{ binding: 'D', database_id: 'i' }] }),
    both({ services: [{ binding: 'S', service: 's' }] }),
    both({ vpc_services: [{ binding: 'V', service_id: 'i' }] }),
    both({ workflows: [{ binding: 'W', name: 'n', class_name: 'C' }] }),
    both({ vectorize: [{ binding: 'X', index_name: 'i' }] }),
    both({ queues: { producers: [{ binding: 'Q', queue: 'q' }] } }),
    both({ ratelimits: [{ name: 'R', namespace_id: '1', simple: { limit: 1, period: 60 } }] }),
    both({ durable_objects: { bindings: [{ name: 'O', class_name: 'C', script_name: 'other' }] } }),
    // The production Worker itself.
    w => { w.previews.services = [{ binding: 'ME', service: 'example-plugin' }]; },
  ];
  for (const change of cases) refused(change, /same .* as production/);
  // Its own class, the account-wide AI and repeated var values are not shared resources.
  const wrangler = stagingConfig();
  both({ durable_objects: { bindings: [{ name: 'O', class_name: 'C' }] }, ai: { binding: 'AI' } })(wrangler);
  make(wrangler);
});

test('with a folder or staging, a project slug needs the list of secrets', () => {
  const slug = request({ project_slug: 'example-slug' });
  assert.equal(make(stagingConfig(), slug).infisical_project_slug, 'example-slug');
  for (const secrets of [undefined, {}, { required: [] }, { required: 'A' }, { required: [1] }]) {
    refused(w => { w.secrets = secrets; }, /secrets\.required/, slug);
  }
  assert.equal(validatePayload(folderPayload({ project_slug: 'example-slug' })).project_slug, 'example-slug');
  // A root service without staging keeps taking every value.
  const { staging, ...root } = request({ project_slug: 'example-slug' });
  const wrangler = stagingConfig();
  delete wrangler.previews;
  delete wrangler.secrets;
  make(wrangler, root);
});

test('the preview config holds no production binding or var', () => {
  const result = make();
  assert.deepEqual(previewConfig(stagingConfig(), result.deployments[0]), {
    name: 'example-plugin', account_id: account, main: 'bundle/worker.js', no_bundle: true,
    compatibility_date: '2026-10-15', compatibility_flags: ['nodejs_compat'], workers_dev: false, preview_urls: false,
    observability: { enabled: true },
    previews: { vpc_services: [{ binding: 'backend-network', service_id: 'backend-service' }], vars: { MODE: 'vpc', SHOP: 'on' } },
  });
});
