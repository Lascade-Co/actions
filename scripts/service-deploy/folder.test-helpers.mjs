// An invented repo whose helper Workers live in subfolders.
import { account } from './fixtures.test-helpers.mjs';

export const folderPayload = (change = {}) => ({
  repo: 'Lascade-Co/example-service', sha: 'a'.repeat(40),
  source_run_url: 'https://github.com/Lascade-Co/example-service/actions/runs/1',
  folder: 'example-helper', watch: 'shared', ...change,
});

// The shape in question: a local Worker at the top, the real one in env.production.
export const folderConfig = () => ({
  $schema: '../node_modules/wrangler/config-schema.json',
  name: 'example-helper-local',
  account_id: account,
  main: './index.ts',
  compatibility_date: '2026-10-05',
  compatibility_flags: ['nodejs_compat'],
  workers_dev: false,
  preview_urls: false,
  triggers: { crons: ['15 * * * *'] },
  ai: { binding: 'AI', remote: true },
  d1_databases: [{ binding: 'DB', database_name: 'example', database_id: 'local-id' }],
  env: {
    production: {
      name: 'example-helper',
      account_id: account,
      triggers: { crons: ['15 * * * *'] },
      secrets: { required: ['EXAMPLE_API_KEY'] },
      ai: { binding: 'AI' },
      vectorize: [{ binding: 'INDEX', index_name: 'example-index' }],
      workflows: [{ binding: 'JOB', name: 'example-helper', class_name: 'Job' }],
      d1_databases: [{ binding: 'DB', database_name: 'example', database_id: 'production-id' }],
    },
  },
});
