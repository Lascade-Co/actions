// An invented service with a shared staging Preview.
import { account } from './fixtures.test-helpers.mjs';

export const stagingConfig = () => ({
  name: 'example-plugin',
  account_id: account,
  main: 'worker.ts',
  compatibility_date: '2026-10-15',
  compatibility_flags: ['nodejs_compat'],
  workers_dev: false,
  preview_urls: false,
  observability: { enabled: true },
  vars: { MODE: 'public', SHOP: 'on' },
  secrets: { required: ['EXAMPLE_APP_CODE', 'EXAMPLE_ORIGIN'] },
  kv_namespaces: [{ binding: 'CACHE', id: 'production-cache' }],
  previews: {
    vpc_services: [{ binding: 'backend-network', service_id: 'backend-service' }],
    vars: { MODE: 'vpc', SHOP: 'on' },
  },
});
