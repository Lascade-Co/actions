# Shared service deployment

Deploys Workers that are not Vinext sites: APIs, MCP servers, scheduled jobs.
The repo's code never runs in the job that holds the Cloudflare token.

| Job | Runs | Credentials beyond the source token |
| --- | --- | --- |
| `plan` | checks the request, that the commit is the head of `main`, and the config | none |
| `build` | `pnpm install --frozen-lockfile`, `pnpm run check:deploy`, then `wrangler deploy --dry-run --outdir` with the repo's own Wrangler | none |
| `deploy` | installs the pinned Wrangler, checks the bundle, uploads it with `--no-bundle`, verifies | Cloudflare (upload step), Infisical (the step before) |
| `report` | commit status `service-deploy/production` | none |

Only `main` deploys. There are no previews and no `dev` or staging deploys.

## Source repository contract

- `package.json` pins `packageManager` (pnpm) and an exact `wrangler` version, and
  has a `check:deploy` script. `pnpm-lock.yaml` is committed. No submodules.
- `wrangler.jsonc` may hold comments and trailing commas. With a top-level
  `main` it deploys one Worker and may not declare `env`. Without one, every `env`
  is its own Worker, deployed in order; each needs `name` and `main`, and its own
  bindings and `vars` (Wrangler does not inherit them).
- `workers_dev` and `preview_urls` are `false`. All Workers use one `account_id`.
- The Worker already exists, and an admin has added it to the deploy token.

A request names only the repo and the commit, plus `project_slug`. Call it with
[`triggers/service-deploy.yml`](../triggers/service-deploy.yml).

## What the config may hold

Anything else is refused by name.

- `name`, `main`, `env`, `$schema`
- `account_id`, `compatibility_date`, `compatibility_flags`, `workers_dev`,
  `preview_urls`, `upload_source_maps`, `observability`, `limits`, `placement`
- `assets` (`directory`, `binding`, `html_handling`, `not_found_handling`,
  `run_worker_first`), `vars`, `triggers.crons`, `secrets.required`, `migrations`
- `kv_namespaces`, `r2_buckets`, `d1_databases`, `services`, `vpc_services`,
  `durable_objects.bindings`, `workflows`, `queues` (`producers`, `consumers`),
  `ai`, `vectorize`, `images`, `version_metadata`, `analytics_engine_datasets`,
  `ratelimits`

Also refused:

- `build`: it would run again during the upload, next to the token.
- `route` and `routes`: hostnames are managed outside this runner.
- `d1_databases[].migrations_dir`: D1 migrations are not applied yet.
- A `vars` name containing a word such as `SECRET`, `TOKEN`, `PASSWORD`, `PASS`,
  `PRIVATE` or `KEY`. This also catches public keys; store those elsewhere.
- Build settings that are not listed, such as `define`, `alias`, `rules` or
  `tsconfig`. Add them to `scripts/service-deploy/contract.mjs` when a service
  needs one.

`assets.directory` is a folder inside the repo, not the repo root, without
symlinks. It travels in the sealed artifact with the bundle.

## Secrets and schedules

Secrets already on a Worker stay. With a `project_slug`, Infisical's `prod`
values go up to every Worker of the repo through `--secrets-file`; a value named
like a binding or `var` is refused. Errors give counts of secrets, never names.

`vars` replace the Worker's plain settings. With `triggers.crons`, the schedules
become exactly that list (`[]` removes them). Without it they are not touched,
and a Worker that has schedules is refused.

## What can go wrong

Every refusal happens before the first upload. If a newer commit is on `main` by
then, nothing is uploaded and the status says it was superseded; once uploads
start they all finish. Each new version must have 100% of traffic, keep every
secret and match the schedules. On a failure the error says which Workers are
live and which are not. Nothing is rolled back: fix the cause and re-run, or roll
back by hand.

All service deploys share one queue. Vinext deploys have their own, so one Worker
must not be deployed by both.
