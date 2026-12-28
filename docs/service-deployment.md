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

- `package.json` pins `packageManager` (pnpm) and an exact `wrangler` version,
  4.176.0 or later, and has a `check:deploy` script. `pnpm-lock.yaml` is committed. No submodules.
- `wrangler.jsonc` may hold comments and trailing commas. With a top-level
  `main` it deploys one Worker and may not declare `env`. Without one, every `env`
  is its own Worker, deployed in order; each needs `name` and `main`, and its own
  bindings and `vars` (Wrangler does not inherit them).
- `workers_dev` and `preview_urls` are `false`. All Workers use one `account_id`,
  which must be the runner's `CLOUDFLARE_ACCOUNT_ID`.
- Every binding names its resource (`id`, `bucket_name`, `database_id`,
  `service`, `queue` and so on). One without is refused, as Wrangler could create
  a resource for it. Create buckets and queues first: what Wrangler does with a
  name that does not exist is untested.
- The Worker already exists, and an admin has added it to the deploy token.

A request names only the repo and the commit, plus `project_slug`. Call it with
[`triggers/service-deploy.yml`](../triggers/service-deploy.yml).

## Which repo owns a Worker

Every upload carries the message `<repo>@<sha>`. Before uploading, the runner
looks for it on each Worker: on the latest and every active version, and walking
back through up to 100 versions past those that name no repo (a secret change or
a dashboard edit makes such a version):

- A message naming another repo stops the deploy. Vinext deploys count too. The
  repo is read without case, and the commit may be 7 to 40 characters.
- With no repo named (the first deploy from here), the Worker's name must equal
  the repo's name, or the actions variable `SERVICE_ADOPT` (production
  environment) must hold `Lascade-Co/<repo>:<worker>`. Entries are separated by
  spaces. Remove an entry after the first deploy. The variable's value shows in
  this public repo's step header.

This guards against accidents, such as a copied `wrangler.jsonc`, between repo
owners who are trusted. To move a Worker to another repo, an admin deploys it
once by hand with the new message.

Accepted: `project_slug` and shared resources (queues, D1, KV, services) are not
tied to a repo.

## Pull request checks

A service calls the shared
[`web-checks.yml`](vinext-deployment.md#pull-request-checks) from its own
`.github/workflows/checks.yml`. It checks that `service-base/` matches its
release, installs with a frozen lockfile and runs `check:deploy`, without
secrets:

```yaml
name: Checks
on:
  pull_request:
permissions:
  contents: read
jobs:
  checks:
    uses: Lascade-Co/actions/.github/workflows/web-checks.yml@main
    with:
      folder: service-base
      trailer: Service-Base-Version
      build: false
      crawl: false
      check_deploy: true
```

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
- `deleted_classes`, and `transferred_classes` with `from_script`, in
  `migrations`: an admin does these by hand, then removes the key from that entry
  and keeps its `tag`.
- A `vars` name containing a word such as `SECRET`, `TOKEN`, `PASSWORD`, `PASS`,
  `PRIVATE` or `KEY`, at any depth. A name containing `PUBLIC` is allowed.
- Build settings that are not listed, such as `define`, `alias`, `rules` or
  `tsconfig`. Add them to `scripts/service-deploy/contract.mjs` when a service
  needs one.

### Assets and the sign-in

Cloudflare serves an asset file before the Worker runs, so it would skip the
service's sign-in. `assets` is therefore refused unless `run_worker_first` is
`true` (not a list of routes), so that every request reaches the Worker, which
checks it and then reads the file through the assets binding.

`assets.directory` is published, so it must be a folder of its own, such as
`public`: not the repo root, not `src`, no folder holding a Worker's `main`, and
no `node_modules` or dot folder. It holds no symlinks, and travels in the sealed
artifact with the bundle.

### Files from outside the repo

A dry run bundles whatever an import, a `tsconfig` path or a symlink leads to,
anywhere on the build runner. The build job refuses a bundle that used a file
from outside the repo, text and wasm modules included. This catches mistakes,
not intent: the repo's code runs in that job and could copy a file in first.

## Secrets and schedules

Secrets already on a Worker stay. With a `project_slug`, Infisical's `prod`
values go up to every Worker of the repo through `--secrets-file`; a value named
like a binding or `var` is refused. Errors give counts of secrets, never names.

`vars` replace the Worker's plain settings. With `triggers.crons`, the schedules
become exactly that list (`[]` removes them). Without it they are not touched,
and a Worker that has schedules is refused.

## What can go wrong

The runner's own refusals all come before the first upload. Wrangler's, from
`--strict` over dashboard changes, come at each Worker's upload, so earlier
Workers may already be live. Beyond the config, the runner refuses a Worker that:

- has a traffic split;
- was last changed through the API (`last_deployed_from`; see below);
- serves a secret its latest version lacks (see below);
- has a secret with the name of a binding or `var` in the config;
- has a binding or `var` added by hand: live, not in the config, and not in the
  last version this repo uploaded, nor in a serving version of this repo (the
  error names it: add it to the config, or remove it in Cloudflare). Without such
  a version, anything the config does not declare counts.

A binding or `var` that the repo's last upload had and the config no longer
declares is dropped, and the log names it.

If a newer commit is on `main` by then, nothing is uploaded and the status says it
was superseded; once uploads start they all finish. Each new version must have
100% of traffic, keep every secret and match the schedules. On a failure the error
says which Workers are live and which are not. Nothing is rolled back: fix the
cause and re-run, or roll back by hand.

### A secret the latest version lacks

An upload inherits from the latest version, so it would drop a secret that only a
serving version has. An admin picks one:

```sh
# Keep it: put it back on a new latest version. Wrangler asks for the value.
pnpm exec wrangler versions secret put <NAME> --name <worker>

# Lose it: serve the latest version, which lacks it.
pnpm exec wrangler versions deploy <latest-version-id>@100 --name <worker>
```

Then re-run the deploy.

### Accepted: hand changes that are not noticed

The runner compares binding and `var` names and kinds only. A binding pointed at
another resource by hand, or a `var` given another value, is overwritten by the
config without a refusal from the runner.

### Wrangler's `--strict` refusal

The upload uses `--strict`, so Wrangler aborts instead of overriding changes made
outside it: a Worker last changed through the API, or dashboard settings that
the config would undo. To clear it, an admin checks what changed, puts anything
to keep into the config, and deploys once by hand from a checkout of `main`,
without `--strict` and with the repo's message (add `--env` for a several-Worker
config):

```sh
pnpm install --frozen-lockfile
pnpm exec wrangler deploy --message "Lascade-Co/<repo>@$(git rev-parse HEAD)"
```

All service deploys share one queue. Vinext deploys have their own, so one Worker
must not be deployed by both.
