# Shared service deployment

Deploys Workers that are not Vinext sites: APIs, MCP servers, scheduled jobs.
The repo's code never runs in the job that holds the Cloudflare token.

| Job | Runs | Credentials beyond the source token |
| --- | --- | --- |
| `plan` | checks the request, that the commit may be deployed, and the config | none |
| `source` | checks the commit out and seals it to `build`'s key; runs none of it | the CI App key, the repo age key |
| `build` | `pnpm install --frozen-lockfile`, `pnpm run check:deploy`, then `wrangler deploy --dry-run --outdir` with the repo's own Wrangler | none: no secret at all |
| `deploy` | installs the pinned Wrangler, checks the bundle, uploads it with `--no-bundle` (a Worker [with Workflows](#workers-with-workflows) in two steps), verifies | Cloudflare (upload step), Infisical (the step before) |
| `report` | commit status `service-deploy/production` | none |

Only `main` deploys to production. There is no `dev` branch. Pull requests can be
shown on one [shared staging Preview](#shared-staging-preview).

## The source hand-over

`build` runs the repo's code, so it holds no key that outlives the run. `source`
and `build` run side by side:

1. `build` makes an age key pair and uploads the public half.
2. `source` waits for it, encrypts the checkout to it and uploads that.
3. `build` waits, decrypts, deletes the private key, and only then runs anything
   of the repo's. Code that found the key anyway would open its own source only.

A wait allows the other job 30 minutes to get a runner and then 10 to deliver, and
ends half a minute after it has finished without delivering. A lost connection or
a server error is asked again. **After a failed `build`, use "Re-run all jobs"**: "Re-run failed
jobs" leaves `source` out, and `build` says so. After a failed `deploy` either
works, within the day the bundle is kept.

Only jobs of a run can add artifacts to it. Code from an earlier attempt of the
same run could plant a key for a later one; it would get that run's source, which
it already had, and the real upload would then fail.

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
- The Worker already exists: an admin creates it. The deploy token has the role Workers
  Admin for the whole account, which deleting a Preview needs, so no Worker is added to it.

A request names only the repo and the commit, plus `project_slug`. Call it with
[`triggers/service-deploy.yml`](../triggers/service-deploy.yml).

## Workers with Workflows

`wrangler deploy` registers each Workflow through the Workflows API, and even
checks each one there before uploading. The deploy token was refused there with
`10105 not_entitled` while it was Editor on named Workers. Whether Workers Admin for
the whole account may call that API is untested, so the runner avoids it: a Worker
whose config has `workflows` is deployed without it:

1. The upload config names no `workflows`. Each entry is written as an
   `unsafe.bindings` entry of type `workflow`, which Wrangler sends unchanged.
   Only the runner writes `unsafe`; a repo's config may not.
2. `wrangler versions upload --strict` uploads a version that serves nobody.
3. The runner reads it back. Its Workflow bindings must equal those of the
   serving version (without any taken out of the config), it must have every
   secret, and nothing may have changed on the Worker meanwhile.
4. `wrangler versions deploy <id>@100` puts it live, and only then sets
   `observability` (off when the config leaves it out, as `wrangler deploy`
   does).
5. The runner switches off `workers.dev` and preview addresses if they were
   turned on, sets the schedules if they differ from `triggers.crons`, and
   verifies as for any Worker.

A Workflow job already running survives the deploy, but its remaining steps may run
the new code: a job asleep across one did, another did not. Finished steps keep
their results. So a new version must cope with half-done jobs: keep step names and
what steps return compatible. A job started later runs the new code.

If anything fails before the new version goes live, the old version
keeps serving. After that the new one serves, even if the rest fails: a failure
in the second half of step 4 leaves the `observability` setting as it was, and
one in step 4 or 5 can leave the schedules as they were. The run then says
`Live but failed checks`; re-run it.

The deploy token is enough for this: tried with two real deploys in a row, each
changing the schedule.

### A new Workflow: once, by hand

The runner registers nothing. Every entry must already be bound on the serving
version, with the same `binding`, `name` and `class_name`. A new, renamed or
re-classed Workflow, a `script_name` of another Worker, a changed `limits`,
`concurrency`, `schedules`, `default_retention` or `jurisdiction`, and a pending
Durable Object migration are refused before the upload. For these, an admin whose
login may edit Workflows deploys once from a checkout of `main`:

```sh
pnpm install --frozen-lockfile
pnpm exec wrangler deploy --message "Lascade-Co/<repo>@$(git rev-parse HEAD)"
```

Add `--env <env>` for a several-Worker config. For a folder, add
`--config <folder>/wrangler.jsonc` and end the message with ` folder=<folder>`.
The error names the exact command. Then re-run the deploy.

The settings are compared with `wrangler.jsonc` at the serving commit. When there
is none to compare with (a hand deploy with another message), any such setting is
refused, and one that was removed goes unnoticed.

### What is different for such a Worker

- `queues.consumers` are refused: this way of deploying sets no consumers.
- Going live has no `--strict` of its own. The upload's has: a dashboard change
  or a change through the API stops it. Wrangler compares a dashboard change
  with a config that names no Workflows, so it should refuse after any dashboard
  edit, a secret's included, until an admin deploys by hand (seen against a
  stand-in for the API, not on Cloudflare).
- `--strict` no longer notices a Workflow that another Worker has since taken
  over by name: that check is the Workflows API's.
- A Workflow deleted in Cloudflare is not noticed while the binding is there.

## Which repo owns a Worker

Every upload carries the message `<repo>@<sha>`. Before uploading, the runner
looks for it on each Worker: on the latest and every active version, and walking
back through up to 100 versions past those that name no repo (a secret change or
a dashboard edit makes such a version):

- A message naming another repo stops the deploy. Vinext deploys count too. The
  repo is read without case, and the commit may be 7 to 40 characters.
- With no repo named (the first deploy from here), a root deploy's Worker must
  have the repo's name, or the actions variable `SERVICE_ADOPT` (production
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

## Workers in subfolders

A repo can keep more Workers in folders beside its main one. Each is asked for by
name, deploys only when it has changed, and has its own commit status,
`service-deploy/production/<folder>`. Here a site asks for `example-helper` once
its own deploy reports success:

```yaml
name: Deploy helpers
on:
  status:
  workflow_dispatch:
permissions:
  contents: read
jobs:
  example-helper:
    if: github.event_name == 'workflow_dispatch' || (github.event.context == 'vinext/production' && github.event.state == 'success')
    uses: Lascade-Co/actions/.github/workflows/service-deploy-trigger.yml@main
    with:
      folder: example-helper
      watch: shared
    secrets:
      central_dispatch_token: ${{ secrets.CENTRAL_DISPATCH_TOKEN }}
```

- `folder` and `watch` are relative paths without dot folders; `watch` takes one
  per line. A watched path must exist.
- `wrangler.jsonc` is the folder's. `package.json`, the lockfile, `check:deploy`
  and Wrangler are the repo's. `main` is relative to the folder, and imports may
  reach the rest of the repo.
- A config with a top-level `main` and `env.production` deploys `env.production`
  only; its `name` is the Worker. The top level is for local work, and only its
  inheritable settings and `main` carry over.
- `assets` are refused with a folder. `project_slug` needs `secrets.required` (see
  [below](#secrets-and-schedules)).
- A `status` event from this runner (`service-deploy/...`) never starts a
  request, so a caller cannot loop on its own result. Still filter on the context
  you wait for.
- The upload message is `<repo>@<sha> folder=<folder>`. A Worker last deployed
  from the root or another folder is refused, so a wrong `name` cannot replace
  another Worker of the repo. To move one, an admin adds it to `SERVICE_ADOPT`.
  A by-hand deploy must pass the same message.
- A request for a commit that `main` has left ends as superseded before any of
  it is read or built: the newer commit is asked for on its own.
- `watch` is for what the build depends on but the runner cannot see: an `.npmrc`,
  a `tsconfig.json` that another extends, files beside shared code, or the source
  of a generated file that git ignores: a change to it outside the folder would
  otherwise end as "Unchanged".

### When a folder is skipped

The run ends as `Unchanged since <commit>; not deployed` and does not touch the
Worker only when all of this holds:

- the serving version, or one before it past secret changes only, names a commit
  of this repo and folder;
- that commit's last status for the folder says it was deployed, or unchanged
  (a superseded run's success does not count);
- the schedules match the config;
- `main` is ahead of that commit, GitHub lists fewer than 300 changed files, and
  none is in `folder`, `watch`, a file the build bundled, or the root's
  `package.json`, `pnpm-lock.yaml`, `pnpm-workspace.yaml` or `tsconfig.json`.

Anything else, a failed request included, deploys. So does asking again for the
commit that is live: the run has marked it pending. Folder deploys take turns with
all other service deploys; none is cancelled. The build and `check:deploy` run
even when the Worker is then skipped.

## Shared staging Preview

`staging: true` shows pull requests on one Worker Preview named `staging`, at
`staging.<production address>`. It shows one pull request at a time.

A service with a [staging Worker](#the-staging-worker) uses that instead.

```yaml
on:
  push:
    branches: [main]
  pull_request:
    branches: [main]
    types: [opened, synchronize, reopened, ready_for_review, closed]
permissions:
  contents: read
jobs:
  deploy:
    uses: Lascade-Co/actions/.github/workflows/service-deploy-trigger.yml@main
    with:
      staging: true
      project_slug: your-infisical-project-slug
    secrets:
      central_dispatch_token: ${{ secrets.CENTRAL_DISPATCH_TOKEN }}
```

**Setup.** One Worker with a top-level `main` and no `env`, with a `previews`
block on `main`. Turn Preview on for its custom domain (`previews_enabled`); the
runner refuses `routes`, so this is set on the domain itself. `preview_urls`
stays `false`: it is only for `workers.dev`.

**What a pull request gets.** Open, not a draft, from this repo into `main`, at
its current head: asked of GitHub, whatever the request says. Its Preview has the
bindings and `vars` of its `previews` block and the `secrets.required` values from
Infisical `staging`. Nothing of production's: a `previews` binding that reaches a
resource production is bound to (as `main` declares it, or as it is live) is
refused, and a run that changes production's version, secrets or schedules fails.

Every `previews` binding of the pull request must also be in `previews` on
`main`, field for field (ids without regard to case). A new or changed staging
binding is merged before any pull request can use it. `vars` may differ.
`main`'s config says which Worker it is.

The Wrangler that uploads a pull request is the one `main`'s `package.json`
pins (4.176.0 if it pins none this runner can use), never the pull request's.

**Who is shown.** The newest run wins; the Preview records it. An older run ends
as superseded, saying which pull request is shown. When the shown one closes, the
most recently updated open pull request takes its place, or the Preview is
deleted. Closing any other changes nothing. A Preview that does not say what it
shows is left alone: delete it by hand.

**Workflows.** A Preview does not get Workflows of its own: a binding in
`previews.workflows` reaches an existing one, which runs the code of the Worker
that registered it, not the pull request's. It may not name one of production's.
`wrangler preview` does not call the Workflows API; whether the deploy token may
create a Preview with such a binding is not run yet.

**What this does not protect.** A pull request's code runs with real staging
values: it can list any value of the project `main` names in `secrets.required`,
and use every staging binding `main` grants. Everyone who can open one from a
branch of the repo already holds the dispatch secret.

## The staging Worker

A service can have a second Worker, `<worker>-staging`, on its own custom domain
`staging.<domain>`, where `<domain>` is the service's address without `www.`. It is
made outside this repository, with a placeholder on it, as for
[sites](vinext-deployment.md#the-staging-worker). With `staging: true`, in the root or
in a `folder`, pull requests then go there:

| Address | Shows |
| --- | --- |
| `pr-<N>.staging.<domain>` | pull request `N`, a Preview of the staging Worker |
| `staging.<domain>` | the newest pull request: the staging Worker's own deploy |

The commit gets two statuses: `service-deploy/preview` links the first address,
`service-deploy/staging` the second, or says which pull request is shown there.

- **What still holds:** who may be shown, what `main` must grant, the secrets from
  `secrets.required`, main's Wrangler, and that nothing of production's is reached.
- **What a pull request may use** is `previews` alone, at both levels of the config; a
  VPC service keeps its id. `limits`, `placement` and `observability` count only if they
  are in `previews`. `previews` may not name a Workflow, whose name the account shares,
  or a Durable Object class of the service's own or on the live Worker. While the
  address is still on the live Worker, the rules there hold instead.
- **Closing.** Its own Preview is deleted. If staging shows it, the most recently
  updated open pull request takes its place, or the placeholder comes back and the
  staging secrets are deleted. Closing another one changes nothing, also while a draft
  is shown.
- **The live Worker** is only read. A change of its version, secrets or schedules during
  the run fails it.
- **Without one.** The [shared staging Preview](#shared-staging-preview) is used as
  before, and the log says so, when Cloudflare answers 400, 401, 403 or 404, when the
  Worker of that name is another repo's, or while `staging.<domain>` is not on it yet.
  Another answer stops the run.
- **Whether the address is there** is asked until the staging Worker has shown a pull
  request once: a Preview `pr-<N>` with only the placeholder is made, and its address
  read. From then on no pull request goes to the live Worker again.
- **A key of its own.** `infra` can give the staging Worker a key for the staging sites
  that let it in. It works [as for sites](vinext-deployment.md#a-key-of-its-own), the
  entry in front of the built one included. A service without one gets no such entry and
  no token. The placeholder keeps the key.
- **When something fails on a close,** both Workers are tried before the error is
  reported. Running the job again finishes what is left.

**Switching over.** The Preview `staging` on the live Worker keeps serving until its
address moves to the staging Worker. It is deleted when the pull request it shows
closes. If it is still there later:
`wrangler preview delete --name staging --worker-name <worker>`.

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
- A `workflows` entry with any other key than `binding`, `name`, `class_name`,
  `script_name`, `remote` and the settings [above](#a-new-workflow-once-by-hand),
  or without `class_name`; and `queues.consumers` beside `workflows`.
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

With `folder` or `staging`, the `project_slug` must be written as
`project_slug: <name>` in a workflow file on `main`; a request cannot name another
project. A close request is checked only when another pull request takes the closed
one's place. The config must list `secrets.required`, and only
those names are taken from Infisical; the log says how many others there were. A
service with a `project_slug` is never skipped as unchanged, since a secret can
change without any commit.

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

### A version left behind

A failed run of a [Worker with Workflows](#workers-with-workflows) can leave an
uploaded version that serves nobody. It is then the latest version, and
`wrangler secret put` is refused while the latest version is not the serving one.
Re-run the deploy first, or use `wrangler versions secret put`.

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

The upload uses `--strict` (`deploy` and `versions upload` alike), so Wrangler aborts instead of overriding changes made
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
