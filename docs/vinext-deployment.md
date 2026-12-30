# Shared Vinext Workers deployment

The public runner contains deployment logic only. Each source repository owns its
`wrangler.jsonc`, `package.json`, and caller workflow. The caller may supply an
Infisical project slug when the app needs environment values, or omit it for an
app that needs no Infisical values. Production can keep secrets already set
on the Worker.
No project registry or deployment manifest is stored here.

| Source branch | Wrangler environment | Infisical environment | Runner action |
| --- | --- | --- | --- |
| `dev` with source `previews` block | `staging` build plus native Preview `stg` | `staging` | Deploy a Worker Preview with staging secrets |
| `dev` without source `previews` block | `staging` | `staging` | Upload a version with preview alias `dev` |
| `main` | `production` | `prod` | Deploy the active production version |

A site with a [staging Worker](#the-staging-worker) gets its Previews there.

A main-only project omits `staging` in `wrangler.jsonc` and triggers only on
`main`. The branch selects the environment; the dispatch cannot override it.

## Source repository contract

- The repository belongs to `Lascade-Co`, has root `package.json` and
  `wrangler.jsonc`, and keeps `wrangler.jsonc` in the strict JSON subset of
  JSONC. Both files are fetched through the GitHub API at the exact dispatched
  commit. The runner checks that this commit remains the branch head.
- `package.json` pins `packageManager` and an exact `wrangler` version. It has
  `check:deploy` and `build:vinext` scripts. The build emits `dist/server/wrangler.json`
  and `dist/client`. The runner uses Node 24 and frozen dependency installs.
- `wrangler.jsonc` declares the account, Worker, and each deployed environment.
  It is the sole source of the deployment destination. Environments must
  target the same account and Worker. Declare resource
  bindings inside each environment because Cloudflare does not inherit them.
  The generated config is compared against this source configuration, then
  sanitized to a deployment-only bundle; executable hooks and routes are
  discarded. The build reports omitted `triggers` and `upload_source_maps`
  from source and nonempty generated `triggers` once per key.
  Production also reports each plain text or JSON variable on the
  active production versions that the new configuration omits from `vars`.
  These notices include names only.
- For native Worker Previews, add a top-level `previews` block and pin Wrangler
  4.135.0 or later. The top level contains production bindings; `previews`
  contains staging bindings. Retain `env.staging` and `env.production` for the
  Vinext build, with matching bindings. The runner validates both source and
  generated configuration and uses the stable Preview name `stg` for `dev`.
  Without a `previews` block, the existing version-alias path is unchanged.
- Native Preview projects with a project slug derive runtime secret names from the selected
  Infisical environment. The runner writes those names into top-level
  `secrets.required` in the sanitized bundle. Production deploy and Preview
  deployment both pass a temporary `--secrets-file` to the pinned Wrangler,
  so the secrets are included with the deployment. Preview deployment uses
  `--ignore-base-config` so dashboard Base settings cannot add bindings or secrets.
  Native projects must not declare plaintext `vars` at the top level, in
  `previews`, or in either Vinext environment. The runner rejects generated
  plaintext `vars` and checks the deployed Preview's unique tag, secret names,
  and types through Cloudflare's API. Wrangler's asset progress shares stdout
  with `preview --json`, so stdout is not used for verification.
- The source workflow calls
  `Lascade-Co/actions/.github/workflows/vinext-deploy-trigger.yml@main`. The
  `project_slug` input is optional. It passes `CENTRAL_DISPATCH_TOKEN` as the
  reusable workflow secret.

## What pull requests and `dev` may take

A pull request's Preview, and `dev`, run code that is not on `main` with real staging
values. So they get only what `main` already has, whatever branch a pull request
targets:

- `name` and `account_id` must be those in `wrangler.jsonc` on `main`. Closing a pull
  request follows the same rule.
- Every binding in the `previews` block must be in `previews` on `main`, field for
  field. A `dev` without that block is held to `env.staging` on `main` instead.
  Fewer bindings, another order, and settings that bind nothing (`cache`,
  `observability`) are fine.
- The `project_slug` must be written as `project_slug: <name>` in a workflow file on
  `main`. For production, the request must match main's workflow. If the file
  calling the Vinext trigger names a project, supply its `project_slug`.

Otherwise the run fails before the build, a pull request's `vinext/preview` status is
red and the sealed log says what to merge.

- **A new or changed binding:** merge it on its own first. That pull request gets no
  Preview and its `vinext/preview` is red; review and merge it all the same. Then
  update the branch that uses it from `main`.
- **A site's first `previews` block:** merge it in a pull request without
  `pr_previews: true`, which then asks for no Preview. Add `pr_previews: true` in the
  next one; that one gets its Preview.
- **A new `project_slug`:** the same, merge the line first.
- **A site moving here**, whose `main` has no deploy workflow yet: first merge
  `wrangler.jsonc` and a `deploy.yml` with only the `pull_request` trigger. It
  names the project and deploys nothing. The pull request that moves the site adds
  `push`. Until then other pull requests ask for a Preview too, and fail.

Whoever merges a new binding reviews what it reaches.

## VPC Services

Existing private services can be declared with Wrangler `vpc_services` bindings.
The source owns each binding name and `service_id`; generated configuration must
match them exactly. For a staging-only native Preview binding, declare it under
`previews.vpc_services` and `env.staging.vpc_services`, and omit it from the top
level and `env.production`. Sanitization keeps the staging binding under
`previews` on both deployment targets and does not add it to production.
VPC Service binding names cannot also be Infisical runtime secret names. The
runner does not create services or change their network connectivity.

## Staging sites behind the login

Our staging sites (`https://staging-*.lascade.com`) sit behind a Cloudflare
Access login. The runner lets native Previews (`stg` and `pr-<N>`) and staging
Workers reach them from server-side code, with no change in the app:

- The deploy step adds one central Access service token as the runtime secrets
  `STAGING_ACCESS_CLIENT_ID` and `STAGING_ACCESS_CLIENT_SECRET`. A project must
  not use either name itself.
- It puts a small entry in front of the built one. That entry replaces global
  `fetch` before the app loads, so requests to those hosts carry the token.
  Other hosts get the request unchanged, and a redirect away from staging does
  not take the token with it. After a redirect, `response.redirected` is `false`.
- Production deploys and the legacy `dev` alias are never wrapped and never get
  the token. Neither do calls made by the browser, or through a service or VPC
  binding.

The token lives in Infisical, which syncs it to this repository's Actions
secrets. To change it, update Infisical, then redeploy the open Previews: each
one keeps the value it was deployed with. Renewing the token's expiry in
Cloudflare keeps the same secret and needs no redeploy. With only one of the two
secrets set, native Previews fail.

To turn this off, remove both secrets and redeploy the open Previews. They deploy
unwrapped and the log says so. Wrangler keeps a Preview's earlier secrets, so the
old value stays bound, unused, until that Preview is deleted: revoke the token in
Cloudflare as well. Don't revert the runner code while such Previews exist; the
older check would refuse them.

The staging site must also accept the token, which is set where its access rules
are kept. A login page in place of an API response means it doesn't.

A staging Worker with [a key of its own](#a-key-of-its-own) uses that key instead.

## The staging Worker

A site can have a second Worker, `<worker>-staging`, on its own custom domain
`staging.<domain>`, where `<domain>` is the site's address without `www.`. It is made
outside this repository, with a placeholder on it. The runner uses it as soon as the
deploy token can reach it: no input, and no change in the site.

| Address | Shows |
| --- | --- |
| `pr-<N>.staging.<domain>` | pull request `N`, a Preview of the staging Worker |
| `staging.<domain>` | the newest pull request into `main`, or `main` when none is open: the staging Worker's own deploy |
| `stg.staging.<domain>` | `dev`, if the site still has it |

Each run asks Cloudflare for the staging Worker; a 429, a 5xx or a lost connection is
asked again twice.

| Answer | Pull request, `dev`, refresh | Production deploy of `main` |
| --- | --- | --- |
| A Worker that serves a version | uses it | also checks that it is this site's, then turns the live Worker's own addresses off |
| 400, 401, 403 or 404 | not switched: the path under [Shared staging Preview](#shared-staging-preview) | deploys as `wrangler.jsonc` says |
| Anything else | stops | deploys as `wrangler.jsonc` says, after at most 12 seconds |

The log says which path was taken. If `wrangler.jsonc` on `main` has `workers_dev` and
`preview_urls` both `false`, a refusal stops a pull request, `dev` or an opted-in
refresh instead. Usually the Worker does not exist: its `infra` file has no `hostname`, or
`infra` has not applied it yet. Otherwise the deploy token lost its role Workers Admin.

- **A failed refresh** is reported on `main` as `vinext/shared-staging`, unless it could
  not even learn whether the site has staging: then only its own run is red.
- **Which pull request is shown** follows the table there, and the newest run wins. It
  is read from the staging Worker's active version. A pull request gets this only if
  its caller has `pr_previews: true`. `staging: true` is accepted and does nothing.
- **`main` on staging.** Every site asks for a refresh when `main` moves or a pull
  request into it closes unmerged. The run ends before its build if the site has no
  staging Worker, no `previews` block on `main`, or D1 `migrations_dir` in that block.
- **What it may use.** The staging Worker gets the values and bindings of `previews`
  and nothing else from `wrangler.jsonc`, at the top level and under `previews`. For
  logs, put `observability` in `previews`. A binding to the site's own Worker becomes
  one to the staging Worker.
- **What never runs there:** schedules, queue consumers, routes and tail consumers are
  left out, and a staging Worker that has a schedule or consumes a queue is refused.
  Without access to queues the log says that they were not looked at. `previews` may
  not name a Workflow or a Durable Object class of the site's own.
- **Secrets** are the Infisical `staging` values and the staging access token. One that
  is no longer sent is deleted from the staging Worker before the next deploy, and a
  Preview that holds one is made again. The Worker's [own key](#a-key-of-its-own) stays.
- **The live Worker** is written only by `main`'s own deploy. The other runs compare its
  active deployment before and after, and fail on a change. `main`'s deploy sets
  `workers_dev` and `preview_urls` to `false`, whatever `wrangler.jsonc` says. The
  `dev` alias of a site without a `previews` block has no address from then on.
- **A Worker of that name that is not this site's** is refused: its versions name
  another repo, or name none and have bindings.

The addresses open only on a device with our WARP. A new address may need some minutes
for its certificate; the pull request comment says so, and the run does not wait.

**Switching over.** Open pull requests move with their next run. Previews from before
stay on the live Worker, without a `workers.dev` address once `main` has deployed. Closing a pull
request deletes its `pr-<N>` on both Workers. Delete the others by hand:

```sh
wrangler preview delete --name staging --worker-name <worker>
wrangler preview delete --name stg --worker-name <worker>
```

**Going back.** Without the staging Worker, or without the token's access to it, the
next runs take the earlier path again. That path needs `preview_urls: true` in
`wrangler.jsonc` and one deploy of `main`, which switches the addresses on again.

### A key of its own

`infra` can give a staging Worker its own Access service token, for the staging sites
that let this Worker in. It is three secrets, which the runner knows only by name:

| Secret | Value |
| --- | --- |
| `STAGING_KEY_ID`, `STAGING_KEY_SECRET` | the token |
| `STAGING_KEY_HOSTS` | a JSON array of exact, lower-case host names, without port, scheme, path or wildcard |

`infra` writes each one to the Worker and to its Preview base settings
(`previews_base_config`). When all three are in both places:

- **`staging.<domain>`** keeps them on every deploy.
- **Previews** get them from the base settings. Cloudflare copies those only into a new
  Preview, so each run deletes the Preview and makes it again: its address is down until
  Cloudflare serves the new one, and a changed host list reaches it with its next run.
  The base settings may hold nothing else.
- **The shared token** is not sent, and is removed where it still is.
- **In the app,** global `fetch` sends the key to `https` addresses in the list and
  nowhere else, `staging-*` names included. Each redirect is judged by itself. If the
  list is empty or broken, no key is sent and the Worker's log says so.

With only some of them there, pull requests, `dev` and refreshes stop before they deploy
anything: let `infra` run, then run them again. Production never looks at the key. A
project may not use the three names itself. The deploy token needs the role Workers Admin
for the whole account: it reads the base settings and deletes Previews.

## Shared staging Preview

For a site without a staging Worker. `staging: true` gives a site one stable staging address,
`staging.<production address>`, for links that must keep working, such as those
in emails. It is the same input as for
[services](service-deployment.md#shared-staging-preview): one Worker Preview named
`staging` that shows one pull request at a time. It is off by default, and a site
without it is deployed as before.

```yaml
on:
  push:
    branches: [main]
  pull_request:
    types: [opened, synchronize, reopened, ready_for_review, closed]
  workflow_dispatch:
    inputs:
      pr:
        description: Pull request number
        required: false
permissions:
  contents: read
jobs:
  deploy:
    uses: Lascade-Co/actions/.github/workflows/vinext-deploy-trigger.yml@main
    with:
      staging: true
      project_slug: your-infisical-project-slug
    secrets:
      central_dispatch_token: ${{ secrets.CENTRAL_DISPATCH_TOKEN }}
```

It turns `pr_previews` on too: a pull request gets its own `pr-<N>` as always,
and the same bundle then goes to `staging`. The pull request comment names the
staging address, or says why staging was not updated.

**What it shows**

| Event | `staging` shows |
| --- | --- |
| A pull request into `main` is opened or pushed to | that pull request; the newest run wins |
| The shown one closes, becomes a draft or changes its base | the most recently updated other open pull request whose own Preview deployed, or else `main` |
| `main` moves while an open pull request is shown | no change |
| `main` moves and none is shown | the new `main` |

A draft or a new base is noticed at the next close or push to `main`. Unlike a
service's, the Preview is never deleted because nothing is open. `main` is built
again for it with staging values and the `previews` bindings, never the production
bundle, whose `NEXT_PUBLIC_*` values are production's.

**What it costs.** One more upload per pull request run. One more build and run
for each push to `main`, and for each pull request into `main` closed unmerged.
That build also runs when it turns out that staging keeps what it shows.

**Setup.** The site needs a `previews` block and no D1 `migrations_dir` in it, as
for `pr_previews`. Before merging `staging: true`, turn Preview on for the custom domain
(`previews_enabled`): in Cloudflare, Workers & Pages, the Worker, its **Domains**
tab. Unlike for a service, `preview_urls` stays `true`.

A site on the shared web base needs web base release 2 first. Its checks allow only
known edits to `deploy.yml`, and `staging: true` is one of them from that release on.

Previews on a custom domain differ from those on `workers.dev`:

- They are public unless Cloudflare Access covers them, and Cloudflare adds no
  `X-Robots-Tag: noindex` to them. Keep them behind the login.
- `staging.www.example.com` is under `www.example.com`, so the browser sends it every
  cookie that production sets with a `Domain` of that name or a parent. A cookie
  staging sets with such a `Domain` reaches production too. Set session cookies
  without `Domain`.

`main` switches it on: until the workflow file there calls this trigger with
`staging: true`, a pull request that adds the line gets only its own Preview.

**When something fails.** A pull request's own Preview and its `vinext/preview`
status stand even if the staging part fails; the comment says so and the run ends
as failed. The other updates report `vinext/shared-staging` on the head of `main`,
and on the pull request's commit if they chose one. If one fails, staging keeps
what it showed, a closed pull request included: run the workflow by hand on
`main`. It also fails when the chosen pull request is pushed to, closed, made a
draft or given another base before the upload. A Preview named `staging` that does
not say what it shows is left alone: delete it by hand. One that holds a secret
Infisical no longer has is deleted and made again in the same run.

Production cannot change here: these runs only call
`wrangler preview --name staging`, and fail if the active production deployment
differs afterwards.

**Turning it off.** Remove the input, delete the Preview (`wrangler preview delete
--name staging --worker-name <worker>`), then turn Preview off for the domain.

## Workers Cache and rate limits

Source-owned `cache` and Worker-entrypoint `exports` configuration is retained
as deployment behavior, separate from resource bindings. Pin Wrangler 4.107.0
or later to use it. The runner accepts `cache.enabled` and optional boolean
`cross_version_cache`; each export accepts only `type: "worker"` and optional
`cache: { "enabled": true | false }`. Durable Object lifecycle and Workflow
exports are outside this deployment contract. Generated behavior must match
the selected source environment exactly; empty generated `exports: {}` is
accepted when the source declares no exports.

Cache and exports inherit into Wrangler environments. Native Preview projects
keep shared entrypoint exports and production cache settings at the top level,
with matching effective `env.production` settings. Stage builds retain those
shared exports; configure the Preview's global cache under `previews.cache` and
match it in `env.staging.cache`. Do not add `previews.exports`. Sanitization
restores the production base and preserves Preview cache separately on both
validation passes. Cloudflare isolates each Preview's cache from production.
See [Workers Cache configuration](https://developers.cloudflare.com/workers/cache/configuration/).

`ratelimits` preserve exact source names, namespace IDs, and `simple` policies.
Their `name` fields cannot collide with Infisical runtime secrets. Put native
production rate bindings at the top level and Preview bindings under `previews`
and `env.staging`; use separate namespace IDs for independent counters.

## Static companion Worker

A source can ask the production release to publish a second, assets-only Worker
for static files. Nothing about the project, framework or file types is built
into the runner, and no registry exists here. The opt-in is solely the trusted
source `wrangler.jsonc`:

```jsonc
{ "env": { "static": { "name": "any-valid-worker-name" } } }
```

- `env.static` must be an object with exactly `name`: any valid Worker name
  different from the application's. No other key is allowed. The companion uses
  the application's account. The Vinext build never selects this environment.
- Only `main` (production) deploys it. `dev`, Previews and repositories without
  `env.static` make no companion call.
- The source build must emit the fixed generic directory `dist/static-worker`,
  which becomes `static-worker/` beside `client/` and `server/` in the bundle.
  Once enabled the directory is required and must hold at least one nonempty
  real asset (a lone `_headers`, `_redirects` or `.assetsignore`, or empty
  files, do not count). `_headers` is optional. Both `build` and `deploy` check
  this, and nothing is uploaded if it fails.
- The runner writes a temporary Wrangler config in an empty temp directory
  outside the bundle (so the application's config is never discovered): the
  companion name, validated account, fixed `compatibility_date`, `assets`
  pointing at `static-worker/`, `workers_dev: false`, `preview_urls: false`.
  It has no script, routes, bindings, secrets or Workers Cache. The directory is
  removed afterwards, and the child environment drops `CLOUDFLARE_ENV` and
  `WRANGLER_CI_*`.
- Order: validate the bundle, check freshness, deploy the companion, check
  freshness again, then deploy the application. A companion failure or a
  supersession after its upload prevents the app deploy. The companion upload
  runs under the application's account/Worker lock. Serialization is keyed only
  by the application Worker, so each application/companion Worker pair must be
  unique in the account: never share a companion name between applications,
  or reuse another application's name.
- A later app failure can leave the companion already updated; the companion
  must keep serving assets that the still-active app version references.

Rollout order: land the web staging change (which emits `dist/static-worker`),
then this runner gate, then add `env.static` and run a production release before
any route is activated on the companion.

## D1 migrations

D1 migrations are explicit and source-owned. A target opts in by setting
`migrations_dir` on its `d1_databases` entry. The directory must remain beneath
the application working directory and contain only 1-100 nonempty, top-level
`.sql` files, with each file at most 1 MiB and the full set at most 10 MiB.
Symlinks, nested directories, non-SQL files, duplicate bindings, and duplicate
database identities are rejected. A D1 binding without `migrations_dir` is left
untouched.

Production checks the bundle, companion assets when enabled, and the latest
and active Worker versions before applying SQL. It checks the source commit
again after migrations and after a companion upload.

The build runner copies those files into a reserved artifact directory and
records their SHA-256 hashes. The deploy runner validates the files again and
uses the project's pinned Wrangler to run `d1 migrations apply --remote` for
each configured target database, in stable binding order, before uploading the
Worker. Wrangler's configured migration ledger (the `d1_migrations` table by
default) provides idempotency and Cloudflare captures its normal migration
backup. The deploy runner then rechecks that the source commit is still current
before upload. Migration files must therefore be backward-compatible with the
currently deployed Worker: a migration can finish before a later upload fails
or becomes superseded.

Wrangler and application frameworks may use separate migration ledgers. Each
SQL migration is responsible for updating any framework-specific ledger in the
same file. Never edit, rename, or reorder an applied SQL migration; add a new
forward migration. A migrated D1 database must be exclusive to one centrally
deployed Worker because serialization is keyed by account and Worker, not by
database identity.

The CI GitHub App needs read access to the source repository and any private
submodules. The build checkout token is read-only and scoped to the source repo plus
the submodules declared at the dispatched commit. It remains during the job for recursive
submodule cleanup. Source maintainers control the Worker target in
`wrangler.jsonc` and the Infisical project slug in the caller workflow. The
central Cloudflare token must be scoped to the Workers and accounts these
maintainers may deploy; the runner does not authorize the destination through
Infisical. Scope the Infisical machine identity to the intended projects.

## Infisical contract

Omit `project_slug` (or pass an empty string) for an app without Infisical
values. The runner skips Infisical authentication and network access and exports
empty build/runtime JSON snapshots. It still validates the source Worker,
account, bindings, exact commit, and deployment state. Both configuration lists
must remain empty.

Without a slug, list existing production Worker secret names in
`env.production.secrets.required`, with or without a `previews` block. Set them
on the Worker before deploying. The runner checks the latest version for these
text secrets, refuses unlisted secrets on the latest or active versions, and
checks the uploaded version again. Wrangler receives the names in top-level
`secrets.required` and an empty secrets file.

Production names stay out of Preview and staging configurations. Without a slug,
a nonempty `env.staging.secrets.required` stops staging preparation and lists the
missing names. Supply separate staging values through Infisical when needed.
When production keeps secrets on the Worker, `dev` needs a `previews` block.

With a nonempty slug, Infisical alone determines the application secret names
and values for the selected environment.

When a slug is supplied, the runner reads the caller's project, environment
`staging` or `prod`, path
`/`. It classifies the values as follows:

- App build variables prefixed `NEXT_PUBLIC_`. These are passed to the build
  and embedded into browser assets. Blank or whitespace-only values are ignored.
- Every other value becomes a Worker runtime secret automatically, including
  `VINEXT_*` keys and values imported into this Infisical environment. Runtime
  values that are blank or whitespace-only are ignored. Invalid or system-reserved variable names fail
  preparation to prevent runner environment shadowing. Runtime names also may
  not collide with Worker resource or asset binding names.

The runner reads `.gitmodules` from the exact source commit. Submodules must
use same-organization GitHub URLs and have pinned gitlinks. The checkout token
is scoped to the source repo plus the listed submodule repositories. Nested
private submodules need separate support before they can be checked out.

No build-variable or runtime-secret name lists are required. Local
`.env*` and `.dev.vars*` files in the repository root are removed from the
fresh CI checkout before building. Environment files are excluded from the
deployment artifact. If nonempty Infisical key names change between preparation and
build or deploy, the run fails so a new run can capture the complete set.

The legacy alias path requires an initial active Worker deployment before the
shared runner can update it. Native Previews can be created before the first
production deployment. The runner checks that a native Preview does not change
an existing production deployment. The runner does not
create KV or R2 resources; source `wrangler.jsonc` must refer to existing
resources. Vinext's optional `VINEXT_KV_CACHE` binding is unnecessary when its
default in-memory cache is acceptable. App-data KV or R2 bindings remain valid.

The public run title and summary show the source repository and target
environment. The runner masks private Infisical values during plan resolution
and masks all exported values before build or deploy commands run. Metadata
keys, account/Worker identifiers, and secret names are not credentials.
API errors exclude response bodies, and temporary secret JSON is deleted.

The central run reports `vinext/staging` or `vinext/production` on the source
commit. The caller job only confirms dispatch. A successful central run means
Cloudflare accepted the upload and the runner verified the resulting version
and deployment state. For native Previews it checks Wrangler's deployment ID,
Preview URL, and an unchanged active production deployment. It does not report
application health. Domain changes
and authenticated UI checks are separate rollout steps.

## Pull request checks

`.github/workflows/web-checks.yml` is a reusable workflow for a web repo's pull
requests. It checks out the repo with its full history, installs with a frozen
lockfile (pnpm version from `packageManager`, Node 24), then:

- checks that the shared folder matches its release, with
  `scripts/shared-base/check.mjs` (see below), before installing. A template repo
  (a base repo) skips this check only: its `main` never holds a release commit;
- runs the `build:vinext` script of the repo's `package.json`;
- runs its `check:site` script, a crawl of the built site.

Three boolean inputs choose the scripts:

| Input | Default | Script |
| --- | --- | --- |
| `check_deploy` | `false` | `check:deploy`, before the build |
| `build` | `true` | `build:vinext` |
| `crawl` | `true` | `check:site`; runs only when `build` is on |

Services use the same workflow with the Vinext build and crawl off; see
[service-deployment.md](service-deployment.md#pull-request-checks).

The `folder` and `trailer` inputs default to `web-base` and `Web-Base-Version`;
a repo on another base passes its own. The checks are one job with a 15-minute
limit, plus a short `helper` job that is skipped unless the site names a helper
(below). A newer run for the same pull request cancels the older one. A repo, here
`example-app`, calls it from its own `.github/workflows/checks.yml`:

```yaml
name: Checks
on:
  pull_request:
permissions:
  contents: read
jobs:
  checks:
    uses: Lascade-Co/actions/.github/workflows/web-checks.yml@main
```

It does not:

- deploy or create a Preview;
- give the site's scripts secrets or read Infisical, so they must work without
  real values;
- fetch submodules, except the one helper described next;
- seal its output. Logs stay in the calling repo, so only private repos should
  call it.

### A helper submodule and placeholder settings

A site that keeps one private Lascade-Co helper repo as a submodule, here
`example-helper`, names it and passes a key that can read it. If its scripts
stop without some settings, it lists harmless stand-ins. A build often passes without
them, but `NEXT_PUBLIC_*` values are fixed at build time and the crawled site needs them:

```yaml
jobs:
  checks:
    uses: Lascade-Co/actions/.github/workflows/web-checks.yml@main
    with:
      helper: example-helper
      build_env: |
        NEXT_PUBLIC_APP_NAME=Example
        NEXT_PUBLIC_API_URL=https://api.example.com
    secrets:
      helper_key: ${{ secrets.HELPER_DEPLOY_KEY }}
```

The site needs web base release 2 or later: release 1 allows no inputs in a site's
`checks.yml`.

Each site has a key of its own, also when two sites use the same helper. An admin
makes an SSH key pair, adds the public half to the helper repo as a deploy key
**without** write access, and stores the private half as `HELPER_DEPLOY_KEY` in that
one site. The two halves are made together and deleted together. A deploy key opens
one repo only. Never use a token that reads more or can write, such as
`CENTRAL_DISPATCH_TOKEN` or the CI App's key.

A deploy key belongs to the login of the admin who made it. If that login's access is
revoked, all the keys it made disappear and the checks of those sites fail until an
admin makes new ones.

The `helper` job fetches the helper before the site's code runs anywhere:

- it stops unless the calling repo is private;
- it reads `.gitmodules` and the pinned commit from the commit being checked, with
  `scripts/shared-base/helper.mjs`;
- it refuses any repo but the named one, a second submodule, an odd path, a path
  that is not a pinned submodule, and a helper with submodules of its own;
- it runs no code from the site or the helper, and hands the files, without git
  data, to the `checks` job as an artifact kept for one day. After that, re-run all
  jobs, not only the failed ones.

The `checks` job never receives the key. If the helper cannot be fetched, the checks
fail.

Using `helper` opens the helper repo to the site's people:

- everyone who can read the site can download the helper's source, from the artifact,
  for a day after each run;
- everyone who can write to the site can take the key, because a branch can change
  `checks.yml`. With it they can read the whole helper repo, history included, until
  the key is deleted. That is why the key must open nothing but the helper;
- a pull request can pin any commit of the helper, also one that was never merged
  there. Look at a changed pin in review.

Pull requests from forks get no secrets, and Dependabot's get only
Dependabot secrets: without the key there, their checks fail.

`build_env` takes one `NAME=value` per line; blank lines and `#` comments are
skipped. They are set in the environment of `check:deploy`, `build:vinext` and
`check:site`. A Worker that `check:site` serves does not get them as runtime values.
Names the deploy runner reserves, such as `PATH` or `NODE_*`, are refused.
**Never put a real value there**: the values are in the repo and in the logs, and
the workflow cannot tell a real one from a stand-in. Use `example.com` addresses.
A site whose pages need a real database or secret cannot be crawled this way: set
`crawl: false`.

List each `NEXT_PUBLIC_` placeholder in `requiredEnv.build` of the site's
`site.config.ts` too. The checks pass on the stand-in, so only that list stops a
deploy whose real value is missing.

## Shared base releases

A base repo keeps the code its sites share in one folder, with a whole number in
`<folder>/VERSION`, starting at 1. Sites merge its `release` branch, which holds
only that folder, the first time with `--allow-unrelated-histories`. A site made
from the base as a template has the folder but not that history, so it does the
same merge once.

Updates are merge commits, never squashed or rebased:

- Merge them in release order.
- After reverting an update, revert that revert before taking the next one, or
  git leaves the reverted changes out.

A base repo must be marked as a template on GitHub. Both workflows read
`repository.is_template` from the event.

`.github/workflows/base-release.yml` publishes that branch. On each push to
`main` it runs `scripts/shared-base/release.mjs`: an unchanged folder releases
nothing; a changed one needs `VERSION` to be the previous number plus one, or the
run fails. It also refuses text files with CRLF line endings. Runs queue, so every
push gets its turn, but their order is not guaranteed: re-run failed release runs
in version order. It runs only in a template repo, never for pull requests or
forks. The base repo, here a service base, calls it with:

```yaml
name: Release
on:
  push:
    branches: [main]
permissions:
  contents: write
jobs:
  release:
    uses: Lascade-Co/actions/.github/workflows/base-release.yml@main
    with:
      folder: service-base
      trailer: Service-Base-Version
```

`check.mjs <folder> <trailer>` needs no access to the base repo. It looks in the
site's own history for a commit with the trailer `<trailer>: <VERSION>` whose
tree holds only the folder, and compares that folder with the one in `HEAD`. It
fails on an edited file (printing the command that restores it), a squashed
update, a release branch never merged and a shallow clone. It trusts a commit by
its trailer and tree, so an amended release commit can't be detected.
