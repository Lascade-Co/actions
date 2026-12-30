# Actions
This repo contains GitHub actions that are invokend by `repository_dispatch` / `workflow_dispatch` / `schedule` events. These actions are triggered from other repositories in the org. 

## Conventions

- When writing any action always use the latest versions of GitHub Actions.
- Always look for (search the web) for prebuilt actions (that are well reputed) instead of writing custom scripts
- If custom scripts are needed inline in the action if they are less than 10 lines of code.
- For more complex scripts, place the script in a domain subfolder under scripts/ (e.g. scripts/ios/) and invoke it using the GitHub raw url, including the subfolder (https://raw.githubusercontent.com/Lascade-Co/actions/main/scripts/<domain>/<name>)
- When writing an action that is using `repository_dispatch` write the corrosponding trigger action and place it in the triggers folder.
- Sealed output: this repo is public, so every workflow job (except `workflow_call`-only workflows nothing here calls) starts with the verbatim "Seal job output" setup step, ends with the verbatim "Upload sealed log" step, and uses `seal-bash {0}` / `seal-bash-e {0}` as its default shell (job-level `defaults` may override); the setup step may add only `working-directory: ${{ github.workspace }}`. See `docs/sealed-output.md`.
- Never use plain `shell: bash` (or any other unsealed shell) outside the setup step, and use `echo "::add-mask::$VALUE"` before a third-party action or `github-script` could print a private value (mask in an earlier sealed step, never via the same step's `env:`; never mask public metadata; the public step header shows expanded `run:` and `env:`, so keep private values out of them). See `docs/sealed-output.md`.
- Pack artifacts with `seal-pack` and upload from `$RUNNER_TEMP/seal/` with `retention-days` of at most 7; after `download-artifact`, run `seal-unpack` with `REPO_AGE_KEY` from secrets. No upload is unsealed; `upload-pages-artifact` is rejected. See `docs/sealed-output.md`.
- `pull_request` workflows may not reference secrets and `pull_request_target` is banned; `scripts/seal/test_workflow_policy.py` enforces the sealing rules. See `docs/sealed-output.md`.
- Link to a run of this repo (Telegram, PR comments, commit statuses, commit trailers) through the log viewer, never `github.com/.../actions/runs/...`: `https://ci.lascade.com/?repo=actions&run=${{ github.run_id }}&attempt=${{ github.run_attempt }}` (escape `&` as `&amp;` inside Telegram HTML). Caller-repo `source_run_url` payloads stay GitHub URLs.
- After changing `scripts/seal` or `actions/seal*`, move the `seal-v1` tag once tests pass on `main` (see `docs/sealed-output.md`).


## Apple runners

GitHub's Mac runners are often unavailable: a job that gets none is cancelled after 15 minutes. Use a Mac only
to build, sign or archive. Upload IPAs from `ubuntu-latest` with `scripts/ios/upload_ipa.py`, not `altool`
(`ios-build-release.yml` still uses `altool` on a Mac: it has no known caller, so its `increment_version.sh` is untested on Linux).
Mac jobs use `macos-latest`, except jobs that need Xcode 27: it exists only on the `xcode-27` image.
`ios-build` in the amper and kmp debug and release workflows moves to our own Mac for apps with `own_mac` in `config/apps.json` when `AMPER_IOS_RUNNER` is `amper-ios` in Infisical `common` (`dev`, `/Actions`); see `docs/amper-ci.md`.
`scripts/ios/test_upload_ipa.py` checks this; no workflow runs it, so run it after changing these jobs.

## Vinext deployment

Vinext deployments are source-owned: fetch `package.json`, `wrangler.jsonc`,
and any `.gitmodules` at the dispatched commit, then read build and runtime
values from Infisical when the caller supplies `project_slug`. An omitted or empty
slug skips Infisical and requires empty build/runtime lists; keep source and
deployment validation unchanged. Derive checkout scope from pinned submodules.
The Worker destination comes solely from the source `wrangler.jsonc`.
An explicit D1 `migrations_dir` opts that target into pre-deploy Wrangler SQL
migrations. Copy only validated top-level `.sql` files into the artifact, verify
their hashes again on the deploy runner, and apply them before upload while the
Worker lock is held. Keep `migrations_dir` out of the deployed Worker config and
keep resource identities exact. D1 bindings without `migrations_dir` are not
migrated.
Classify Infisical `NEXT_PUBLIC_*` keys as build values and every other key
as a runtime secret, including `VINEXT_*`. Ignore blank and whitespace-only
values after resolving import overrides; preserve nonempty values verbatim.
Keep source-owned `cache` and Worker-only `exports` behavior exact; native
bundles keep shared exports/production cache at the base and Preview cache under
`previews.cache`. Never add `previews.exports` or lifecycle exports. Preserve
rate-limit identities/policies and collision-check their `name` fields.
Keep the system-name validation
guard for keys that could shadow runner process settings.
Keep this public runner free of project-specific registries and examples. `dev`
uses native Preview `stg` when source Wrangler declares `previews`, otherwise
uploads legacy alias `dev`; `main` deploys production. Native Preview bundles
keep production bindings at the top level and staging bindings under `previews`;
repeated validation must preserve that split. VPC Service bindings use
source-owned `vpc_services` identities; keep staging-only services under
`previews` and `env.staging`, out of production. Runtime secret names are derived
from Infisical into top-level `secrets.required`; values come
only from Infisical via `--secrets-file`. Do not add `previews.secrets`:
Wrangler 4.135 warns on and ignores it. Reject plaintext Wrangler `vars` for native
Preview projects. Wrangler writes asset progress to stdout even with
`preview --json`, so verify the tagged deployment and secret bindings through
the Cloudflare Preview API. Serialize both targets by account/Worker.
Never use secret bulk for previews. Native Previews only: the deploy step adds the
central staging access token and wraps the built entry so global `fetch` signs in to
staging hosts; keep production and the legacy alias free of both. See
`docs/vinext-deployment.md` before changing the shared runner.
PRs and `dev` get only the preview bindings that `main` already has, and every target
only a `project_slug` that a workflow on `main` names
(`assertGrantedByMain`, `assertProjectSlugOnMain` in `scripts/vinext/source.mjs`): the slug
is checked before Infisical is read, the bindings before the build and before the upload.
`staging: true` also puts PRs into main, one at a time, on the shared native Preview
`staging`, and main built with staging values when none is open (plan target `shared`,
`scripts/vinext/shared-preview.mjs`, shared with the service runner). Never delete that
Preview for lack of a PR, and keep sites without the input unchanged.
A site whose `<worker>-staging` the deploy token can reach goes through
`scripts/vinext/staging-worker.mjs` instead: Previews `pr-<N>` there, staging as that Worker's
own deploy, only `previews` values, nothing that starts by itself. A 400, 401, 403 or 404
means today's path, unchanged. A production deploy never depends on the answer. Services with
`staging: true` use the same file (`stageAnywhere`, `closeAnywhere` in
`scripts/service-deploy/staging.mjs`). Only `main`'s own deploy writes the live Worker.
A staging Worker may have its own key, the secrets `STAGING_KEY_{ID,SECRET,HOSTS}` that
`infra` writes: never delete, send or print them, and never let production depend on them.
The reusable trigger accepts source pushes and manual `workflow_dispatch`
runs on `main` or `dev`.

A source may opt production into an assets-only static companion Worker solely with
`wrangler.jsonc` `env.static = {name}`; see `docs/vinext-deployment.md`. Keep it generic:
no registry, project names, framework or file-type assumptions.

Pin control downloads to the runner SHA; retry transport errors with bounded curl
retries and promote only successful, nonempty temporary downloads.

## Static Pages deployment

Static Pages callers supply `base_path` and keep their target in that directory's
`wrangler.json`; there is no central project registry. See `docs/static-pages-deployment.md`.
Keep npm builds isolated from deployment credentials, validate static artifacts,
and recheck main HEAD inside the serialized Pages deployment job.

## Backend branch deploys

`deploy-runner.yml` runs `collectstatic` and `migrate` as release tasks in a one-off container
run from the image the deploy just pulled, through `scripts/deploy/release_task.sh` fed to the
droplet as `bash -s -- <command...>`. It never `docker exec`s into a running task: the project
source is bind-mounted into the service but site-packages come from the image, so an exec into a
task still on the old image pairs new code with old dependencies. The workflow passes the
`STACK_NAME` from the droplet's `.env` -- the same value `deploy` deploys -- so a release task
cannot land on a different stack; without it the script falls back to the first stack listed.

The preferred path is for the stack's `main` overlay to be created with `attachable: true`, which
lets the release container join it directly. A stack created before that flag keeps a
non-attachable overlay until it is recreated, and an overlay cannot be flipped in place, so a
non-attachable (or missing) overlay is not an error: the container instead borrows the running
`<stack>_server` task's network namespace (`--network container:<id>`), and the step says so along
with how to switch. Only the namespace is borrowed -- the container still runs the spec's image
with its own site-packages, and nothing executes inside the old container. That fallback does rely
on the old task outliving the roll, which the host-mode port behaviour below guarantees today. It
fails only when neither path is available, naming both fixes. Image, environment and bind-mount
source all come from the `<stack>_server` service's own spec, so nothing project-specific lives in
this repo; the environment is read NUL-delimited into a 0600 temp file that is never printed and is
removed on every exit path short of SIGKILL, then exported and passed to `docker run` by name
(`--env NAME`), so multi-line values such as service-account JSON survive and no secret reaches the
command line -- which also means docker must inherit that environment, so never wrap it in `sudo`.
`--env-file` is not usable here: it is line-based. The exports happen in a subshell, with the whole
command already in the positional parameters, because they would otherwise land in the same
namespace as the script's own variables and an entry named `image` or `envfile` would redirect the
run. A name bash cannot export fails the deploy; an entry with no `=` carries no value and is
skipped.

The server itself still only picks up a new image through the comment-gated `Restart server`
step: it publishes its port with `mode: host` and rolls `order: start-first`, so on a single
server-labelled node swarm can never place the new task while the old one holds the port.
`scripts/deploy/*.sh` must land in the same commit as the workflow that fetches it at
`github.workflow_sha`.

## TARS delivery

`tars-ci.yml`, `tars-deploy.yml` and `tars-unlock.yml` are dispatched by the private `Lascade-Co/TARS`
repo, which owns the triggers. Action versions must match `release/lock.json` there
(`scripts/tars/tars_lock_outputs.py` checks), so bump both together. The lock's `render_cli` section
pins the private `ta-render` release asset; never print, cache or upload it unsealed.
Keep the Go and Docker build caches off and the CI Postgres on `--log-driver none`: all three would
expose private TARS code here. `docker/build-push-action` output is still public.
Repairing an interrupted deploy uses the older release's own deployer when it has
`deploy/stack.mcp.yml` (a TADA release). That rollback also needs `MAPTILER_API_KEY` in Infisical;
remove both once no TADA release can be restored. The repair may still refuse and need a person.
No workflow runs `scripts/tars/test_tars_delivery.py`; run it locally after changing these files.
