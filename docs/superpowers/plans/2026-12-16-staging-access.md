# Staging access for Worker previews: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Server-side calls from `stg` and PR previews reach our staging sites, which sit behind a Cloudflare Access login, without any change to the apps.

**Architecture:** One Access service token is kept in Infisical (`common`, `/actions`), which syncs it to this repo's Actions secrets. For native previews only, the deploy step adds the token as two runtime secrets and wraps the built Worker entry. The wrapper replaces global `fetch` before the app loads and adds the token's headers to requests for staging hosts.

**Tech stack:** Node 24 ESM scripts, `node:test`, Wrangler native Previews, GitHub Actions.

**Spec:** the decisions below, agreed on 2026-12-16.

## Decisions

- Secret names: `STAGING_ACCESS_CLIENT_ID`, `STAGING_ACCESS_CLIENT_SECRET`.
- Targets: `staging` and `pr`, only when `preview_mode` is `native`. Never production, and never the legacy `dev` alias (its leftover secrets would fail that app's next production deploy).
- Hosts: `https:` and `/^staging-[a-z0-9-]+\.lascade\.com$/`. No list to maintain.
- Both secrets missing: deploy as today and log one warning. Only one present: fail.
- Expiry: a 1-year token. Cloudflare already emails 7 days ahead; renewing keeps the same secret.
- Changing the secret: update Infisical, then redeploy the open previews.
- Out of scope: browser calls, the staging apps' own errors, the VPC service, and apps with their own deploy script.

## Global constraints

- Token values never reach `run:` text, logs, the bundle artifact, plaintext `vars` or Wrangler's environment.
- A production bundle, its secrets and its checks stay exactly as they are.
- This repo is public: no project names or per-site lists in code, tests or docs.
- Every new `.mjs` goes in **all five** "Download central deployment controls" lists in `vinext-deploy-runner.yml`.

## Review focus

1. Staging redirects to another host: the token must not follow. (Task 1)
2. A lookalike host such as `staging-x.lascade.com.example.com`: no token. (Task 1)
3. A POST through a 307 redirect: the body must arrive. (Task 1)
4. An app already has a secret or binding with one of our names: fail clearly, don't overwrite. (Task 2)
5. A `Request` with a body for any other host: it must arrive untouched. (Task 1)
6. A caller passes `redirect: 'manual'`: it gets the 3xx back, unfollowed. (Task 1)

---

### Task 1: The staging `fetch`

**Files:**
- Create: `scripts/vinext/staging-access-fetch.mjs`
- Test: `scripts/vinext/staging-access.test.mjs`

**Interfaces:**
- Produces: `createStagingFetch(original, credentials) => (input, init) => Promise<Response>`. `original` is the platform `fetch`. `credentials()` returns `{ id, secret }` and is called per request. No imports, so it runs in both Node and Workers.

- [ ] **Step 1: Write the failing tests.** A fake `original` records each `Request` and returns canned responses.
  - `adds both headers for a staging host`: `CF-Access-Client-Id: ID`, `CF-Access-Client-Secret: SECRET`, and the app's `Authorization` is kept.
  - `passes other hosts through untouched`: for `https://app.example/`, `https://staging-x.lascade.com.example.com/` and `http://staging-x.lascade.com/`, `original` gets the same `input` and `init` objects.
  - `leaves another host's Request body unread`: a `Request` with a POST body for `https://app.example/` reaches `original` with `bodyUsed` false and its body intact.
  - `drops the token when a redirect leaves staging`: 302 to `https://other.example/`; the second request has neither token header, nor `authorization` or `cookie`.
  - `keeps the token and body on a 307 within staging`: the second request is a POST with body `hello` and both headers.
  - `turns a redirected POST into a GET on 302 and 303`, with no body or `content-type`.
  - `returns the 3xx when redirect is manual`: one request, status 302.
  - `stops after 20 redirects`: rejects with `TypeError` "Too many redirects".
- [ ] **Step 2:** Run `node --test scripts/vinext/staging-access.test.mjs`. Expected: FAIL, module not found.
- [ ] **Step 3: Implement.** Decide from the URL alone (string, `URL` or `input.url`); build no `Request` for other hosts. For a staging URL, send with `redirect: 'manual'` and follow redirects in a loop, choosing headers again at each hop from that hop's URL. Clone the request before sending when it has a body, so a 307 or 308 can replay it (`duplex: 'half'`). Keep `signal`. For `redirect: 'error'`, throw `TypeError` on a 3xx.
- [ ] **Step 4:** Run the same command. Expected: PASS.
- [ ] **Step 5:** Commit `feat(vinext): add a fetch that signs in to staging hosts`.

### Task 2: Add it to native previews

**Files:**
- Create: `scripts/vinext/staging-access.mjs`
- Modify: `scripts/vinext/deploy.mjs` (`cloudflareEnvironment`, `deployNative`, `deploy`)
- Modify: `.github/workflows/vinext-deploy-runner.yml` (five download lists, two deploy steps)
- Modify: `docs/vinext-deployment.md`, `CLAUDE.md` (Vinext section)
- Test: `scripts/vinext/staging-access.test.mjs`

**Interfaces:**
- Consumes: the file `staging-access-fetch.mjs` from Task 1, copied into the bundle.
- Produces:
  - `stagingAccessNames: string[]`
  - `stagingAccess(plan, env) => undefined | { STAGING_ACCESS_CLIENT_ID, STAGING_ACCESS_CLIENT_SECRET }`
  - `wrapEntry(configPath, config) => config` with a new `main`

The wrapper is three files beside the built entry, with the entry's own extension so Wrangler's module rules pick them up. Import order is what makes it work: `install` must finish before the app loads. The app's file name comes from `config.main`; `index.js` below is an example.

```js
// staging-access-install.js
import { env } from 'cloudflare:workers';
import { createStagingFetch } from './staging-access-fetch.js';
globalThis.fetch = createStagingFetch(globalThis.fetch, () => ({ id: env.STAGING_ACCESS_CLIENT_ID, secret: env.STAGING_ACCESS_CLIENT_SECRET }));
// staging-access-entry.js
import './staging-access-install.js';
export * from './index.js';
export { default } from './index.js';
```

- [ ] **Step 1: Write the failing tests**, reusing the fixture style of `pr-deploy.test.mjs`.
  - `stagingAccess` returns both values for native `staging` and `pr`; `undefined` for production, for alias staging, and when both are blank; throws `/incomplete/` with one; throws `/already uses/` when a runtime secret or resource binding has either name.
  - `wrapEntry` sets `main` to the entry file, writes the three files with the entry's extension, and throws if one already exists.
  - A `pr` deploy and a `stg` deploy: the secrets file has the app's secrets plus both token values; `secrets.required` lists both names; neither is in Wrangler's `env`; the deploy passes when Cloudflare reports both bindings and fails with "missing a required secret binding" when one is absent.
  - A production deploy with both values in `env`: `main`, the secrets file and `secrets.required` are unchanged, and no wrapper file exists. (Checked live on 2026-12-16: native Preview uploads don't appear in the `/versions` list that production's leftover-secret check reads.)
  - Every "Download central deployment controls" list in the workflow names both new files (count is 5).
- [ ] **Step 2:** Run `node --test scripts/vinext/*.test.mjs`. Expected: only the new tests FAIL.
- [ ] **Step 3: Implement.** In `deploy()`, wrap after `validateBundle` and before the config is written. Pass the full name list into `deployNative` for its two Preview checks; the production checks keep using `plan.project.runtime_secrets`. Add both names to the keys `cloudflareEnvironment` removes. In the workflow, add both secrets to the `env:` of the two deploy steps only, not the build job.
- [ ] **Step 4:** Run `node --test scripts/vinext/*.test.mjs` and `pytest scripts/seal/test_workflow_policy.py -q`. Expected: all PASS.
- [ ] **Step 5: Check it on a real build.** Build one native-preview app in a temporary worktree, using its installed dependencies, and wrap its actual `dist/server` entry with `wrapEntry`. Run it in the app's own `miniflare` at its own compatibility date, with outgoing requests captured. Expected: the app starts, token headers go to the staging host only, and a POST `Request` to another host keeps its body. `wrangler deploy --dry-run` lists all three wrapper files. Remove the worktree.
- [ ] **Step 6:** Document what is added, for which targets, and how to change the secret. Commit `feat(vinext): let native previews reach staging behind Access`. Open a PR.

### Task 3: Rollout

In this order, as each step needs the one before it.

- [ ] **Step 1 (account owner):** In Cloudflare, create the Access service token `staging-previews`, 1 year. Put its client ID and secret in Infisical `common` `/actions` under the two names above. Check that both names appear in this repo's `production` environment secrets.
- [ ] **Step 2:** PR in the private infra repo: declare the token and let the agreed staging sites accept it (site list in that PR). Expected: its check plans only Access policy changes on those sites. Merge, then confirm the apply passed.
- [ ] **Step 3:** Merge the Task 2 PR. From here, each native app's next `stg` or PR deploy is wrapped.
- [ ] **Step 4: Pilot** by redeploying `stg` for an app that already uses a `staging-` address and fails today, with no code change. Expected: its server-side staging call returns the API's JSON instead of the login page, and the token's "last seen" time in Cloudflare updates. If the app itself breaks, use the undo below.
- [ ] **Step 5:** PR in the app on this runner that still uses a VPC binding: remove `vpc_services` from `previews` and `env.staging`, plus the binding branch, test and docs, and use the `staging-` address. Expected on its PR preview: a login with wrong details returns the API's own JSON error.
- [ ] **Step 6:** In the other native-preview apps, change Infisical staging values that still use an old `staging.<name>` address to `staging-<name>`, then redeploy `stg` and the open PR previews.
- [ ] **Step 7:** Check one server-rendered page or API route per app. Report which work, and which now fail for a staging-side reason.

**To undo:** remove the two secrets from Infisical and from this repo, redeploy the previews, then revoke the token in Cloudflare. Previews go back to today's behaviour. Wrangler keeps the old value bound until a preview is deleted, so don't revert the runner code instead.
