import { appendFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { applyStagingChoice, dispatchRoute, dispatchTarget, prepare, stagingChoice, statusPlan, validateDispatch, assert } from './config.mjs';
import { assertBaseWorker, assertGrantedByMain, assertProjectSlugOnMain, fetchSourceFiles, mainHead, projectFromSource, resolveCleanup, siteOnMain } from './source.mjs';
import { build } from './build.mjs';
import { assertAppSlug, deletePreview, deploy, request, isCurrent, previewCommentBody, stagingOnMain, upsertPreviewComment } from './deploy.mjs';
import { exportSecrets, loadSecrets } from './secrets.mjs';
import { nextDeployedPull, workflowOnMain } from './shared-preview.mjs';
import { deletePreviews, deployThroughStaging, hasStagingWorker, provenStagingWorker, stagingKey, stagingWorkerName } from './staging-worker.mjs';

function output(name, value) {
  assert(!/[\r\n]/.test(String(value)), 'Workflow outputs must be single-line values');
  if (process.env.GITHUB_OUTPUT) appendFileSync(process.env.GITHUB_OUTPUT, `${name}=${value}\n`);
}

const targetLabel = plan => plan.target === 'pr' ? `pr #${plan.pr_number}` : plan.target === 'shared' ? `shared staging, showing ${plan.shown_pr ? `#${plan.shown_pr}` : 'main'}` : plan.target;

function logTarget(plan) {
  assert(/^Lascade-Co\/[A-Za-z0-9_.-]+$/.test(plan.repo) && ['staging', 'production', 'pr', 'shared'].includes(plan.target), 'Invalid deployment label');
  assert(plan.target !== 'pr' || (Number.isInteger(plan.pr_number) && plan.pr_number >= 1 && plan.pr_number <= 9999999), 'Invalid deployment label');
  console.log(`Vinext deployment: ${plan.repo} · ${targetLabel(plan)}`);
}

// One line on what became of the shared staging Preview.
const stagingResult = (plan, { state, staging_url, shown }) => ({
  deployed: `Shared staging shows ${plan.shown_pr ? `#${plan.shown_pr}` : 'main'}${staging_url ? ` at ${staging_url}` : ''}.`,
  kept: `Shared staging keeps showing #${shown}, which is open.`,
  superseded: shown ? `Shared staging shows #${shown}, from a newer run.` : 'Shared staging was left alone: this commit is no longer the one to show.',
  off: 'Shared staging was left alone: main does not switch it on.',
  failed: 'Shared staging was not updated: that part failed.',
})[state];

const workerKey = project => createHash('sha256').update(`${project.account_id}/${project.worker_name}`).digest('hex');

const env = process.env;
// A request to bring the shared staging Preview up to date says nothing about what
// to show: that is the run's own choice (choose-staging), made in its first job.
const withChoice = payload => dispatchTarget(payload) === 'shared' ? applyStagingChoice(payload, env.STAGING_CHOICE) : payload;
// GitHub REST calls with the job's scoped app token; `options` carries method and body.
const github = (path, options) => request(`https://api.github.com${path}`, env.GH_TOKEN, options);
const cloudflare = async (path, options) => (await request(`https://api.cloudflare.com/client/v4${path}`, env.CLOUDFLARE_API_TOKEN, options)).result;

// Whether to say on main that staging failed: only for a site that has it, as far as
// main tells.
async function hasStaging(repo) {
  try { return (await siteOnMain(repo, github))?.addresses_off || await stagingOnMain(repo, github); }
  catch { return false; }
}

// Why a refresh of staging has nowhere to go, if so. Every site asks for one when
// main moves, whether or not it has a staging Worker.
async function noPlaceForStaging(repo) {
  const site = await siteOnMain(repo, github);
  if (!site || !await hasStagingWorker(site, cloudflare)) {
    if (await stagingOnMain(repo, github)) return undefined;
    // With the live Worker's own addresses off on main, it probably has staging.
    return site?.addresses_off
      ? `there is no Worker ${stagingWorkerName(site.worker)}, or the deploy token could not look at it. Usually its infra file has no hostname or infra has not applied it yet; otherwise the deploy token lost its role Workers Admin. If the site has staging, it may still show a closed pull request or an older main: fix that, then run the workflow by hand on main`
      : 'this site has no staging Worker';
  }
  if (!site.previews) return 'wrangler.jsonc on main has no previews block, which says what staging may use';
  if (site.previews.d1_databases?.some(database => database.migrations_dir !== undefined)) return 'previews has D1 migrations, which are not run for staging';
  return undefined;
}

try {
  const command = process.argv[2];
  if (command === 'preflight') {
    const source = validateDispatch(JSON.parse(env.PAYLOAD_JSON));
    output('owner', source.owner);
    output('repo_name', source.repo_name);
  } else if (command === 'choose-staging') {
    const payload = JSON.parse(env.PAYLOAD_JSON);
    assert(dispatchTarget(payload) === 'shared', 'Only the shared staging Preview has a choice to make');
    assert(env.CLOUDFLARE_API_TOKEN && env.GH_TOKEN, 'Missing deployment credentials');
    let reason;
    try { reason = await noPlaceForStaging(payload.repo); }
    catch (error) {
      if (!await hasStaging(payload.repo)) output('quiet', 'true');
      throw error;
    }
    if (reason) {
      output('skip', 'true');
      console.log(`Nothing to do for staging: ${reason}.`);
    } else {
      const pull = await nextDeployedPull(payload.repo, github);
      const choice = pull ? stagingChoice(pull.head.sha, pull.number) : stagingChoice(await mainHead(payload.repo, github));
      applyStagingChoice(payload, choice);
      output('choice', choice);
      console.log(`Unless an open pull request is on staging by then, it gets ${pull ? `#${pull.number}` : 'main'}.`);
    }
  } else if (command === 'prepare') {
    const payload = withChoice(JSON.parse(env.PAYLOAD_JSON));
    const { project_slug } = validateDispatch(payload);
    assert(dispatchRoute(payload) === 'deploy', 'A closed pull request only deletes its Preview');
    // Whatever the target: a request names the project, but main decides which one it may be.
    if (project_slug) await assertProjectSlugOnMain(payload.repo, await mainHead(payload.repo, github), project_slug, github);
    else if (dispatchTarget(payload) === 'production') {
      const caller = /^\s*uses:\s*['"]?[^\s#]+\/vinext-deploy-trigger\.yml@/m;
      const project = /^\s*project_slug:[ \t]*(['"]?)[a-zA-Z0-9_-]+\1[ \t]*(?:#.*)?$/m;
      const configured = await workflowOnMain(payload.repo, await mainHead(payload.repo, github), [caller, project], github);
      assert(!configured, "The request must match main's workflow. Supply its project_slug for production");
    }
    const source = await fetchSourceFiles(payload, github);
    // Keyed on the target, not the branch: a PR whose head is main is still a PR Preview.
    const infisical_env = dispatchTarget(payload) === 'production' ? 'prod' : 'staging';
    // Public build values are embedded in browser assets; do not mask them before
    // GitHub records the plan output, where matching masks suppress job outputs.
    const values = await loadSecrets({ infisical_project_slug: project_slug, infisical_env, infisical_path: '/' }, { maskPublic: false });
    const plan = prepare(payload, projectFromSource(payload, source, values));
    logTarget(plan);
    output('plan', JSON.stringify(plan));
    output('owner', plan.owner);
    output('repo_name', plan.repo_name);
    output('repositories', [plan.repo_name, ...plan.project.submodule_repos].join(','));
    output('worker_key', workerKey(plan.project));
  } else if (command === 'cleanup-resolve' || command === 'cleanup') {
    // A closed PR: no build. The Worker comes from the PR's base commit.
    const payload = JSON.parse(env.PAYLOAD_JSON);
    assert(dispatchRoute(payload) === 'cleanup', 'Preview cleanup runs only for closed pull requests');
    // Checked before anything is deleted, so the comment update cannot fail afterwards.
    if (command === 'cleanup') assertAppSlug(env.APP_SLUG);
    const { plan, reopened } = await resolveCleanup(payload, github);
    if (reopened) {
      // Reopened since this event: the reopen dispatch owns the Preview now.
      output('state', 'reopened');
      console.log('The pull request was reopened; its Preview is kept.');
    } else if (command === 'cleanup-resolve') {
      logTarget(plan);
      output('wrangler_version', plan.project.wrangler_version);
      output('worker_key', workerKey(plan.project));
    } else {
      logTarget(plan);
      assert(env.CLOUDFLARE_API_TOKEN && env.GH_TOKEN, 'Missing deployment credentials');
      const site = { account_id: plan.project.account_id, worker: plan.project.worker_name };
      const there = await hasStagingWorker(site, cloudflare);
      // With the live Worker's own addresses off on main, a refusal may hide a leftover.
      // It is only a hint: without it the Preview is deleted all the same.
      const off = !there && await siteOnMain(plan.repo, github).then(main => main?.addresses_off, () => false);
      const unseen = off ? stagingWorkerName(site.worker) : undefined;
      const result = await (there ? deletePreviews : deletePreview)(plan, { wranglerBin: env.WRANGLER_BIN, cloudflare });
      output('state', result.state);
      const body = previewCommentBody(plan, { result: result.state === 'deleted' ? 'removed' : 'absent', runUrl: env.RUN_URL, unseen });
      if (unseen) console.log(`The deploy token could not look at ${unseen}. If ${plan.project.preview_name} is still there, delete it by hand: wrangler preview delete --name ${plan.project.preview_name} --worker-name ${unseen}`);
      // Update the existing comment only; a PR that never had a Preview gets none.
      await upsertPreviewComment(plan, body, github, { appSlug: env.APP_SLUG, create: false });
      if (env.GITHUB_STEP_SUMMARY) appendFileSync(env.GITHUB_STEP_SUMMARY, `### Vinext Preview ${result.state}\n\n${plan.repo} · pr #${plan.pr_number}\n`);
    }
  } else {
    const plan = env.PLAN_JSON ? JSON.parse(env.PLAN_JSON) : ['status', 'comment'].includes(command) ? statusPlan(env.STAGING_CHOICE ? withChoice(JSON.parse(env.PAYLOAD_JSON)) : JSON.parse(env.PAYLOAD_JSON)) : (() => { throw new Error('Missing deployment plan'); })();
    if (command === 'verify-source') {
      assert(await isCurrent(plan, github), plan.target === 'pr' ? 'Requested source commit is not the current PR head' : 'Requested source commit is not the current branch HEAD');
      // Fail before the build; deploy() checks again just before uploading.
      if (plan.target === 'pr' || plan.shown_pr) await assertBaseWorker(plan, github);
      else if (plan.target === 'staging') await assertGrantedByMain(plan, github);
    } else if (command === 'secrets') {
      await exportSecrets(plan, { file: env.INFISICAL_ENV_FILE, kind: env.SECRET_KIND });
    } else if (command === 'build') {
      logTarget(plan);
      assert(await isCurrent(plan, github), 'Requested source commit has been superseded');
      build(plan, { appRoot: env.APP_ROOT, envFile: env.INFISICAL_ENV_FILE, bundleRoot: env.BUNDLE_ROOT });
    } else if (command === 'deploy') {
      logTarget(plan);
      // Each workflow deploy step names the targets it may run; a PR plan can
      // never run in the production step, nor a production plan in the PR step.
      assert(typeof env.DEPLOY_TARGETS === 'string' && env.DEPLOY_TARGETS.split(',').includes(plan.target), `Target ${plan.target} is not allowed in this deploy step`);
      assert(env.CLOUDFLARE_API_TOKEN && env.GH_TOKEN, 'Missing deployment credentials');
      const site = { repo: plan.repo, account_id: plan.project.account_id, worker: plan.project.worker_name };
      let stagingWorker;
      if (plan.target === 'production') stagingWorker = await provenStagingWorker(site, cloudflare);
      else {
        stagingWorker = await hasStagingWorker(site, cloudflare);
        if (!stagingWorker) {
          // With its addresses off on main, the live Worker is no place for a Preview.
          const off = plan.project.preview_mode === 'native' && (await siteOnMain(plan.repo, github))?.addresses_off;
          assert(!off, `There is no Worker ${stagingWorkerName(site.worker)}, or the deploy token cannot reach it, and wrangler.jsonc on main has the live Worker's own addresses off. Usually its infra file has no hostname or infra has not applied it yet; otherwise the deploy token lost its role Workers Admin. Fix that, then run this again`);
          console.log('This site has no staging Worker, or the deploy token cannot reach it: it keeps the addresses it has.');
        }
      }
      const result = await deploy(plan, { bundleRoot: env.BUNDLE_ROOT, envFile: env.INFISICAL_ENV_FILE, wranglerBin: env.WRANGLER_BIN, github, cloudflare, runId: Number(env.RUN_ID), ...(stagingWorker ? { stagingDeploy: deployThroughStaging, stagingKey } : {}) });
      for (const [key, value] of Object.entries(result)) output(key, value);
      if (env.GITHUB_STEP_SUMMARY) appendFileSync(env.GITHUB_STEP_SUMMARY, `### Vinext ${result.state}\n\n${plan.repo} · ${targetLabel(plan)}\n\n${plan.target === 'shared' ? stagingResult(plan, result) : result.state === 'superseded' ? 'A newer source commit superseded this request.' : plan.target === 'pr' ? `Wrangler deployed the ${result.preview_name} PR Preview at ${result.preview_url} and the production deployment stayed unchanged.${result.staging_state ? ` ${stagingResult({ shown_pr: plan.pr_number }, { ...result, state: result.staging_state, shown: result.staging_shown })}` : ''}` : plan.target === 'staging' && plan.project.preview_mode === 'native' ? `Wrangler deployed the ${result.preview_name} Worker Preview and the production deployment stayed unchanged.` : plan.target === 'staging' ? 'Cloudflare confirmed the preview version and dev alias.' : 'Cloudflare confirmed the active deployment.'}\n`);
    } else if (command === 'status') {
      assert(['pending', 'success', 'failure', 'error'].includes(env.STATUS_STATE), 'Invalid commit status');
      const shared = plan.target === 'shared' && env.STATUS_STATE === 'success' ? {
        deployed: `Staging shows ${plan.shown_pr ? `#${plan.shown_pr}` : 'main'}`,
        kept: 'Staging keeps showing an open pull request',
        off: 'Staging is not switched on by main',
      }[env.DEPLOY_STATE] : undefined;
      const body = {
        state: env.STATUS_STATE,
        context: plan.target === 'pr' ? 'vinext/preview' : plan.target === 'shared' ? 'vinext/shared-staging' : `vinext/${plan.target}`,
        target_url: (shared && env.STAGING_URL) || env.STATUS_URL,
        description: shared ?? (env.DEPLOY_STATE === 'superseded' ? 'Superseded by a newer commit' : `Central Vinext deployment: ${env.STATUS_STATE}`),
      };
      // How a refresh ended is on main too, where people look: what it chose may be
      // a pull request's commit, or nothing yet. Pending is only on that commit.
      const commits = new Set(plan.target === 'shared' && !env.STAGING_CHOICE ? [] : [plan.sha]);
      if (plan.target === 'shared' && env.STATUS_STATE !== 'pending') commits.add((await github(`/repos/${plan.repo}/commits/main`)).sha);
      for (const commit of commits) await request(`https://api.github.com/repos/${plan.repo}/statuses/${commit}`, env.GH_TOKEN, { method: 'POST', body: JSON.stringify(body) });
    } else if (command === 'comment') {
      assert(plan.target === 'pr', 'Only PR Previews have a PR comment');
      const result = env.DEPLOY_STATE === 'superseded' ? 'superseded' : env.STATUS_STATE === 'success' ? 'deployed' : 'failed';
      const body = previewCommentBody(plan, { result, previewUrl: env.PREVIEW_URL, runUrl: env.RUN_URL, stagingWorker: env.STAGING_WORKER === 'true', staging: { state: env.STAGING_STATE, url: env.STAGING_URL, shown: env.STAGING_SHOWN } });
      // A run whose commit is no longer the PR head never overwrites the
      // comment of a newer run; it may still create the first one.
      // COMMENT_MODE=update-only: callers outside the per-Worker deploy queue
      // (the prepare job) never create the comment, so two runs cannot both POST.
      assert(env.COMMENT_MODE === undefined || env.COMMENT_MODE === '' || env.COMMENT_MODE === 'update-only', 'Invalid COMMENT_MODE');
      const outcome = await upsertPreviewComment(plan, body, github, { appSlug: env.APP_SLUG, overwrite: await isCurrent(plan, github), create: env.COMMENT_MODE !== 'update-only' });
      console.log(`PR comment ${outcome}: ${result}`);
    } else throw new Error('Expected preflight, choose-staging, prepare, verify-source, secrets, build, deploy, status, comment, cleanup-resolve, or cleanup');
  }
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
