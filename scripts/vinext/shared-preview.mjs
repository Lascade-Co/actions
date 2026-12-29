// The one Preview that a Worker's pull requests share, at staging.<production
// address>. Used by the service runner and the Vinext runner.
import { assert } from './config.mjs';

// The name is part of the address: staging.<production address>.
export const previewName = 'staging';

export const notFound = error => /^API request failed \(404\)/.test(error.message);
export const orNull = promise => promise.catch(error => {
  if (notFound(error)) return null;
  throw error;
});
export const previewPath = ({ account_id, worker }) => `/accounts/${account_id}/workers/workers/${worker}/previews/${previewName}`;

// An open, ready pull request of this repo into main, at `sha` when given.
export const isShowable = (pull, repo, sha) => pull?.state === 'open' && pull.draft === false &&
  pull.head?.repo?.full_name === repo && pull.base?.repo?.full_name === repo && pull.base.ref === 'main' &&
  (sha === undefined || pull.head.sha === sha);
export const pullOf = (repo, number, github) => github(`/repos/${repo}/pulls/${number}`);

// Open pull requests that may be shown, the most recently updated first.
export async function showablePulls(repo, github) {
  const pulls = await github(`/repos/${repo}/pulls?state=open&base=main&sort=updated&direction=desc&per_page=100`);
  assert(Array.isArray(pulls), 'Unexpected list of pull requests');
  // Dependabot's runs get no dispatch secret, so they are never shown.
  return pulls.filter(pull => pull.user?.login !== 'dependabot[bot]' && isShowable(pull, repo));
}

// What an upload says it shows: pull request `number`, or main without one.
export const shownMessage = (repo, sha, number) => `${repo}${number === undefined ? '' : `#${number}`}@${sha}`;
export const runTag = (runId, unique) => `run-${runId}-${unique.slice(0, 8)}`;

// What the Preview shows. Cloudflare saying "not found" is the only answer that
// means "nothing"; anything that cannot be understood stops the run, so that it
// neither replaces nor deletes what it cannot place. `main: true` also accepts
// a Preview that shows main (`shown.number` is then undefined).
export async function readPreview(info, cloudflare, { main = false } = {}) {
  const preview = await orNull(cloudflare(previewPath(info)));
  if (!preview) return { preview: null };
  const latest = await orNull(cloudflare(`${previewPath(info)}/deployments/latest`));
  if (!latest) return { preview, latest: null };
  const [, repo, number] = /^(Lascade-Co\/[A-Za-z0-9_.-]+)(?:#(\d{1,7}))?@[a-f0-9]{40}$/.exec(latest.annotations?.['workers/message'] ?? '') ?? [];
  const [, runId] = /^run-(\d+)-/.exec(latest.annotations?.['workers/tag'] ?? '') ?? [];
  assert(repo?.toLowerCase() === info.repo.toLowerCase() && runId && (number || main),
    `The staging Preview of ${info.worker} does not say which pull request it shows, so it is left alone. If it is not needed, delete it: wrangler preview delete --name ${previewName} --worker-name ${info.worker}`);
  return { preview, latest, shown: { number: number && Number(number), run: Number(runId) } };
}

// A newer run put another pull request there, which still stands.
export const isOutrun = async (shown, { repo, number, runId, github }) =>
  !!shown?.number && shown.number !== number && shown.run > runId && (await pullOf(repo, shown.number, github)).state === 'open';

// Wrangler keeps a Preview's earlier secrets, so one with any that would not be
// sent now has to go first.
export const hasStaleSecrets = (latest, names) => Object.entries(latest?.env ?? {})
  .some(([name, binding]) => ['secret_text', 'secret_key'].includes(binding?.type) && !names.includes(name));

// The address Cloudflare gave, if it is a plain one that is safe to print.
export function address(urls) {
  return (urls ?? []).filter(url => typeof url === 'string').map(url => (/^[a-z]+:\/\//i.test(url) ? url : `https://${url}`))
    .find(url => /^https:\/\/staging\.[a-z0-9.-]+\/?$/.test(url))?.replace(/\/$/, '');
}

// The pull request that takes over when what the Preview shows is gone: the most
// recently updated one whose own Preview deployed, so that it is known to build.
export async function nextDeployedPull(repo, github) {
  for (const pull of await showablePulls(repo, github)) {
    const statuses = await github(`/repos/${repo}/commits/${pull.head.sha}/statuses?per_page=100`);
    assert(Array.isArray(statuses), 'Unexpected list of commit statuses');
    if (statuses.find(status => status.context === 'vinext/preview')?.state === 'success') return pull;
  }
  return undefined;
}

// Whether some workflow file on main matches every pattern. A pull request runs
// its own copy of a workflow, so what its request says is checked against main's.
export async function workflowOnMain(repo, sha, patterns, github) {
  // Without the folder there is no such file.
  const files = await orNull(github(`/repos/${repo}/contents/.github/workflows?ref=${sha}`)) ?? [];
  assert(Array.isArray(files), 'Unexpected list of workflow files');
  for (const file of files.filter(found => found.type === 'file' && /\.ya?ml$/.test(found.name))) {
    const { content } = await github(`/repos/${repo}/contents/.github/workflows/${encodeURIComponent(file.name)}?ref=${sha}`);
    const text = Buffer.from(content ?? '', 'base64').toString('utf8');
    if (patterns.every(pattern => pattern.test(text))) return true;
  }
  return false;
}
