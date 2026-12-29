"""No job of this repository may use a shared cache, except the ones listed below with a reason.

Every workflow that runs here shares one Actions cache (and one set of package bundles). Some jobs
build code from other repositories, so nothing that is released, published or deployed may come out
of a cache. Workflows that are only `workflow_call` run in their caller's repository and use its
cache, so they are not covered. This file is run by the tests of this repository only.
"""
import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = sorted((ROOT / '.github' / 'workflows').glob('*.yml'))

# (workflow, job): why it may still use a cache.
DEBUG = 'accepted: debug builds may read what other debug builds cached; nothing released reads it'
ALLOWED = {
    ('amper-debug.yml', 'android'): DEBUG,
    ('amper-debug.yml', 'ios-build'): DEBUG,
    ('android-build-debug.yml', 'build'): DEBUG,
    ('flutter-build-debug.yml', 'build-android'): DEBUG,
    ('flutter-build-debug.yml', 'build-ios'): DEBUG,
    ('ios-build-debug.yml', 'ios-build'): DEBUG,
    ('kmp-build-debug.yml', 'check'): DEBUG,
    ('kmp-build-debug.yml', 'unit-tests'): DEBUG,
    ('kmp-build-debug.yml', 'android'): DEBUG,
    ('kmp-build-debug.yml', 'ios-build'): DEBUG,
}


# Every action used by a job outside ALLOWED. A new one is added here once it is known not to bring a shared
# cache with it, or `cache_use` is taught how to switch that cache off.
KNOWN = {
    './actions/telegram-notify', './control/actions/apple-signing', './control/actions/gh-bundle-cache',
    './control/actions/pr-status-comment', './control/actions/telegram-notify',
    'Infisical/secrets-action', 'actions/checkout', 'actions/create-github-app-token', 'actions/download-artifact',
    'actions/github-script', 'actions/setup-go', 'actions/setup-java', 'actions/setup-node', 'actions/setup-python',
    'actions/upload-artifact', 'appleboy/telegram-action', 'astral-sh/setup-uv', 'cloudflare/wrangler-action',
    'digitalocean/action-doctl', 'docker/build-push-action', 'docker/setup-buildx-action', 'dorny/paths-filter',
    'gradle/actions/setup-gradle', 'maxim-lobanov/setup-xcode', 'peter-evans/create-or-update-comment',
    'pnpm/action-setup', 'robinraju/release-downloader', 'rohittp0/wiregaurd', 'ruby/setup-ruby',
    'softprops/action-gh-release', 'stefanzweifel/git-auto-commit-action', 'subosito/flutter-action',
}

OWN_MAC = "needs.prepare.outputs.own_mac != 'true'"
HOSTED_RUNNERS = {'macos-latest', 'xcode-27'}  # the only labels a request may choose


def off(value):
    return str(value).lower() == 'false'


def on(value):
    return str(value).lower() == 'true'


def may_be_on(value):
    """An input that switches a cache on: anything but absent, empty or a literal false, so expressions count."""
    return str(value).strip().lower() not in ('none', '', 'false')


def script_of(step):
    return str(step.get('run', '')).replace('\\\n', ' ')


def unknown_action(step):
    action = str(step.get('uses', '')).split('@')[0]
    return f'{action} is not in KNOWN: check whether it uses a cache, then add it' if action and action not in KNOWN else None


def cache_use(step):
    """Why this step reads or writes a shared cache, or None."""
    action = str(step.get('uses', '')).split('@')[0]
    given = step.get('with') or {}
    script = script_of(step)
    if re.search(r'\boras\b[^\n;|&]*\bpull\b|bundle_cache\.py["\']?\s+["\']?restore\b', script):
        return 'a run step downloads a GHCR dependency bundle'
    if re.search(r'--cache-(from|to)\b', script):
        return 'a run step uses a Docker layer cache'
    if action == 'actions/cache' or action.startswith('actions/cache/'):
        return 'actions/cache'
    if action.endswith('actions/gh-bundle-cache'):
        # `publish` only writes, and `check` only asks whether a tag exists.
        return None if given.get('mode') in ('publish', 'check') else 'restores a GHCR dependency bundle'
    if action == 'actions/setup-node' and (may_be_on(given.get('cache')) or not off(given.get('package-manager-cache'))):
        return 'setup-node caches unless package-manager-cache is false and there is no cache'
    if action in ('actions/setup-java', 'actions/setup-python') and may_be_on(given.get('cache')):
        return f'{action} with cache'
    if action == 'actions/setup-go' and not off(given.get('cache')):
        return 'setup-go caches unless cache is false'
    if action in ('gradle/actions/setup-gradle', 'gradle/gradle-build-action') and not on(given.get('cache-disabled')):
        return 'setup-gradle caches unless cache-disabled is true'
    if action == 'subosito/flutter-action' and (may_be_on(given.get('cache')) or may_be_on(given.get('pub-cache'))):
        return 'flutter-action with cache'
    if action == 'docker/setup-buildx-action' and not off(given.get('cache-binary')):
        return 'setup-buildx caches its binary unless cache-binary is false'
    if action == 'docker/build-push-action' and (may_be_on(given.get('cache-from')) or may_be_on(given.get('cache-to'))):
        return 'a Docker layer cache (Actions cache or registry)'
    if action == 'ruby/setup-ruby' and may_be_on(given.get('bundler-cache')):
        return 'setup-ruby with bundler-cache'
    if action == 'astral-sh/setup-uv' and not off(given.get('enable-cache')):
        return 'setup-uv caches unless enable-cache is false'
    if action == 'pnpm/action-setup' and may_be_on(given.get('cache')):
        return 'pnpm/action-setup with cache'
    return None


def runs_here(workflow):
    triggers = workflow.get('on', workflow.get(True))
    return ({triggers} if isinstance(triggers, str) else set(triggers or {})) != {'workflow_call'}


def jobs_here():
    for path in WORKFLOWS:
        workflow = yaml.safe_load(path.read_text())
        if runs_here(workflow):
            for job, body in (workflow.get('jobs') or {}).items():
                yield path.name, job, body


def uses_by_job():
    found = {}
    for name, job, body in jobs_here():
        reasons = sorted({reason for step in body.get('steps') or [] if (reason := cache_use(step))})
        if reasons:
            found[(name, job)] = reasons
    return found


def test_no_job_uses_a_shared_cache():
    bad = [f'{name} job {job}: {"; ".join(reasons)}' for (name, job), reasons in uses_by_job().items()
           if (name, job) not in ALLOWED]
    assert not bad, ('Code from other repositories can write the shared caches, so these jobs must not read one '
                     '(see "Caches" in CLAUDE.md):\n' + '\n'.join(bad))


def test_every_action_is_known():
    bad = sorted({f'{name} job {job}: {reason}' for name, job, body in jobs_here() if (name, job) not in ALLOWED
                  # a job that calls another workflow has `uses` itself and no steps
                  for step in [*(body.get('steps') or []), body] if (reason := unknown_action(step))})
    assert not bad, '\n'.join(bad)


def conjuncts(condition):
    text = str(condition or '').strip().removeprefix('${{').removesuffix('}}')
    return [] if '||' in text and '(' not in text else [part.strip() for part in text.split('&&')]


def publishes(step):
    action = str(step.get('uses', '')).split('@')[0]
    if action.endswith('actions/gh-bundle-cache'):
        return (step.get('with') or {}).get('mode') not in ('restore', 'check')
    return bool(re.search(r'\boras\b[^\n;|&]*\bpush\b|bundle_cache\.py["\']?\s+["\']?publish\b', script_of(step)))


def unguarded_publishes(body):
    """Publish steps of this job that could run on our own Mac, whose folders hold what earlier jobs left."""
    if not re.search(r'amper-ios|own_mac|self-hosted', str(body.get('runs-on'))):
        return []
    steps = body.get('steps') or []
    skipped_there = {f"steps.{s['id']}.outcome == 'success'" for s in steps
                     if s.get('id') and OWN_MAC in conjuncts(s.get('if'))}
    return [s.get('name') for s in steps
            if publishes(s) and not ({OWN_MAC} | skipped_there) & set(conjuncts(s.get('if')))]


def test_our_own_mac_publishes_no_bundle():
    bad = [f'{name} job {job}: {step}' for name, job, body in jobs_here() for step in unguarded_publishes(body)]
    assert not bad, ('Folders on our own Mac keep what earlier jobs left, so nothing there may be published. Add '
                     f'`{OWN_MAC}` to the `if`:\n' + '\n'.join(bad))


@pytest.mark.parametrize('condition, guarded', [
    ("${{ needs.prepare.outputs.own_mac != 'true' && steps.a.outputs.hit != 'true' }}", True),
    ("${{ !cancelled() && needs.prepare.outputs.own_mac != 'true' }}", True),
    ("${{ needs.prepare.outputs.own_mac != 'true' || always() }}", False),
    ("${{ steps.a.outputs.hit != 'true' }}", False),
    (None, False),
])
def test_the_own_mac_guard(condition, guarded):
    step = {'name': 'Publish', 'uses': './control/actions/gh-bundle-cache', 'with': {'mode': 'publish'}, 'if': condition}
    job = {'runs-on': "${{ needs.prepare.outputs.own_mac == 'true' && 'amper-ios' || 'macos-latest' }}",
           'steps': [step]}
    assert unguarded_publishes(job) == ([] if guarded else ['Publish'])


def runner_problem(runs_on):
    """A request may only pick one of the hosted runners above, never a runner that is kept between jobs."""
    text = str(runs_on)
    if 'client_payload' not in text:
        return None
    match = re.fullmatch(r"\$\{\{ contains\(fromJSON\('(\[[^]]*\])'\), (github\.event\.client_payload\.\w+)\) "
                         r"&& \2 \|\| '([\w.-]+)' \}\}", text)
    if not match:
        return 'the request chooses the runner freely'
    others = (set(yaml.safe_load(match[1])) | {match[3]}) - HOSTED_RUNNERS
    return f'not a hosted runner: {sorted(others)}' if others else None


def test_a_request_cannot_choose_any_runner():
    bad = [f'{name} job {job}: {problem}' for name, job, body in jobs_here()
           if (problem := runner_problem(body.get('runs-on')))]
    assert not bad, '\n'.join(bad)


def test_a_runner_outside_the_list_is_refused_aloud():
    steps = yaml.safe_load((ROOT / '.github/workflows/macos-build-release.yml').read_text())['jobs']['release']['steps']
    refusal = next(s for s in steps if s.get('name') == 'Refuse an unlisted runner')
    assert refusal['if'] == ("${{ github.event.client_payload.runner && "
                             "!contains(fromJSON('[\"macos-latest\",\"xcode-27\"]'), github.event.client_payload.runner) }}")
    assert 'exit 1' in refusal['run']


@pytest.mark.parametrize('runs_on', [
    "${{ github.event.client_payload.runner || 'macos-latest' }}",
    "${{ contains(fromJSON('[\"amper-ios\"]'), github.event.client_payload.runner) && github.event.client_payload.runner || 'macos-latest' }}",
])
def test_the_runner_rule_sees_a_free_choice(runs_on):
    assert runner_problem(runs_on)


def test_an_unknown_action_is_reported():
    assert unknown_action({'uses': 'someone/setup-thing@v1'})
    assert unknown_action({'uses': './.github/workflows/other.yml'})
    assert not unknown_action({'uses': 'actions/checkout@v7'})
    assert not unknown_action({'run': 'make'})


def test_the_exceptions_are_still_needed():
    stale = sorted(set(ALLOWED) - set(uses_by_job()))
    assert not stale, f'No cache left in these jobs, so remove them from ALLOWED: {stale}'


@pytest.mark.parametrize('step', [
    {'uses': 'actions/cache@v5'},
    {'uses': 'actions/cache/restore@v5'},
    {'uses': './control/actions/gh-bundle-cache', 'with': {'mode': 'restore'}},
    {'uses': 'actions/setup-node@v7', 'with': {'node-version': 24}},
    {'uses': 'actions/setup-node@v7', 'with': {'cache': 'pnpm', 'package-manager-cache': False}},
    {'uses': 'actions/setup-java@v5', 'with': {'cache': 'gradle'}},
    {'uses': 'actions/setup-go@v6'},
    {'uses': 'gradle/actions/setup-gradle@v6'},
    {'uses': 'gradle/actions/setup-gradle@v6', 'with': {'cache-read-only': True}},
    {'uses': 'subosito/flutter-action@v2', 'with': {'cache': True}},
    {'uses': 'docker/setup-buildx-action@v4'},
    {'uses': 'docker/build-push-action@v7', 'with': {'cache-from': 'type=gha'}},
    {'uses': 'ruby/setup-ruby@v1', 'with': {'bundler-cache': True}},
    {'uses': 'astral-sh/setup-uv@v7'},
    {'uses': 'docker/build-push-action@v7', 'with': {'cache-from': 'type=registry,ref=ghcr.io/o/i:cache'}},
    {'uses': 'docker/build-push-action@v7', 'with': {'cache-from': '${{ vars.CACHE }}'}},
    {'uses': 'subosito/flutter-action@v2', 'with': {'cache': '${{ inputs.cache }}'}},
    {'uses': 'subosito/flutter-action@v2', 'with': {'pub-cache': '${{ inputs.cache }}'}},
    {'uses': 'ruby/setup-ruby@v1', 'with': {'bundler-cache': '${{ inputs.cache }}'}},
    {'uses': 'pnpm/action-setup@v6', 'with': {'cache': '${{ inputs.cache }}'}},
    {'uses': 'actions/setup-node@v7', 'with': {'cache': '${{ inputs.cache }}', 'package-manager-cache': False}},
    {'uses': 'gradle/actions/setup-gradle@v6', 'with': {'cache-disabled': '${{ inputs.off }}'}},
    {'run': 'oras pull ghcr.io/o/ci-bundle-x:latest'},
    {'run': 'oras --debug \\\n  pull ghcr.io/o/x:latest'},
    {'run': 'python3 "$dir/bundle_cache.py" restore'},
    {'run': 'docker build --cache-from type=registry,ref=ghcr.io/o/i:cache .'},
])
def test_the_rule_sees_each_kind_of_cache(step):
    assert cache_use(step)


@pytest.mark.parametrize('step', [
    {'run': 'make'},
    {'uses': './control/actions/gh-bundle-cache', 'with': {'mode': 'publish'}},
    {'uses': './control/actions/gh-bundle-cache', 'with': {'mode': 'check'}},
    {'uses': 'actions/setup-node@v7', 'with': {'package-manager-cache': False}},
    {'uses': 'actions/setup-java@v5', 'with': {'distribution': 'temurin'}},
    {'uses': 'gradle/actions/setup-gradle@v6', 'with': {'cache-disabled': True}},
    {'uses': 'subosito/flutter-action@v2', 'with': {'channel': 'stable'}},
    {'uses': 'docker/setup-buildx-action@v4', 'with': {'cache-binary': False}},
    {'uses': 'pnpm/action-setup@v6', 'with': {'cache': False}},
])
def test_the_rule_passes_a_step_without_one(step):
    assert cache_use(step) is None
