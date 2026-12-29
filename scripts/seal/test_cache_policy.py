"""No job of this repository may use a shared cache, except the ones listed below with a reason.

Every workflow that runs here shares one Actions cache (and one set of package bundles). Some jobs
build code from other repositories, so nothing that is released, published or deployed may come out
of a cache. Workflows that are only `workflow_call` run in their caller's repository and use its
cache, so they are not covered. This file is run by the tests of this repository only.
"""
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = sorted((ROOT / '.github' / 'workflows').glob('*.yml'))

# (workflow, job): why it may still use a cache.
BUNDLES = 'release restores the GHCR dependency bundle, which app builds can publish'
DEBUG = 'accepted: debug builds may read what other debug builds cached; nothing released reads it'
ALLOWED = {
    ('amper-release.yml', 'android'): BUNDLES,
    ('amper-release.yml', 'ios-build'): BUNDLES,
    ('kmp-build-release.yml', 'android'): BUNDLES,
    ('kmp-build-release.yml', 'ios-build'): BUNDLES,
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


def off(value):
    return str(value).lower() == 'false'


def on(value):
    return str(value).lower() == 'true'


def cache_use(step):
    """Why this step reads or writes a shared cache, or None."""
    action = str(step.get('uses', '')).split('@')[0]
    given = step.get('with') or {}
    if action == 'actions/cache' or action.startswith('actions/cache/'):
        return 'actions/cache'
    if action.endswith('actions/gh-bundle-cache'):
        # Publishing alone reads nothing.
        return None if given.get('mode') == 'publish' else 'restores a GHCR dependency bundle'
    if action == 'actions/setup-node' and (given.get('cache') or not off(given.get('package-manager-cache'))):
        return 'setup-node caches unless package-manager-cache is false and there is no cache'
    if action in ('actions/setup-java', 'actions/setup-python') and given.get('cache'):
        return f'{action} with cache'
    if action == 'actions/setup-go' and not off(given.get('cache')):
        return 'setup-go caches unless cache is false'
    if action in ('gradle/actions/setup-gradle', 'gradle/gradle-build-action') and not on(given.get('cache-disabled')):
        return 'setup-gradle caches unless cache-disabled is true'
    if action == 'subosito/flutter-action' and (on(given.get('cache')) or on(given.get('pub-cache'))):
        return 'flutter-action with cache'
    if action == 'docker/setup-buildx-action' and not off(given.get('cache-binary')):
        return 'setup-buildx caches its binary unless cache-binary is false'
    if action == 'docker/build-push-action' and 'type=gha' in f"{given.get('cache-from')} {given.get('cache-to')}":
        return 'a Docker layer cache in the Actions cache'
    if action == 'ruby/setup-ruby' and on(given.get('bundler-cache')):
        return 'setup-ruby with bundler-cache'
    if action == 'astral-sh/setup-uv' and not off(given.get('enable-cache')):
        return 'setup-uv caches unless enable-cache is false'
    if action == 'pnpm/action-setup' and on(given.get('cache')):
        return 'pnpm/action-setup with cache'
    return None


def runs_here(workflow):
    triggers = workflow.get('on', workflow.get(True))
    return ({triggers} if isinstance(triggers, str) else set(triggers or {})) != {'workflow_call'}


def uses_by_job():
    found = {}
    for path in WORKFLOWS:
        workflow = yaml.safe_load(path.read_text())
        if not runs_here(workflow):
            continue
        for job, body in (workflow.get('jobs') or {}).items():
            reasons = sorted({reason for step in body.get('steps') or [] if (reason := cache_use(step))})
            if reasons:
                found[(path.name, job)] = reasons
    return found


def test_no_job_uses_a_shared_cache():
    bad = [f'{name} job {job}: {"; ".join(reasons)}' for (name, job), reasons in uses_by_job().items()
           if (name, job) not in ALLOWED]
    assert not bad, ('Code from other repositories can write the shared caches, so these jobs must not read one '
                     '(see "Caches" in CLAUDE.md):\n' + '\n'.join(bad))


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
])
def test_the_rule_sees_each_kind_of_cache(step):
    assert cache_use(step)


@pytest.mark.parametrize('step', [
    {'run': 'make'},
    {'uses': './control/actions/gh-bundle-cache', 'with': {'mode': 'publish'}},
    {'uses': 'actions/setup-node@v7', 'with': {'package-manager-cache': False}},
    {'uses': 'actions/setup-java@v5', 'with': {'distribution': 'temurin'}},
    {'uses': 'gradle/actions/setup-gradle@v6', 'with': {'cache-disabled': True}},
    {'uses': 'subosito/flutter-action@v2', 'with': {'channel': 'stable'}},
    {'uses': 'docker/setup-buildx-action@v4', 'with': {'cache-binary': False}},
    {'uses': 'pnpm/action-setup@v6', 'with': {'cache': False}},
])
def test_the_rule_passes_a_step_without_one(step):
    assert cache_use(step) is None
