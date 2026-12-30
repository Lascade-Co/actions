"""Shared deployment runners must preserve the original setup failure."""

from pathlib import Path

import pytest
import yaml

WORKFLOWS = Path(__file__).resolve().parents[2] / '.github' / 'workflows'


def steps(runner, job):
    workflow = yaml.safe_load((WORKFLOWS / f'{runner}-deploy-runner.yml').read_text())
    return workflow['jobs'][job]['steps']


@pytest.mark.parametrize('runner,job', [('vinext', 'build'), ('vinext', 'deploy'), ('service', 'deploy')])
def test_cleanup_requires_installed_shell(runner, job):
    # The installer publishes the log name only after it adds the tools to PATH.
    cleanup = [s for s in steps(runner, job) if s.get('run', '').startswith('rm -')]
    assert cleanup
    for step in cleanup:
        assert step['if'] == "${{ always() && env.SEAL_LOG_ARTIFACT != '' }}"


@pytest.mark.parametrize('job', ['build', 'deploy'])
def test_plan_env_handles_skipped_prepare(job):
    # The runner evaluates step env before the step condition.
    for step in steps('vinext', job):
        for value in step.get('env', {}).values():
            if 'fromJSON(steps.prepare.outputs.plan)' in str(value):
                assert 'steps.prepare.outputs.plan && fromJSON(' in value
