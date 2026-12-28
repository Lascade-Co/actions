#!/usr/bin/env python3
"""App registry for the store publishers (config/apps.json, keyed by source repository).

`load_app(repo)` is the one place that decides which source repos may publish and what their store
identifiers and Play rollout are. The bundle ID and package name come from the registry, never from a
dispatch payload. As a CLI it validates `--repo` (and `--package-name` and `--project-slug`, when given) and
writes the entry as workflow outputs.

`debug_package_name` is optional. Setting it opts a repo into Play internal testing from `amper-debug`, which
publishes the debug build under that package name, never the prod `package_name`.

`kmp_release: true` lets the repo use the central KMP release workflow (kmp-build-release.yml), which runs
the source repo's own scripts/ci release scripts.

`ios_profiles` names the iOS targets the KMP workflows sign, as suffixes of the Infisical profile variables
(`APP` -> IOS_STAGING_PROFILE_APP_BASE64 / IOS_PROD_PROFILE_APP_BASE64). Omitted, it is Travel Animator's four
targets, so an app with fewer targets lists only those it has.

`own_mac: true` lets the app's iOS builds (amper and kmp, debug and release) use our own Mac
while AMPER_IOS_RUNNER is on. That Mac is not wiped between jobs and uploads dSYMs to Google from its own network, so
approve each app first (docs/amper-ci.md, "Self-hosted Mac").

`--allow-unregistered` exists only for the legacy `publish-playstore` event, which other apps still send
without registering: it keeps the original Play rollout (BD, 0.99) for them instead of failing.
"""
import argparse
import json
from pathlib import Path
import re

REGISTRY = Path(__file__).resolve().parents[2] / 'config' / 'apps.json'
LEGACY_ROLLOUT = {'country': 'BD', 'fraction': 0.99}
DEFAULT_IOS_PROFILES = ('APP', 'SHARE', 'NSE', 'WIDGET')


class NotRegistered(SystemExit):
    """The repo has no config/apps.json entry; the only failure --allow-unregistered may tolerate."""


def load_app(repo):
    apps = json.loads(REGISTRY.read_text())
    if repo not in apps:
        raise NotRegistered(f'{repo} is not registered in config/apps.json')
    app = apps[repo]
    if app.get('debug_package_name') == app['package_name']:
        raise SystemExit(f'debug_package_name must differ from package_name for {repo}')
    ios_profiles(app, repo)
    return app


def ios_profiles(app, repo=''):
    """The registry's iOS signing targets: a nonempty list of distinct upper-case suffixes."""
    targets = app.get('ios_profiles', list(DEFAULT_IOS_PROFILES))
    if (not isinstance(targets, list) or not targets or len(set(targets)) != len(targets) or
            any(not isinstance(t, str) or not re.fullmatch(r'[A-Z][A-Z0-9_]*', t) for t in targets)):
        raise SystemExit(f'ios_profiles must be a nonempty list of distinct upper-case names for {repo}')
    return targets


def profile_variables(app, environment):
    """Space-separated Infisical variable names for `environment` (STAGING or PROD)."""
    return ' '.join(f'IOS_{environment}_PROFILE_{target}_BASE64' for target in ios_profiles(app))


def outputs(app):
    return {'bundle_id': app['bundle_id'], 'package_name': app['package_name'],
            'metadata_repo': app['metadata_repo'] or '',
            'rollout_country': app['rollout']['country'], 'rollout_fraction': app['rollout']['fraction'],
            # Play native-debug-symbols.zip; only apps that build none (Kotlin Toolchain) set false.
            'native_symbols': 'false' if app.get('native_symbols') is False else 'true',
            'debug_package_name': app.get('debug_package_name') or '',
            'kmp_release': 'true' if app.get('kmp_release') is True else 'false',
            'own_mac': 'true' if app.get('own_mac') is True else 'false',
            'ios_staging_profiles': profile_variables(app, 'STAGING'),
            'ios_prod_profiles': profile_variables(app, 'PROD')}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--repo', required=True)
    parser.add_argument('--package-name', help='payload package name; must equal the registry value')
    parser.add_argument('--project-slug', help='payload Infisical project slug; must equal the registry value')
    parser.add_argument('--output', required=True, help='$GITHUB_OUTPUT')
    parser.add_argument('--allow-unregistered', action='store_true')
    args = parser.parse_args()
    try:
        app = load_app(args.repo)
    except NotRegistered:
        if not args.allow_unregistered:
            raise
        values = {'rollout_country': LEGACY_ROLLOUT['country'], 'rollout_fraction': LEGACY_ROLLOUT['fraction'],
                  'native_symbols': 'true'}
    else:
        if args.package_name is not None and args.package_name != app['package_name']:
            raise SystemExit(f'package_name {args.package_name} does not match the registry for {args.repo}')
        # The workflow reads this Infisical project's secrets, so a payload may not pick another app's project.
        if args.project_slug is not None and (not app.get('project_slug') or args.project_slug != app['project_slug']):
            raise SystemExit(f'project_slug {args.project_slug} does not match the registry for {args.repo}')
        values = outputs(app)
    with Path(args.output).open('a') as stream:
        for key, value in values.items():
            stream.write(f'{key}={value}\n')


if __name__ == '__main__':
    main()
