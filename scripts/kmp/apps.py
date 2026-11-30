#!/usr/bin/env python3
"""App registry for the store publishers (config/apps.json, keyed by source repository).

`load_app(repo)` is the one place that decides which source repos may publish and what their store
identifiers and Play rollout are. The bundle ID and package name come from the registry, never from a
dispatch payload. As a CLI it validates `--repo` (and `--package-name` and `--project-slug`, when given) and
writes the entry as workflow outputs.

`debug_package_name` is optional. Setting it opts a repo into Play internal testing from `amper-debug`, which
publishes the debug build under that package name, never the prod `package_name`.

`--allow-unregistered` exists only for the legacy `publish-playstore` event, which other apps still send
without registering: it keeps the original Play rollout (BD, 0.99) for them instead of failing.
"""
import argparse
import json
from pathlib import Path

REGISTRY = Path(__file__).resolve().parents[2] / 'config' / 'apps.json'
LEGACY_ROLLOUT = {'country': 'BD', 'fraction': 0.99}


class NotRegistered(SystemExit):
    """The repo has no config/apps.json entry; the only failure --allow-unregistered may tolerate."""


def load_app(repo):
    apps = json.loads(REGISTRY.read_text())
    if repo not in apps:
        raise NotRegistered(f'{repo} is not registered in config/apps.json')
    app = apps[repo]
    if app.get('debug_package_name') == app['package_name']:
        raise SystemExit(f'debug_package_name must differ from package_name for {repo}')
    return app


def outputs(app):
    return {'bundle_id': app['bundle_id'], 'package_name': app['package_name'],
            'metadata_repo': app['metadata_repo'] or '',
            'rollout_country': app['rollout']['country'], 'rollout_fraction': app['rollout']['fraction'],
            # Play native-debug-symbols.zip; only apps that build none (Kotlin Toolchain) set false.
            'native_symbols': 'false' if app.get('native_symbols') is False else 'true',
            'debug_package_name': app.get('debug_package_name') or ''}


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
