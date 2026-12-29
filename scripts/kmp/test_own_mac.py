"""Only apps registered with own_mac may leave GitHub's Macs for our own, which is not wiped between jobs."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

import yaml

import apps
import release

ROOT = Path(__file__).resolve().parents[2]
OWN_MAC = "${{ needs.prepare.outputs.own_mac == 'true' }}"
# Workflow -> prepare step whose own_mac output comes from config/apps.json.
WORKFLOWS = {'kmp-build-debug.yml': 'app', 'kmp-build-release.yml': 'source'}


class OwnMacTests(unittest.TestCase):
    def each(self):
        for name, registry_step in WORKFLOWS.items():
            jobs = yaml.safe_load((ROOT / '.github/workflows' / name).read_text())['jobs']
            steps = jobs['ios-build']['steps']
            with self.subTest(workflow=name):
                yield jobs, registry_step, {s.get('name'): s for s in steps}, [s.get('name') for s in steps]

    def test_each_app_on_our_own_mac_was_approved(self):
        # Another app's code and secrets would share the Mac: get the approval in docs/amper-ci.md before adding one.
        registry = json.loads((ROOT / 'config/apps.json').read_text())
        self.assertEqual({repo for repo, app in registry.items() if app.get('own_mac')},
                         {'Lascade-Co/travel-animator', 'Lascade-Co/youme'})
        for repo in registry:
            expected = 'true' if repo in ('Lascade-Co/travel-animator', 'Lascade-Co/youme') else 'false'
            self.assertEqual(apps.outputs(apps.load_app(repo))['own_mac'], expected, repo)
        for repo, slug, expected in (('Lascade-Co/travel-animator', 'travelanimator', 'true'),
                                     ('Lascade-Co/toolbox', 'toolbox-x-wl-6', 'false')):
            payload = dict(repo=repo, branch='main', sha='a' * 40, project_slug=slug)
            self.assertEqual(release.validate(payload, 'Lascade-Co/actions')['own_mac'], expected)

    def test_registry_and_switch_choose_the_runner(self):
        for jobs, registry_step, _, _ in self.each():
            choose = next(s for s in jobs['prepare']['steps'] if s.get('name') == 'Choose the iOS runner')
            self.assertEqual(choose['if'], "${{ steps.%s.outputs.own_mac == 'true' }}" % registry_step)
            self.assertEqual(choose['env'], {'AMPER_IOS_RUNNER': '${{ secrets.AMPER_IOS_RUNNER }}'})
            self.assertEqual(jobs['prepare']['outputs']['own_mac'], '${{ steps.runner.outputs.own_mac }}')
            self.assertEqual(choose['id'], 'runner')
            self.assertEqual(jobs['prepare']['environment'], 'production')  # where Infisical syncs it
            self.assertEqual(jobs['ios-build']['runs-on'],
                             "${{ needs.prepare.outputs.own_mac == 'true' && 'amper-ios' || 'macos-latest' }}")
            for name, job in jobs.items():
                if name != 'ios-build':
                    self.assertEqual(job['runs-on'], 'ubuntu-latest', name)
            for value, expected in (('amper-ios', 'own_mac=true\n'), ('', ''), ('other', '')):
                with tempfile.TemporaryDirectory() as tmp:
                    out = Path(tmp) / 'out'
                    out.touch()
                    env = {'PATH': os.environ['PATH'], 'GITHUB_OUTPUT': str(out), 'AMPER_IOS_RUNNER': value}
                    subprocess.run(['bash', '-euo', 'pipefail', '-c', choose['run']], env=env, check=True)
                    self.assertEqual(out.read_text(), expected)

    def test_each_mac_checks_its_own_xcode(self):
        for _, _, steps, names in self.each():
            hosted = steps['Pin Xcode 26.6']
            own = steps['Check Xcode 27.1 and select the Android SDK on our own Mac']
            self.assertEqual(hosted['if'], OWN_MAC.replace('==', '!='))
            self.assertEqual(own['if'], OWN_MAC)
            self.assertEqual(hosted['with']['xcode-version'], '26.6')
            self.assertIn("grep -Fx 'Xcode 27.1'", own['run'])
            # control.py local-properties fails without ANDROID_HOME.
            self.assertLess(names.index(own['name']), names.index('Render local.properties without shell evaluation'))

    def test_our_own_mac_never_shares_swiftpm_bundles(self):
        # SwiftPM saves absolute paths: /Users/runner bundles failed with "no XCFramework found" there.
        for name, modes in (('kmp-build-debug.yml', 2), ('kmp-build-release.yml', 2), ('amper-debug.yml', 1), ('amper-release.yml', 2)):
            steps = yaml.safe_load((ROOT / '.github/workflows' / name).read_text())['jobs']['ios-build']['steps']
            swiftpm = [s for s in steps if 'SourcePackages' in str((s.get('with') or {}).get('paths'))]
            with self.subTest(workflow=name):
                self.assertEqual(len(swiftpm), modes)
                for step in swiftpm:
                    if name == 'amper-release.yml' and step['with']['mode'] == 'publish':
                        # Skipped through the secret scan, which never runs there (scripts/amper/test_release.py).
                        self.assertIn("steps.cache-scan.outcome == 'success'", step['if'])
                    else:
                        self.assertIn("needs.prepare.outputs.own_mac != 'true'", step['if'])

    def test_our_own_mac_keeps_no_source_or_secrets(self):
        for _, _, steps, names in self.each():
            delete = steps['Delete secrets and build products from our own Mac']
            self.assertEqual(delete['if'], "${{ always() && needs.prepare.outputs.own_mac == 'true' }}")
            self.assertEqual(delete['run'], 'rm -rf "$GITHUB_WORKSPACE/source"')
            # Everything before it still reads source/.
            self.assertEqual(names[names.index(delete['name']) + 1:], ['Upload sealed log'])


if __name__ == '__main__':
    unittest.main()
