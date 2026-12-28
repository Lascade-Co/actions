"""Only travel-animator's debug iOS build may leave GitHub's Macs for our own."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

import yaml

WORKFLOWS = Path(__file__).resolve().parents[2] / '.github/workflows'
OWN_MAC = "${{ needs.prepare.outputs.own_mac == 'true' }}"


class OwnMacTests(unittest.TestCase):
    def setUp(self):
        self.jobs = yaml.safe_load((WORKFLOWS / 'kmp-build-debug.yml').read_text())['jobs']
        self.ios = self.jobs['ios-build']
        self.names = [s.get('name') for s in self.ios['steps']]
        self.steps = {s.get('name'): s for s in self.ios['steps']}

    def test_only_travel_animator_can_reach_our_own_mac(self):
        choose = next(s for s in self.jobs['prepare']['steps'] if s.get('name') == 'Choose the iOS runner')
        self.assertEqual(choose['if'], "${{ steps.source.outputs.repo == 'Lascade-Co/travel-animator' }}")
        self.assertEqual(choose['env'], {'AMPER_IOS_RUNNER': '${{ secrets.AMPER_IOS_RUNNER }}'})
        self.assertEqual(self.jobs['prepare']['environment'], 'production')  # where Infisical syncs it
        self.assertEqual(self.ios['runs-on'],
                         "${{ needs.prepare.outputs.repo == 'Lascade-Co/travel-animator' &&"
                         " needs.prepare.outputs.own_mac == 'true' && 'amper-ios' || 'macos-latest' }}")
        for name, job in self.jobs.items():
            if name != 'ios-build':
                self.assertEqual(job['runs-on'], 'ubuntu-latest', name)
        for value, expected in (('amper-ios', 'own_mac=true\n'), ('', ''), ('other', '')):
            with self.subTest(value=value), tempfile.TemporaryDirectory() as tmp:
                out = Path(tmp) / 'out'
                out.touch()
                env = {'PATH': os.environ['PATH'], 'GITHUB_OUTPUT': str(out), 'AMPER_IOS_RUNNER': value}
                subprocess.run(['bash', '-euo', 'pipefail', '-c', choose['run']], env=env, check=True)
                self.assertEqual(out.read_text(), expected)

    def test_each_mac_checks_its_own_xcode(self):
        hosted = self.steps['Pin Xcode 26.6']
        own = self.steps['Check Xcode 27.1 and select the Android SDK on our own Mac']
        self.assertEqual(hosted['if'], OWN_MAC.replace('==', '!='))
        self.assertEqual(own['if'], OWN_MAC)
        self.assertEqual(hosted['with']['xcode-version'], '26.6')
        self.assertIn("grep -Fx 'Xcode 27.1'", own['run'])
        # SwiftPM bundles built by one Xcode must not be an exact hit for the other.
        self.assertEqual(self.steps['Compute SwiftPM cache key']['env']['XCODE'],
                         "${{ needs.prepare.outputs.own_mac == 'true' && '27-1' || '26-6' }}")
        # control.py local-properties fails without ANDROID_HOME.
        self.assertLess(self.names.index(own['name']),
                        self.names.index('Render local.properties without shell evaluation'))

    def test_our_own_mac_keeps_no_source_or_secrets(self):
        delete = self.steps['Delete secrets and build products from our own Mac']
        self.assertEqual(delete['if'], "${{ always() && needs.prepare.outputs.own_mac == 'true' }}")
        self.assertEqual(delete['run'], 'rm -rf "$GITHUB_WORKSPACE/source"')
        after = self.names[self.names.index(delete['name']) + 1:]
        self.assertEqual(after, ['Upload sealed log'])  # everything else still reads source/


if __name__ == '__main__':
    unittest.main()
