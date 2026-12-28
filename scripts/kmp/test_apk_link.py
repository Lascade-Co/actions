"""Debug builds send Telegram the APK's direct download link, not its release page."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

import yaml

WORKFLOWS = Path(__file__).resolve().parents[2] / '.github/workflows'


def jobs(name):
    return yaml.safe_load((WORKFLOWS / name).read_text())['jobs']


def direct(step):
    out = f'steps.{step}.outputs'
    # The release page is only a fallback; fromJSON('') would fail the job, hence the first operand.
    return '${{ %s.assets && fromJSON(%s.assets)[0].browser_download_url || %s.url }}' % (out, out, out)


class ApkLinkTests(unittest.TestCase):
    def test_structured_messages_link_the_apk(self):
        for name, job, ref in (('kmp-build-debug.yml', 'publish-android', "needs['publish-android']"),
                               ('amper-debug.yml', 'android', 'needs.android')):
            with self.subTest(workflow=name):
                all_jobs = jobs(name)
                self.assertEqual(all_jobs[job]['outputs']['apk_url'], direct('release'))
                notify = next(s for s in all_jobs['notify']['steps'] if s.get('name') == 'Notify Telegram of Android result')
                self.assertEqual(notify['with']['link'], '${{ %s.outputs.apk_url }}' % ref)

    def message(self, name):
        steps = [s for job in jobs(name).values() for s in job.get('steps', [])]
        return next(s for s in steps if s.get('name') == 'Send Telegram notification')['with']['message'], steps

    def test_android_message_links_the_apk(self):
        self.assertIn(f"[Download APK]({direct('create_release')})", self.message('android-build-debug.yml')[0])

    def test_flutter_message_picks_the_apk_over_the_ipa(self):
        message, steps = self.message('flutter-build-debug.yml')
        self.assertIn('[Download APK](${{ steps.apk-link.outputs.url }})', message)
        run = next(s for s in steps if s.get('id') == 'apk-link')['run']
        ipa, apk = ({'name': f'app.{ext}', 'browser_download_url': f'https://x/app.{ext}'} for ext in ('ipa', 'apk'))
        for assets, expected in ((json.dumps([ipa, apk]), apk['browser_download_url']),
                                 (json.dumps([ipa]), 'https://x/release'), ('[]', 'https://x/release'), ('', 'https://x/release')):
            with self.subTest(assets=assets), tempfile.TemporaryDirectory() as tmp:
                out = Path(tmp) / 'out'
                env = {'PATH': os.environ['PATH'], 'GITHUB_OUTPUT': str(out), 'ASSETS': assets, 'RELEASE_URL': 'https://x/release'}
                subprocess.run(['bash', '-eo', 'pipefail', '-c', run], env=env, check=True)
                self.assertEqual(out.read_text(), f'url={expected}\n')


if __name__ == '__main__':
    unittest.main()
