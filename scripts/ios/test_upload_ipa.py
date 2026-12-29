import contextlib
import io
import json
import os
from pathlib import Path
import plistlib
import re
import tempfile
import unittest
from unittest.mock import patch
import urllib.error
import zipfile

import yaml

import upload_ipa

WORKFLOWS = Path(__file__).resolve().parents[2] / '.github/workflows'
ENV = {'APPSTORE_API_KEY_ID': 'KEY1', 'APPSTORE_ISSUER_ID': 'issuer', 'APPSTORE_API_PRIVATE_KEY': 'pem'}


class FakeApple:
    """Answers the App Store Connect calls and records every request."""
    def __init__(self, states, create_error=None):
        self.states, self.create_error, self.calls = list(states), create_error, []

    def __call__(self, request, timeout):
        method, url = request.get_method(), request.full_url
        self.calls.append((method, url, request.data))
        if '/v1/apps?' in url:
            data = [{'id': 'other', 'attributes': {'bundleId': 'com.x.app.debug'}},
                    {'id': 'app1', 'attributes': {'bundleId': 'com.x.app'}}]
        elif method == 'POST' and url.endswith('/v1/buildUploads'):
            if self.create_error:
                raise urllib.error.HTTPError(url, self.create_error, 'x', {}, io.BytesIO(
                    b'{"errors": [{"code": "BAD", "detail": "100% wrong"}]}'))
            data = {'id': 'up1'}
        elif url.endswith('/v1/buildUploadFiles'):
            size = json.loads(request.data)['data']['attributes']['fileSize']
            data = {'id': 'file1', 'attributes': {'uploadOperations': [
                {'method': 'PUT', 'url': 'https://parts.example/1', 'offset': 0, 'length': 10, 'partNumber': 1},
                {'method': 'PUT', 'url': 'https://parts.example/2', 'offset': 10, 'length': size - 10, 'partNumber': 2}]}}
        elif method == 'GET':
            data = {'attributes': {'state': self.states.pop(0)}}
        else:
            data = {}
        return contextlib.closing(io.BytesIO(json.dumps({'data': data}).encode()))


class UploadTests(unittest.TestCase):
    def upload(self, apple):
        out = io.StringIO()
        with tempfile.TemporaryDirectory() as folder:
            ipa = Path(folder) / 'app.ipa'
            with zipfile.ZipFile(ipa, 'w') as archive:
                archive.writestr('Payload/App.app/Info.plist', plistlib.dumps({
                    'CFBundleIdentifier': 'com.x.app', 'CFBundleShortVersionString': '1.2.3', 'CFBundleVersion': '45'}))
                archive.writestr('Payload/App.app/PlugIns/W.appex/Info.plist', b'not the main plist')
            self.content = ipa.read_bytes()
            with patch.dict(os.environ, ENV), patch.object(upload_ipa, 'token', return_value='t'), \
                    patch.object(upload_ipa.urllib.request, 'urlopen', apple), \
                    patch.object(upload_ipa.time, 'sleep'), contextlib.redirect_stdout(out):
                try:
                    upload_ipa.main(str(ipa))
                    code = 0
                except SystemExit as exc:
                    code = exc.code
        return code, out.getvalue()

    def test_sends_the_whole_ipa_to_the_exact_app_and_waits_for_the_verdict(self):
        apple = FakeApple([{'state': 'PROCESSING'}, {'state': 'COMPLETE'}])
        code, out = self.upload(apple)
        self.assertEqual(code, 0)
        self.assertIn('TestFlight 45 (version 1.2.3) uploaded', out)
        self.assertEqual(b''.join(body for method, _, body in apple.calls if method == 'PUT'), self.content)
        create = next(json.loads(b) for m, u, b in apple.calls if m == 'POST' and u.endswith('/buildUploads'))['data']
        self.assertEqual(create['relationships']['app']['data']['id'], 'app1')
        self.assertEqual(create['attributes'], {'cfBundleShortVersionString': '1.2.3', 'cfBundleVersion': '45',
                                                'platform': 'IOS'})

    def test_apple_rejection_fails_with_its_reason(self):
        code, out = self.upload(FakeApple([{'state': 'FAILED', 'errors': [
            {'code': '90186', 'description': 'Train closed\n100%'}]}]))
        self.assertEqual(code, 1)
        self.assertIn('::error title=App Store upload::90186: Train closed%0A100%25', out)

    def test_creating_an_upload_is_never_retried(self):
        apple = FakeApple([], create_error=503)
        code, out = self.upload(apple)
        self.assertEqual(code, 1)
        self.assertIn('::error title=App Store upload::BAD: 100%25 wrong', out)
        self.assertEqual(sum(m == 'POST' for m, _, _ in apple.calls), 1)


class RunnerContractTests(unittest.TestCase):
    def jobs(self):
        for path in sorted(WORKFLOWS.glob('*.yml')):
            for name, job in yaml.safe_load(path.read_text())['jobs'].items():
                yield f'{path.name}:{name}', job

    def test_every_uploader_job_runs_on_linux_with_jwt_and_time_for_the_verdict(self):
        found = set()
        for name, job in self.jobs():
            runs = '\n'.join(str(s.get('run', '')) for s in job.get('steps', []))
            if re.search(r'python3?"? \S*upload_ipa\.py|scripts/ios/publish_appstore\.py', runs):
                found.add(name)
                with self.subTest(job=name):
                    self.assertEqual(job['runs-on'], 'ubuntu-latest')
                    self.assertIn('pyjwt[crypto]', runs)
                    self.assertGreaterEqual(job['timeout-minutes'], 25)
                    self.assertNotIn('xcrun', runs)
        self.assertEqual(found, {'amper-debug.yml:ios-publish', 'flutter-build-release.yml:publish-ios',
                                 'ios-build-debug.yml:ios-publish', 'kmp-build-debug.yml:ios-publish',
                                 'publish-appstore.yml:publish'})

    def test_mac_jobs_use_macos_latest_unless_they_need_xcode_27(self):
        for name, job in self.jobs():
            # The labels a request may choose from are not a job's own need for a runner.
            runner = re.sub(r"fromJSON\('[^']*'\)", '', str(job.get('runs-on')))
            with self.subTest(job=name):
                self.assertNotRegex(runner, r'macos-\d')
                if 'xcode-27' in runner:
                    self.assertIn("27.1", yaml.safe_dump(job['steps']))


if __name__ == '__main__':
    unittest.main()
