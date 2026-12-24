#!/usr/bin/env python3
"""Upload one signed IPA to App Store Connect over its build upload API (API 4.1+). Needs no Mac.

Usage: upload_ipa.py APP.ipa
Creates the upload, reserves the file, sends the parts, commits, then waits up to 15 minutes for Apple's
validation verdict. A rejection fails the run with Apple's reason; no verdict in time is only a warning.
It does not wait for TestFlight processing. Give the job at least 25 minutes.

Env: APPSTORE_API_KEY_ID, APPSTORE_ISSUER_ID, APPSTORE_API_PRIVATE_KEY. Needs PyJWT[crypto].
Self-contained on purpose: some jobs fetch this one file by raw URL.
API: https://developer.apple.com/documentation/appstoreconnectapi/build-uploads
"""
import hashlib
import json
import os
import plistlib
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile

API = 'https://api.appstoreconnect.apple.com'


def esc(text):
    return text.replace('%', '%25').replace('\r', '%0D').replace('\n', '%0A')


def fail(message):
    print(f'::error title=App Store upload::{esc(message)}')
    sys.exit(1)


_token = {'at': 0, 'value': ''}


def token():
    import jwt  # lazy, so offline tests need neither PyJWT nor credentials
    now = int(time.time())
    if now - _token['at'] > 600:
        _token['value'] = jwt.encode(
            {'iss': os.environ['APPSTORE_ISSUER_ID'], 'iat': now, 'exp': now + 1200, 'aud': 'appstoreconnect-v1'},
            os.environ['APPSTORE_API_PRIVATE_KEY'], algorithm='ES256', headers={'kid': os.environ['APPSTORE_API_KEY_ID'], 'typ': 'JWT'})
        _token['at'] = now
    return _token['value']


def api(method, path, body=None):
    # Only idempotent calls are retried, so a flaky network never creates two uploads.
    tries = 4 if method in ('GET', 'PATCH') else 1
    for attempt in range(tries):
        req = urllib.request.Request(
            API + path, method=method,
            data=None if body is None else json.dumps(body).encode(),
            headers={'Authorization': 'Bearer ' + token(), 'Content-Type': 'application/json'})
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                raw = resp.read()
                return json.loads(raw) if raw else {}
        except urllib.error.HTTPError as err:
            text = err.read().decode(errors='replace')
            if err.code >= 500 and attempt < tries - 1:
                time.sleep(5 * (attempt + 1))
                continue
            try:
                errors = json.loads(text).get('errors') or []
                messages = [f"{e.get('code', '')}: {e.get('detail') or e.get('title', '')}" for e in errors]
            except ValueError:
                messages = []
            for message in messages or [f'{method} {path} -> HTTP {err.code}']:
                print(f'::error title=App Store upload::{esc(message)}')
            sys.exit(1)
        except (urllib.error.URLError, TimeoutError) as err:
            if attempt < tries - 1:
                time.sleep(5 * (attempt + 1))
                continue
            fail(f'{method} {path}: {err}')


def main(ipa):
    if not re.fullmatch('[A-Za-z0-9]+', os.environ['APPSTORE_API_KEY_ID']):
        raise SystemExit('Invalid App Store key ID')

    # 1. Read bundle ID, version and build number from the signed IPA.
    with zipfile.ZipFile(ipa) as archive:
        plists = [n for n in archive.namelist() if re.fullmatch(r'Payload/[^/]+\.app/Info\.plist', n)]
        if len(plists) != 1:
            fail('Could not find the app Info.plist inside the IPA')
        info = plistlib.loads(archive.read(plists[0]))
    bundle_id = info['CFBundleIdentifier']
    version = info['CFBundleShortVersionString']
    build = info['CFBundleVersion']
    size = os.path.getsize(ipa)
    md5 = hashlib.md5()
    with open(ipa, 'rb') as fh:
        for block in iter(lambda: fh.read(1 << 20), b''):
            md5.update(block)
    print(f'Uploading {bundle_id} {version} ({build}), {size} bytes')

    # 2. Find the App Store Connect app for this bundle ID.
    apps = api('GET', '/v1/apps?' + urllib.parse.urlencode(
        {'filter[bundleId]': bundle_id, 'fields[apps]': 'bundleId', 'limit': '200'}))['data']
    apps = [a for a in apps if a['attributes']['bundleId'] == bundle_id]
    if len(apps) != 1:
        fail(f'No App Store Connect app found for {bundle_id} with this API key')
    app_id = apps[0]['id']

    # 3. Create the build upload and reserve the IPA file.
    upload = api('POST', '/v1/buildUploads', {'data': {
        'type': 'buildUploads',
        'attributes': {'cfBundleShortVersionString': version, 'cfBundleVersion': build, 'platform': 'IOS'},
        'relationships': {'app': {'data': {'type': 'apps', 'id': app_id}}}}})['data']
    upload_file = api('POST', '/v1/buildUploadFiles', {'data': {
        'type': 'buildUploadFiles',
        'attributes': {'assetType': 'ASSET', 'fileName': os.path.basename(ipa), 'fileSize': size, 'uti': 'com.apple.ipa'},
        'relationships': {'buildUpload': {'data': {'type': 'buildUploads', 'id': upload['id']}}}}})['data']
    operations = upload_file['attributes'].get('uploadOperations') or []
    if not operations:
        fail('App Store Connect returned no upload operations')

    # 4. Send each part exactly as Apple's upload operations describe.
    with open(ipa, 'rb') as fh:
        for op in operations:
            fh.seek(op['offset'])
            chunk = fh.read(op['length'])
            headers = {h['name']: h['value'] for h in op.get('requestHeaders') or []}
            for attempt in range(4):
                req = urllib.request.Request(op['url'], data=chunk, method=op['method'], headers=headers)
                try:
                    with urllib.request.urlopen(req, timeout=300) as resp:
                        resp.read()
                    break
                except (urllib.error.URLError, TimeoutError) as err:
                    if attempt == 3:
                        fail(f"Upload of part {op.get('partNumber')} failed: {err}")
                    time.sleep(5 * (attempt + 1))
    print(f'Sent {len(operations)} part(s)')

    # 5. Commit the file so Apple starts validating it.
    api('PATCH', f"/v1/buildUploadFiles/{upload_file['id']}", {'data': {
        'type': 'buildUploadFiles', 'id': upload_file['id'],
        'attributes': {'uploaded': True,
                       'sourceFileChecksums': {'file': {'hash': md5.hexdigest(), 'algorithm': 'MD5'}}}}})

    # 6. Wait for Apple's verdict; ITMS errors (e.g. 90186 closed train) arrive here.
    deadline = time.time() + 15 * 60
    state = 'AWAITING_UPLOAD'
    while time.time() < deadline:
        attrs = api('GET', f"/v1/buildUploads/{upload['id']}")['data']['attributes']
        detail = attrs.get('state') or {}
        state = detail.get('state') or state
        if state in ('COMPLETE', 'FAILED'):
            for w in detail.get('warnings') or []:
                print(f"::warning title=App Store upload::{esc(w.get('code', '') + ': ' + w.get('description', ''))}")
            if state == 'FAILED':
                for e in detail.get('errors') or [{'code': 'FAILED', 'description': 'Apple rejected the upload'}]:
                    print(f"::error title=App Store upload::{esc(e.get('code', '') + ': ' + e.get('description', ''))}")
                sys.exit(1)
            print(f'TestFlight {build} (version {version}) uploaded')
            return
        time.sleep(20)
    print(f'::warning title=App Store upload::Upload sent; Apple still {state} after 15 min. Check TestFlight.')


if __name__ == '__main__':
    if len(sys.argv) != 2:
        raise SystemExit('Usage: upload_ipa.py APP.ipa')
    main(sys.argv[1])
