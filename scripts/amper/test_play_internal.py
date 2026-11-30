"""Offline checks for the idempotent Play internal-track uploader."""
from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'android'))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import publish_playstore as play
from play_internal import publish_internal

PKG = 'com.x.debug'
EDITS = f'{play.API_BASE}/applications/{PKG}/edits'
USED = 'HTTP 400 UPLOAD\nAPK specifies a version code that has already been used.'


class Fake:
    def __init__(self, monkeypatch, track=None, upload=None, put_error=None, commit_error=None, bundles=None,
                 insert_error=None, put_error_text=None):
        self.calls = []
        self.uploads = []
        self.track = track or {'track': 'internal', 'releases': []}
        self.upload = upload if upload is not None else {'versionCode': 42}
        self.commit_error = commit_error
        self.insert_error = insert_error
        self.put_error_text = put_error_text
        self.bundles = bundles or []
        monkeypatch.setattr(play, 'http_json', self.http_json)
        monkeypatch.setattr(play, 'http_upload_octet', self.http_upload_octet)

    def http_json(self, method, url, token, body=None):
        self.calls.append((method, url, body))
        if method == 'POST' and url == EDITS:
            if self.insert_error:
                raise RuntimeError(self.insert_error)
            return {'id': 'e1'}
        if method == 'GET' and url.endswith('/tracks/internal'):
            return self.track
        if method == 'GET' and url.endswith('/edits/e1/bundles'):
            return {'bundles': [{'versionCode': c} for c in self.bundles]}
        if method == 'POST' and url.endswith(':commit'):
            if self.commit_error:
                raise RuntimeError(self.commit_error)
            return {}
        if method == 'PUT' and url.endswith('/tracks/internal'):
            if self.put_error_text:
                raise RuntimeError(self.put_error_text)
            return {}
        raise AssertionError(f'unexpected {method} {url}')

    def http_upload_octet(self, method, url, token, path):
        self.uploads.append((method, url, path))
        if isinstance(self.upload, Exception):
            raise self.upload
        return self.upload

    def seen(self, method, suffix):
        return [c for c in self.calls if c[0] == method and c[1].endswith(suffix)]


def run(build='42', notes='n', **kw):
    return publish_internal('t', PKG, 'a.aab', build, '0.1.0 (42)', notes)


def test_uploads_and_completes_on_internal(monkeypatch):
    f = Fake(monkeypatch)
    assert run(notes='hello') == {'status': 'uploaded', 'version_code': '42'}
    assert f.seen('PUT', '/tracks/internal')[0][2] == {
        'track': 'internal',
        'releases': [{'name': '0.1.0 (42)', 'versionCodes': ['42'], 'status': 'completed',
                      'releaseNotes': [{'language': 'en-US', 'text': 'hello'}]}]}
    assert len(f.seen('POST', ':commit')) == 1
    assert f.uploads[0][1].endswith('/bundles?uploadType=media')


def test_build_already_live_on_internal_is_success_without_upload(monkeypatch):
    f = Fake(monkeypatch, track={'releases': [{'status': 'completed', 'versionCodes': ['42']}]})
    assert run() == {'status': 'already_live', 'version_code': '42'}
    assert f.uploads == []
    assert f.seen('POST', ':commit') == []


def test_non_completed_release_with_same_code_does_not_count_as_live(monkeypatch):
    f = Fake(monkeypatch, track={'releases': [{'status': 'draft', 'versionCodes': ['42']}]})
    assert run()['status'] == 'uploaded'
    assert len(f.uploads) == 1


def test_reused_version_code_must_be_this_build(monkeypatch):
    Fake(monkeypatch, upload=RuntimeError(USED), bundles=[41, 43])
    with pytest.raises(RuntimeError, match='42'):
        run()


def test_reused_version_code_that_is_this_build_is_completed(monkeypatch):
    f = Fake(monkeypatch, upload=RuntimeError(USED), bundles=[41, 42])
    assert run() == {'status': 'uploaded', 'version_code': '42'}
    assert len(f.seen('POST', ':commit')) == 1


def test_other_upload_errors_propagate(monkeypatch):
    Fake(monkeypatch, upload=RuntimeError('HTTP 500 boom'))
    with pytest.raises(RuntimeError, match='boom'):
        run()


def test_version_code_must_equal_the_testflight_build_number(monkeypatch):
    f = Fake(monkeypatch, upload={'versionCode': 7})
    with pytest.raises(RuntimeError, match='versionCode 7 does not match build number 42'):
        run()
    assert f.seen('POST', ':commit') == []


def test_draft_app_error_names_the_manual_first_upload(monkeypatch):
    Fake(monkeypatch, commit_error='HTTP 400 ... Only releases with status draft may be created on draft app.')
    with pytest.raises(RuntimeError, match='first internal release by hand'):
        run()


def test_draft_app_error_on_update_track_names_the_manual_first_upload(monkeypatch):
    Fake(monkeypatch, put_error_text='HTTP 400 ... Only releases with status draft may be created on draft app.')
    with pytest.raises(RuntimeError, match='first internal release by hand'):
        run()


def test_draft_app_error_on_create_edit_names_the_manual_first_upload(monkeypatch):
    Fake(monkeypatch, insert_error='HTTP 400 ... Only releases with status draft may be created on draft app.')
    with pytest.raises(RuntimeError, match='first internal release by hand'):
        run()


def test_not_found_on_create_edit_names_the_manual_first_upload(monkeypatch):
    Fake(monkeypatch, insert_error='HTTP 404 Package not found: com.x.debug')
    with pytest.raises(RuntimeError, match='first internal release by hand'):
        run()


def test_other_create_edit_errors_propagate_unchanged(monkeypatch):
    Fake(monkeypatch, insert_error='HTTP 403 nope')
    with pytest.raises(RuntimeError, match='HTTP 403 nope'):
        run()


def test_other_commit_errors_propagate_unchanged(monkeypatch):
    Fake(monkeypatch, commit_error='HTTP 403 nope')
    with pytest.raises(RuntimeError, match='HTTP 403 nope'):
        run()


def test_notes_are_cut_to_500_characters(monkeypatch):
    f = Fake(monkeypatch)
    run(notes='x' * 900)
    text = f.seen('PUT', '/tracks/internal')[0][2]['releases'][0]['releaseNotes'][0]['text']
    assert len(text) == 500 and text.endswith('…')
