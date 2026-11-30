#!/usr/bin/env python3
"""Idempotent Google Play internal-track upload, versionCode pinned to the CI build number."""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'android'))
import publish_playstore as play  # noqa: E402

TRACK = 'internal'
NOTES_LIMIT = 500
REUSED = 'version code that has already been used'
DRAFT_APP = 'Only releases with status draft may be created on draft app'


def is_live(track: dict, build_number: str) -> bool:
    return any(r.get('status') == 'completed' and build_number in [str(c) for c in r.get('versionCodes', [])]
               for r in track.get('releases', []) or [])


def upload_bundle(token: str, package: str, edit_id: str, aab: str, build_number: str) -> str:
    try:
        bundle = play.http_upload_octet(
            'POST', f'{play.UPLOAD_BASE}/applications/{package}/edits/{edit_id}/bundles?uploadType=media', token, aab)
        return str(bundle['versionCode'])
    except RuntimeError as e:
        if REUSED not in str(e):
            raise
        resp = play.http_json('GET', f'{play.API_BASE}/applications/{package}/edits/{edit_id}/bundles', token)
        codes = [str(b['versionCode']) for b in resp.get('bundles', [])]
        if build_number not in codes:
            raise RuntimeError(
                f'Play already holds a bundle with this version code, but not build number {build_number} '
                f'(it has {", ".join(codes) or "none"}); refusing to release a different build') from e
        return build_number


def publish_internal(token: str, package: str, aab: str, build_number: str, release_name: str, notes: str) -> dict:
    build_number = str(build_number)
    edit_id = play.create_edit(token, package)
    if is_live(play.get_track(token, package, edit_id, TRACK), build_number):
        return {'status': 'already_live', 'version_code': build_number}

    version_code = upload_bundle(token, package, edit_id, aab, build_number)
    if version_code != build_number:
        raise RuntimeError(f'versionCode {version_code} does not match build number {build_number}')

    release = {
        'name': release_name,
        'versionCodes': [version_code],
        'status': 'completed',
        'releaseNotes': [{'language': 'en-US', 'text': play.truncate_unicode(notes, NOTES_LIMIT)}],
    }
    play.update_track(token, package, edit_id, TRACK, [release])
    try:
        play.commit_edit(token, package, edit_id)
    except RuntimeError as e:
        if DRAFT_APP in str(e):
            raise RuntimeError(
                'Play still treats this app as a draft, so it will not take a completed release. '
                'Prerequisite P4: publish the first internal release by hand in Play Console, '
                'then re-run.') from e
        raise
    return {'status': 'uploaded', 'version_code': version_code}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--service-account-json', required=True)
    ap.add_argument('--package-name', required=True)
    ap.add_argument('--aab', required=True)
    ap.add_argument('--build-number', required=True)
    ap.add_argument('--version', required=True)
    ap.add_argument('--notes-file', required=True)
    args = ap.parse_args()

    token = play.mint_access_token(args.service_account_json)
    result = publish_internal(token, args.package_name, args.aab, args.build_number,
                              f'{args.version} ({args.build_number})', play.read_text(args.notes_file).strip())
    print(f"status={result['status']}")
    print(f"version_code={result['version_code']}")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
