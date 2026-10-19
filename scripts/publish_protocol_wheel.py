#!/usr/bin/env python3
"""Stage a per-layer protocol wheel only when it matches the qualified candidate."""

import argparse
from datetime import datetime, timezone
import hashlib
import os
from pathlib import Path
import re
import subprocess

if __package__:
    from . import py_pure_wheels
else:
    import py_pure_wheels


PACKAGES = {
    'openabstractions/abstraction-job': 'abstraction-job',
    'openabstractions/abstraction-config': 'abstraction-config',
    'openabstractions/abstraction-download': 'abstraction-download',
    'openabstractions/abstraction-rights': 'abstraction-rights',
}
UTC_DEADLINE = re.compile(r'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:Z|\+00:00)')


def wheel_for_release(root, output, repository, source, workflow_source, version, digest, *, source_root=None):
    package = PACKAGES.get(repository)
    if not package:
        raise ValueError('this repository has no protocol publisher')
    if not re.fullmatch(r'[0-9a-f]{40}', source):
        raise ValueError('qualified layer source must be a full lowercase commit SHA')
    if not re.fullmatch(r'[0-9a-f]{40}', workflow_source):
        raise ValueError('workflow source must be a full lowercase commit SHA')
    workflow_head = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=root, text=True).strip()
    if workflow_head != workflow_source:
        raise ValueError('workflow checkout differs from the dispatched branch commit')
    if not py_pure_wheels.VERSION.fullmatch(version):
        raise ValueError('release version must be MAJOR.MINOR.PATCH')
    if not re.fullmatch(r'[0-9a-f]{64}', digest):
        raise ValueError('qualified wheel SHA-256 must be 64 lowercase hexadecimal digits')
    wheel = output / f'{package.replace("-", "_")}-{version}-py3-none-any.whl'
    if source_root is not None:
        layer_head = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=source_root, text=True).strip()
        if layer_head != source:
            raise ValueError('source checkout differs from the qualified layer commit')
        if output.exists() or output.is_symlink():
            raise ValueError('protocol wheel build requires a new output directory')
        py_pure_wheels.build(source_root / 'py', source_root / 'LICENSE', output, version)
    if (output.is_symlink() or not output.is_dir() or list(output.iterdir()) != [wheel]
            or wheel.is_symlink() or not wheel.is_file()):
        raise ValueError('publisher requires exactly the expected protocol wheel')
    py_pure_wheels.check(wheel, version)
    with wheel.open('rb') as stream:
        measured = hashlib.file_digest(stream, 'sha256').hexdigest()
    if measured != digest:
        raise ValueError('protocol wheel SHA-256 differs from qualified bytes')
    return wheel, package


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', required=True)
    parser.add_argument('--version', required=True)
    parser.add_argument('--wheel-sha256', required=True)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--source-root', type=Path, help='rebuild from this checkout before verifying bytes')
    args = parser.parse_args()
    if not re.fullmatch(r'[0-9a-f]{32}', os.environ.get('PUBLISH_INTENT', '')):
        parser.error('publication intent must be 32 lowercase hexadecimal digits')
    deadline = os.environ.get('PUBLISH_DEADLINE', '')
    if not UTC_DEADLINE.fullmatch(deadline):
        parser.error('publication deadline must be a UTC RFC 3339 timestamp')
    if datetime.fromisoformat(deadline) <= datetime.now(timezone.utc):
        parser.error('publication deadline has elapsed')
    # The release runner dispatches from the release branch, as the redist publisher requires.
    if os.environ.get('GITHUB_REF') != f'refs/heads/release/{args.version}':
        parser.error('publication must run from the refs/heads/release/VERSION branch')
    wheel, package = wheel_for_release(
        Path.cwd(), args.output, os.environ['GITHUB_REPOSITORY'], args.source,
        os.environ['GITHUB_SHA'], args.version, args.wheel_sha256, source_root=args.source_root)
    if args.source_root is not None:
        with open(os.environ['GITHUB_OUTPUT'], 'a', encoding='utf-8', newline='\n') as out:
            out.write(f'package={package}\n')
    print(f'{args.wheel_sha256}  {wheel.name}')


if __name__ == '__main__':
    main()
