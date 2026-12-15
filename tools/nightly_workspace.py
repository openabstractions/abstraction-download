#!/usr/bin/env python3
"""Build a nightly branch together with its sibling repositories.

The release_candidate branch carries source whose sibling modules are not
published yet. This writes a go.work that uses the module in MODULE_DIR and
every openabstractions module it requires, directly or through a sibling,
each checked out from its public repository at the same branch. A sibling
that did not differ from public main has no nightly branch; its main is the
nightly tree, and the summary names it.

Usage: nightly_workspace.py MODULE_DIR BRANCH WORKDIR
       nightly_workspace.py --github MODULE_DIR
The first form prints the go.work path. The second is the one workflow step
every build.yml runs: on a release_candidate ref it writes the workspace
under RUNNER_TEMP, sets GOWORK for the later steps and lists the siblings in
the step summary; on any other ref it does nothing. Needs git and network
access to github.com.
"""
import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

ORG = 'github.com/openabstractions/'
REQUIRE = re.compile(r'^\s*(?:require\s+)?(github\.com/openabstractions/[^\s]+)\s+v\S+', re.M)
GO_LINE = re.compile(r'^go\s+(\S+)', re.M)
IMPORT = re.compile(r'"(github\.com/openabstractions/[^"\s]+)"')


def requires(go_mod):
    """The openabstractions module paths go_mod requires."""
    return sorted(set(REQUIRE.findall(Path(go_mod).read_text(encoding='utf-8'))))


def go_version_key(match):
    """Order go directive matches by version; a module without one sorts first."""
    return tuple(int(n) for n in re.findall(r'\d+', match.group(1))) if match else ()


def split_module(path):
    """(repository, subdirectory) of an openabstractions module path."""
    rest = path[len(ORG):]
    repo, _, sub = rest.partition('/')
    return repo, sub


def checkout(repo, branch, root, clone):
    """Check repo out under root at branch, or at main when branch is absent.
    Returns the ref used."""
    target = root / repo
    if target.is_dir():
        return None
    url = 'https://' + ORG + repo
    if clone(['git', 'clone', '-q', '--depth', '1', '--branch', branch, url, str(target)]) == 0:
        return branch
    if clone(['git', 'clone', '-q', '--depth', '1', url, str(target)]) != 0:
        raise SystemExit('nightly_workspace: cannot check out ' + url)
    return 'main'


def imports(directory):
    """The openabstractions packages the Go files of the module in directory import, nested modules apart."""
    found = set()
    for folder, subdirs, files in os.walk(directory):
        here = Path(folder)
        subdirs[:] = sorted(s for s in subdirs if not s.startswith(('.', '_')) and s not in ('testdata', 'vendor')
                            and not (here / s / 'go.mod').is_file())
        for name in files:
            if name.endswith('.go'):
                found.update(IMPORT.findall((here / name).read_text(encoding='utf-8', errors='replace')))
    return found


def owning_module(repo_dir, sub):
    """The folder of the module in repo_dir that holds package path sub, or None."""
    parts = [p for p in sub.split('/') if p]
    for n in range(len(parts), -1, -1):
        folder = repo_dir.joinpath(*parts[:n])
        if (folder / 'go.mod').is_file():
            return folder
    return None


def workspace(module_dir, branch, workdir, clone=None):
    """Write workdir/go.work and return (path, {repo: ref}).

    The workspace holds every sibling module the module needs: those its go.mod files require and
    those its Go files import, which a workspace module may do without a require line."""
    clone = clone or (lambda argv: subprocess.run(argv).returncode)
    module_dir, workdir = Path(module_dir).resolve(), Path(workdir).resolve()
    root = workdir / 'siblings'
    root.mkdir(parents=True, exist_ok=True)
    own = module_dir / 'go.mod'
    own_path = re.search(r'^module\s+(\S+)', own.read_text(encoding='utf-8'), re.M).group(1)
    uses, refs, seen = [module_dir], {}, {own_path}
    queue = [(p, True) for p in requires(own)] + [(p, False) for p in sorted(imports(module_dir))]
    while queue:
        path, required = queue.pop(0)
        if path in seen:
            continue
        seen.add(path)
        if path.startswith(own_path + '/'):
            # A package of this checkout, or a module nested in it, such as abstraction-rights/go's refusal module.
            base, sub = module_dir, path[len(own_path) + 1:]
        else:
            repo, sub = split_module(path)
            ref = checkout(repo, branch, root, clone)
            if ref:
                refs[repo] = ref
            base = root / repo
        directory = owning_module(base, sub)
        if required and directory != base / sub:
            raise SystemExit('nightly_workspace: %s has no go.mod at %s' % (path, sub or '.'))
        if directory is None or directory in uses:
            continue
        uses.append(directory)
        queue.extend((p, True) for p in requires(directory / 'go.mod'))
        queue.extend((p, False) for p in sorted(imports(directory)))
    # go.work must list a go version no lower than any module it uses.
    version = max((GO_LINE.search((d / 'go.mod').read_text(encoding='utf-8')) for d in uses),
                  key=go_version_key).group(1)
    work = workdir / 'go.work'
    # Each use is relative to the go.work folder and quoted: Go on Windows matches a forward-slash
    # absolute use path to no directory, and a path may hold a space.
    lines = ''.join('\t"%s"\n' % use_path(d, workdir) for d in uses)
    work.write_text('go %s\n\nuse (\n%s)\n' % (version, lines), encoding='utf-8', newline='\n')
    return work, refs


def use_path(directory, workdir):
    """directory as a go.work use path: relative to workdir, or absolute on another drive."""
    try:
        return Path(os.path.relpath(directory, workdir)).as_posix()
    except ValueError:
        return directory.as_posix()


NIGHTLY = ('refs/heads/release_candidate', 'refs/heads/release/nightly-')


def go_mod_download(module_dir):
    """Run go mod download all in module_dir outside any workspace; returns the exit code."""
    env = dict(os.environ, GOWORK='off')
    return subprocess.run(['go', 'mod', 'download', 'all'], cwd=str(module_dir), env=env).returncode


def record_sums(module_dir, download=None):
    """Add the go.sum rows of the module's pinned set. The module proxy serves
    them and the checksum database verifies them, as for an adopter's go get.
    A published go.sum has no rows for siblings tagged in the same release."""
    if (download or go_mod_download)(module_dir) != 0:
        raise SystemExit('nightly_workspace: go mod download failed in %s' % module_dir)


def github_step(module_dir, environ=None, clone=None, download=None):
    """The workflow step: a nightly ref gets its sibling workspace through
    GITHUB_ENV; every other ref keeps the module's pinned set and records
    its go.sum rows."""
    environ = os.environ if environ is None else environ
    ref = environ.get('GITHUB_REF', '')
    if not ref.startswith(NIGHTLY):
        record_sums(module_dir, download)
        return None
    branch = ref[len('refs/heads/'):]
    work, refs = workspace(module_dir, branch, Path(environ['RUNNER_TEMP']) / 'nightly', clone)
    with open(environ['GITHUB_ENV'], 'a', encoding='utf-8', newline='\n') as env:
        env.write('GOWORK=%s\n' % work)
    with open(environ['GITHUB_STEP_SUMMARY'], 'a', encoding='utf-8', newline='\n') as summary:
        summary.write('\n### Nightly siblings of %s (repository: ref)\n\n' % module_dir)
        summary.write(''.join('- %s: %s\n' % row for row in sorted(refs.items())) or '- none\n')
    return work


def main(argv):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--github', action='store_true', help='run as the workflow step for MODULE_DIR')
    parser.add_argument('module_dir')
    parser.add_argument('branch', nargs='?')
    parser.add_argument('workdir', nargs='?')
    args = parser.parse_args(argv[1:])
    if args.github:
        github_step(args.module_dir)
        return 0
    if not args.branch or not args.workdir:
        parser.error('BRANCH and WORKDIR are required without --github')
    work, refs = workspace(args.module_dir, args.branch, args.workdir)
    for repo, ref in sorted(refs.items()):
        print('%s: %s' % (repo, ref), file=sys.stderr)
    print(work)
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv))
