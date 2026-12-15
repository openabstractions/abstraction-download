#!/usr/bin/env python3
"""Build a nightly branch together with its sibling repositories.

The release_candidate branch carries source whose sibling modules are not
published yet. This writes a go.work that uses the module in MODULE_DIR and
every openabstractions module it requires, directly or through a sibling,
each checked out from its public repository. The head commit of a nightly
names the tree of every repository the evening prepared or found up to date
("Nightly-Tree: REPO TREE", scripts/publish.sh). A sibling joins at its
release_candidate head or its main head, whichever has exactly that tree; the
evening pushes one repository after another, so a sibling whose tree has not
arrived yet is cloned again until the wait ends, and then the step stops
with a sentence naming the sibling and both trees. It never builds with any
other head. The summary names the ref and tree of each sibling.

Usage: nightly_workspace.py MODULE_DIR BRANCH WORKDIR
       nightly_workspace.py --github MODULE_DIR
       nightly_workspace.py --tags MODULE_DIR SIBLING...
       nightly_workspace.py --siblings ROOT REPO...
The first form prints the go.work path. The second is the one workflow step
every build.yml runs: on a release_candidate ref it writes the workspace
under RUNNER_TEMP, sets GOWORK for the later steps and lists the siblings in
the step summary. On every ref the step checks the siblings out beside the
repository, as the private workspace holds them, for the tests that read a
sibling's C++ headers or Python packages: on a nightly ref at the nightly
branch, on any other ref at the release tag of the version go.mod requires.
Needs git and network access to github.com. The third form prints NAME=TAG
for each named sibling (abstraction-NAME), the release tag of the version
MODULE_DIR/go.mod requires, and appends the lines to GITHUB_OUTPUT when it
is set; a sibling go.mod does not require, or requires at a pseudo-version,
fails it. The fourth, for a nightly ref of a workflow that writes its own
go.work, checks each REPO out under ROOT/REPO at the head whose tree the
nightly commit names, with the same wait and the same stop; a REPO the
commit names no tree for is no repository the evening publishes (the
websocket fork) and stays at the version go.mod pins.
"""
import argparse
import os
import re
import shutil
import stat
import subprocess
import sys
import time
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


def head_message(directory):
    """The message of the commit checked out in directory, or '' when git cannot read it."""
    result = subprocess.run(['git', '-C', str(directory), 'log', '-1', '--format=%B'], capture_output=True, text=True)
    return result.stdout if result.returncode == 0 else ''


def head_tree(directory):
    """The tree of the commit checked out in directory, or '' when git cannot read it."""
    result = subprocess.run(['git', '-C', str(directory), 'rev-parse', 'HEAD^{tree}'], capture_output=True, text=True)
    return result.stdout.strip() if result.returncode == 0 else ''


NAMED_TREE = re.compile(r'^Nightly-Tree: (\S+) ([0-9a-f]{40})$', re.M)


def named_trees(message):
    """{repository: tree} of the Nightly-Tree lines of a nightly commit message."""
    return dict(NAMED_TREE.findall(message or ''))


SIBLING_NAME = re.compile(r'github\.com/openabstractions/([A-Za-z0-9._-]+)')


def unnamed_siblings(message, go_mods, own, published):
    """The repositories of published (the ones the evening publishes) the go.mod texts go_mods name
    (github.com/openabstractions/REPO, as the charter's workspace step reads them) that the nightly
    commit message leaves without a Nightly-Tree line, own apart. Public CI builds such a sibling at its
    go.mod pin, which names a version not tagged yet."""
    named = named_trees(message)
    wanted = {repo for text in go_mods for repo in SIBLING_NAME.findall(text)}
    return sorted((wanted & set(published)) - set(named) - {own})


def remove_clone(target):
    """Remove a clone; Git on Windows leaves its pack files read-only."""
    def writable(function, path, _):
        os.chmod(path, stat.S_IWRITE)
        function(path)
    shutil.rmtree(target, onerror=writable)


def checkout(repo, branch, root, clone, trees=None, tree_of=None, deadline=None, sleep=None, clock=None):
    """Check repo out under root and return the ref used, or None when root already holds it.

    Without trees: branch, or main when branch is absent. With trees (a nightly): the branch or
    main head whose tree is trees[repo], cloned again until deadline (a clock() value) while
    neither is; past it, or when trees names no tree for repo, SystemExit says so."""
    target = root / repo
    if target.is_dir():
        return None
    url = 'https://' + ORG + repo
    if trees is None:
        if clone(['git', 'clone', '-q', '--depth', '1', '--branch', branch, url, str(target)]) == 0:
            return branch
        if clone(['git', 'clone', '-q', '--depth', '1', url, str(target)]) != 0:
            raise SystemExit('nightly_workspace: cannot check out ' + url)
        return 'main'
    want = trees.get(repo)
    if not want:
        raise SystemExit('nightly_workspace: this nightly commit names no tree for %s, so no head of it is known to '
                         'belong to this nightly; the evening prepares every sibling it requires' % repo)
    clock, sleep, tree_of = clock or time.monotonic, sleep or time.sleep, tree_of or head_tree
    while True:
        found = {}
        for ref, argv in ((branch, ['--branch', branch]), ('main', [])):
            if clone(['git', 'clone', '-q', '--depth', '1', *argv, url, str(target)]) != 0:
                found[ref] = 'absent'
                continue
            found[ref] = tree_of(target)
            if found[ref] == want:
                return '%s (tree %s)' % (ref, want[:12])
            remove_clone(target)
        if deadline is None or clock() >= deadline:
            raise SystemExit('nightly_workspace: %s has no head with tree %s, the tree this nightly was prepared with '
                             '(%s); the evening has not pushed it, or pushed another since'
                             % (repo, want, ', '.join('%s %s' % row for row in found.items())))
        print('nightly_workspace: %s holds %s; waiting for tree %s' % (
            repo, ', '.join('%s %s' % row for row in found.items()), want), file=sys.stderr)
        sleep(min(15, max(0.0, deadline - clock())))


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


def workspace(module_dir, branch, workdir, clone=None, root=None, trees=None, tree_of=None, deadline=None,
              sleep=None, clock=None):
    """Write workdir/go.work and return (path, {repo: ref}).

    The workspace holds every sibling module the module needs: those its go.mod files require and
    those its Go files import, which a workspace module may do without a require line."""
    clone = clone or (lambda argv: subprocess.run(argv).returncode)
    module_dir, workdir = Path(module_dir).resolve(), Path(workdir).resolve()
    root = Path(root).resolve() if root else workdir / 'siblings'
    root.mkdir(parents=True, exist_ok=True)
    workdir.mkdir(parents=True, exist_ok=True)
    own = module_dir / 'go.mod'
    own_path = re.search(r'^module\s+(\S+)', own.read_text(encoding='utf-8'), re.M).group(1)
    own_repo, own_sub = split_module(own_path)
    own_root = module_dir.joinpath(*['..'] * len([p for p in own_sub.split('/') if p])).resolve()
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
        elif split_module(path)[0] == own_repo:
            # Another module of this checkout, such as abstraction-facade/go's go-core.
            base, sub = own_root, split_module(path)[1]
        else:
            repo, sub = split_module(path)
            if trees is not None and repo not in trees and not (root / repo).is_dir():
                # The nightly names every repository the evening publishes; another one, such as the
                # websocket fork, is an outside module and builds at the version go.mod pins.
                continue
            ref = checkout(repo, branch, root, clone, trees, tree_of, deadline, sleep, clock)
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


# The evening pushes 25 repositories about 13 seconds apart; ten minutes covers the batch.
SIBLING_WAIT_SECONDS = 600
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


PSEUDO = re.compile(r'\d{14}-[0-9a-f]{12}$')
REQUIRE_VERSION = re.compile(r'^\s*(?:require\s+)?github\.com/openabstractions/(abstraction-[a-z0-9-]+)(?:/(\S+))?\s+(v\S+)', re.M)


def released_tags(go_mod):
    """{repository: tag} of each sibling go_mod requires: go/vX for a module
    under go/, vX for a root module, SUB/vX for another nested module, the
    first of these that the repository's requirements name."""
    tags, ranks = {}, {}
    for repo, sub, version in REQUIRE_VERSION.findall(Path(go_mod).read_text(encoding='utf-8')):
        rank, tag = (0, 'go/' + version) if sub == 'go' else (1, version) if not sub else (2, sub + '/' + version)
        if repo not in ranks or rank < ranks[repo]:
            tags[repo], ranks[repo] = tag, rank
    return tags


def released_siblings(module_dir, root, clone=None):
    """Check out beside the repository each sibling module_dir/go.mod requires,
    at the release tag of the required version. Returns {repo: tag}."""
    clone = clone or (lambda argv: subprocess.run(argv).returncode)
    root = Path(root)
    go_mod = Path(module_dir) / 'go.mod'
    own, _ = split_module(re.search(r'^module\s+(\S+)', go_mod.read_text(encoding='utf-8'), re.M).group(1))
    refs = {}
    for repo, tag in sorted(released_tags(go_mod).items()):
        target = root / repo
        if repo == own or target.is_dir():
            continue
        if PSEUDO.search(tag):
            raise SystemExit('nightly_workspace: %s %s is a pseudo-version, not a released tag' % (repo, tag))
        if clone(['git', 'clone', '-q', '--depth', '1', '--branch', tag, 'https://' + ORG + repo, str(target)]) != 0:
            raise SystemExit('nightly_workspace: cannot check out %s at %s' % (repo, tag))
        refs[repo] = tag
    return refs


def sibling_tags(module_dir, names):
    """(lines, problems): NAME=TAG for each sibling in names, and why any has no released tag."""
    tags = released_tags(Path(module_dir) / 'go.mod')
    lines, problems = [], []
    for name in names:
        tag = tags.get(name, '')
        if not tag:
            problems.append('%s is not required by %s/go.mod; declare its released version there' % (name, module_dir))
        elif PSEUDO.search(tag):
            problems.append('%s %s is a pseudo-version, not a released tag' % (name, tag))
        lines.append('%s=%s' % (name[len('abstraction-'):], tag))
    return lines, problems


def tags_step(module_dir, names, environ=None):
    """The --tags form; returns the exit code."""
    environ = os.environ if environ is None else environ
    lines, problems = sibling_tags(module_dir, names)
    if problems:
        print('FAIL ' + '\nFAIL '.join(problems), file=sys.stderr)
        return 1
    if environ.get('GITHUB_OUTPUT'):
        with open(environ['GITHUB_OUTPUT'], 'a', encoding='utf-8', newline='\n') as output:
            output.write(''.join(line + '\n' for line in lines))
    print('\n'.join(lines))
    return 0


def nightly_head(environ, message=None, clock=None):
    """(branch, {repo: tree}, deadline, clock) of the nightly ref a workflow
    builds: the trees its head commit names and the end of the wait for
    siblings the evening has not pushed yet, which comes from the workflow."""
    branch = environ.get('GITHUB_REF', '')[len('refs/heads/'):]
    # The step runs in its checkout: GITHUB_WORKSPACE itself for build.yml, GITHUB_WORKSPACE/<repository> for CodeQL.
    trees = named_trees((message or head_message)(Path.cwd()))
    if not trees:
        raise SystemExit('nightly_workspace: this nightly commit names no Nightly-Tree, so no sibling head is known '
                         'to belong to it; publish.sh names every repository the evening prepared or found up to date')
    wait = float(environ.get('NIGHTLY_SIBLING_WAIT_SECONDS') or SIBLING_WAIT_SECONDS)
    clock = clock or time.monotonic
    return branch, trees, clock() + wait, clock


def siblings_step(root, repos, environ=None, clone=None, message=None, tree_of=None, sleep=None, clock=None):
    """The --siblings form, for a workflow that writes its own go.work over
    many modules (the charter's build.yml): each of repos checked out under
    root at the head whose tree the nightly commit names, as workspace does
    for one module. Returns {repo: ref} and lists them in the step summary."""
    environ = os.environ if environ is None else environ
    branch, trees, deadline, clock = nightly_head(environ, message, clock)
    clone = clone or (lambda argv: subprocess.run(argv).returncode)
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    refs = {}
    for repo in sorted(set(repos) & set(trees)):
        # A repository the nightly names no tree for is no repository the evening publishes, such as
        # the websocket fork: it stays at the version go.mod pins.
        ref = checkout(repo, branch, root, clone, trees, tree_of, deadline, sleep, clock)
        if ref:
            refs[repo] = ref
    if environ.get('GITHUB_STEP_SUMMARY'):
        with open(environ['GITHUB_STEP_SUMMARY'], 'a', encoding='utf-8', newline='\n') as summary:
            summary.write('\n### Nightly siblings (repository: ref)\n\n')
            summary.write(''.join('- %s: %s\n' % row for row in sorted(refs.items())) or '- none\n')
    return refs


def github_step(module_dir, environ=None, clone=None, download=None, message=None, tree_of=None, sleep=None,
                clock=None):
    """The workflow step: siblings beside the repository on every ref; a
    nightly ref also gets its sibling workspace through GITHUB_ENV; every
    other ref keeps the module's pinned set and records its go.sum rows."""
    environ = os.environ if environ is None else environ
    ref = environ.get('GITHUB_REF', '')
    beside = Path(environ['GITHUB_WORKSPACE']).resolve().parent
    if not ref.startswith(NIGHTLY):
        record_sums(module_dir, download)
        released_siblings(module_dir, beside, clone)
        return None
    branch, trees, deadline, clock = nightly_head(environ, message, clock)
    work, refs = workspace(module_dir, branch, Path(environ['RUNNER_TEMP']) / 'nightly', clone, root=beside,
                           trees=trees, tree_of=tree_of, deadline=deadline, sleep=sleep, clock=clock)
    with open(environ['GITHUB_ENV'], 'a', encoding='utf-8', newline='\n') as env:
        env.write('GOWORK=%s\n' % work)
    with open(environ['GITHUB_STEP_SUMMARY'], 'a', encoding='utf-8', newline='\n') as summary:
        summary.write('\n### Nightly siblings of %s (repository: ref)\n\n' % module_dir)
        summary.write(''.join('- %s: %s\n' % row for row in sorted(refs.items())) or '- none\n')
    return work


def main(argv):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    if len(argv) > 1 and argv[1] == '--tags':
        if len(argv) < 3:
            print(__doc__, file=sys.stderr)
            return 2
        return tags_step(argv[2], argv[3:])
    if len(argv) > 1 and argv[1] == '--siblings':
        if len(argv) < 3:
            print(__doc__, file=sys.stderr)
            return 2
        for repo, ref in sorted(siblings_step(argv[2], argv[3:]).items()):
            print('%s: %s' % (repo, ref))
        return 0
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
