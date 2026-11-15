#!/usr/bin/env python3
"""Committed AGENTS main snapshot -> sanitized cocoDB; no vault writes/history."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import fnmatch
import fcntl
import io
import json
import os
from pathlib import Path
import posixpath
import re
import subprocess
import tarfile
import tempfile
from urllib.parse import unquote

HERE = Path(__file__).resolve().parent
VAULT = Path('/home/cclt/ObsNotes/cc_notes/AGENTS')
MIRROR = Path('/home/cclt/soft/cocodb-bridge/assets')
STATE = Path('/home/cclt/soft/cocodb-bridge/state')
GH = '/home/cclt/soft/cocodb-bridge/bin/gh-cocodb-agent'
URL = 'https://github.com/HTMLMediaElement/cocoDB.git'
GIT = ['git', '-c', 'credential.helper=', '-c', f'credential.helper=!{GH} auth git-credential']
RULES = [(r['name'], re.compile(r['pattern'], re.I)) for r in json.loads((HERE / 'redact.json').read_text())]
EXCLUDES = (HERE / 'exclude.txt').read_text().splitlines()
HIGH = [(name, re.compile(pattern)) for name, pattern in {
    'github': r'(?:ghp_|github_pat_|gh[ousr]_)[A-Za-z0-9_]{20,}',
    'anthropic': r'sk-ant-[A-Za-z0-9_-]{20,}', 'openai': r'sk-[A-Za-z0-9]{32,}',
    'aws': r'AKIA[0-9A-Z]{16}', 'private-key': r'-----BEGIN [^\r\n]*PRIVATE KEY-----',
    'slack': r'xox[abpr]-[A-Za-z0-9-]{10,}',
    'jwt': r'eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}'}.items()]
ONE = 'projects/one-kvm/tasks/active/task-onekvm-agent-capture-optimization/runs/r20260713-function-auth-playbook/prechange/onekvm-remote-kvm-playbook.md'
HAPI = 'projects/hapi/tasks/active/task-codex-web-sync-tdd/'
COORDS = {ONE: [147, 459, 515, 530, 749, 842], HAPI + 'command-log.md': [900, 909, 921, 951, 966, 1008, 1077, 1112, 1224]}

class GateError(RuntimeError):
    pass

def run(args, **kwargs):
    result = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, **kwargs)
    if result.returncode:
        raise GateError('command-failed (output suppressed)')
    return result.stdout

def placeholder(value):
    return value.startswith(('$', '<', '[REDACTED]')) or bool(re.fullmatch(r'\*+', value))

def excluded(path):
    return any(fnmatch.fnmatchcase(path, p) or (p.startswith('**/') and fnmatch.fnmatchcase(path, p[3:])) for p in EXCLUDES)

def redact(text, counts):
    for name, regex in RULES:
        def replace(match):
            if placeholder(match['value']):
                return match[0]
            counts[name] += 1
            a, b = match.span('value')
            return match[0][:a - match.start()] + '[REDACTED]' + match[0][b - match.start():]
        text = regex.sub(replace, text)
    return text

def safe_link(path, tree):
    target = posixpath.join(posixpath.dirname(path), os.fsdecode(tree[path][1]))
    seen = {path}
    for _ in range(100):
        target = posixpath.normpath(target)
        if target.startswith('/') or target == '..' or target.startswith('../'):
            return False
        parts = target.split('/')
        for i in range(1, len(parts) + 1):
            prefix = '/'.join(parts[:i])
            if prefix in tree and tree[prefix][0] == 'link':
                if prefix in seen:
                    return False
                seen.add(prefix)
                target = posixpath.join(posixpath.dirname(prefix), os.fsdecode(tree[prefix][1]), *parts[i:])
                break
        else:
            return True
    return False

def export():
    tree = {}
    with tarfile.open(fileobj=io.BytesIO(run(['git', '-C', str(VAULT), 'archive', 'main']))) as archive:
        sha = archive.pax_headers.get('comment', '')
        if not re.fullmatch('[0-9a-f]{40}', sha):
            raise GateError('archive-source-sha-unknown')
        for item in archive:
            if item.isdir():
                continue
            if item.name.startswith('/') or '..' in item.name.split('/') or item.name.split('/')[0] in ('.git', 'results', 'SYNC.md'):
                raise GateError('archive-reserved-or-unsafe-path')
            if not (item.issym() or item.isfile()):
                raise GateError('archive-unsupported-type')
            tree[item.name] = ('link' if item.issym() else 'file', os.fsencode(item.linkname) if item.issym() else archive.extractfile(item).read(), item.mode)
    return sha, tree

def originals(tree):
    values = set()
    for path, numbers in COORDS.items():
        if path not in tree:
            raise GateError('scan-coordinate-missing')
        lines = tree[path][1].decode('utf-8', 'surrogateescape').splitlines()
        for number in numbers:
            if number > len(lines):
                raise GateError('scan-coordinate-out-of-range')
            hits = [m['value'] for _, rx in RULES for m in rx.finditer(lines[number - 1]) if not placeholder(m['value'])]
            if not hits:
                raise GateError('scan-coordinate-value-unknown')
            values.update(v.encode('utf-8', 'surrogateescape') for v in hits)
    for path, (_, data, _) in tree.items():
        if path.startswith(HAPI + 'reviews/') and ('isolated-live-smoke-' in path or path.endswith('integrated-smoke-branch-review-20260528.md')):
            values.update(m['value'].encode('utf-8', 'surrogateescape') for _, rx in RULES for m in rx.finditer(data.decode('utf-8', 'surrogateescape')) if not placeholder(m['value']))
    if len(values) < 6:
        raise GateError('scan-original-set-incomplete')
    return values

def scan(tree, values):
    hits = Counter()
    for path, (_, data, _) in tree.items():
        text = data.decode('utf-8', 'surrogateescape')
        for name, rx in HIGH:
            hits[(name, path)] += len(rx.findall(text))
        for name, rx in RULES:
            hits[(name, path)] += sum(not placeholder(m['value']) for m in rx.finditer(text))
        hits[('original-value', path)] += sum(data.count(v) for v in values)
    return {f'{rule}: {path}': count for (rule, path), count in hits.items() if count}

def references(tree, removed):
    hits = Counter()
    by_name = {}
    for target in removed:
        by_name.setdefault(posixpath.basename(target).removesuffix('.md'), []).append(target)
    for path, (_, data, _) in tree.items():
        if not path.endswith('.md'):
            continue
        text = data.decode('utf-8', 'surrogateescape')
        for wiki, relative in re.findall(r'\[\[([^\]]+)\]\]|\[[^\]]*\]\(([^)]+)\)', text):
            target = unquote((wiki or relative).split('|')[0].split('#')[0].strip().strip('<>'))
            candidates = {target, posixpath.normpath(posixpath.join(posixpath.dirname(path), target))}
            if wiki:
                candidates |= {t + '.md' for t in list(candidates)}
                candidates.update(by_name.get(target.removesuffix('.md'), []))
            if candidates & removed:
                hits[path] += 1
    return hits

def retained():
    tree = {}
    root = MIRROR / 'results'
    if root.is_symlink():
        raise GateError('results-root-symlink')
    if root.exists():
        for path in root.rglob('*'):
            name = path.relative_to(MIRROR).as_posix()
            if path.is_symlink():
                tree[name] = ('link', os.fsencode(os.readlink(path)), 0o777)
            elif path.is_file():
                tree[name] = ('file', path.read_bytes(), path.stat().st_mode & 0o777)
    return tree

def indexed():
    rows = run(GIT + ['-C', str(MIRROR), 'ls-files', '--stage', '-z']).split(b'\0')
    tree = {}
    for row in filter(None, rows):
        header, path = row.split(b'\t', 1)
        mode, blob, stage = header.split()
        if stage != b'0':
            raise GateError('unmerged-index')
        tree[os.fsdecode(path)] = ('link' if mode == b'120000' else 'file', run(GIT + ['-C', str(MIRROR), 'cat-file', 'blob', blob.decode()]), int(mode, 8) & 0o777)
    return tree

def push(tree, values, sha):
    if MIRROR.resolve() != MIRROR or not MIRROR.is_dir():
        raise GateError('mirror-target-unsafe')
    if not (MIRROR / '.git').exists():
        if any(MIRROR.iterdir()):
            raise GateError('mirror-not-empty')
        run(GIT + ['clone', URL, '.'], cwd=MIRROR)
    if run(GIT + ['-C', str(MIRROR), 'remote', 'get-url', 'origin']).strip().decode() != URL:
        raise GateError('mirror-origin-mismatch')
    # Unlink checked children, never follow links or remove .git/results.
    for path in sorted(MIRROR.rglob('*'), key=lambda p: len(p.parts), reverse=True):
        rel = path.relative_to(MIRROR)
        if rel.parts[0] in ('.git', 'results'):
            continue
        if path.is_symlink() or path.is_file():
            path.unlink()
        elif path.is_dir():
            path.rmdir()
    for name, (kind, data, mode) in tree.items():
        if name.startswith('results/'):
            continue
        path = MIRROR / name
        path.parent.mkdir(parents=True, exist_ok=True)
        if kind == 'link':
            path.symlink_to(os.fsdecode(data))
        else:
            path.write_bytes(data)
            path.chmod(0o755 if mode & 0o111 else 0o644)
    run(GIT + ['-C', str(MIRROR), 'add', '-A', '-f'])
    actual = indexed()
    if {p: e[:2] for p, e in actual.items()} != {p: e[:2] for p, e in tree.items()} or scan(actual, values) or any(not safe_link(p, actual) for p, e in actual.items() if e[0] == 'link'):
        raise GateError('final-index-gate-failed')
    uid = json.loads(run([GH, 'api', 'user']))['id']
    run(GIT + ['-C', str(MIRROR), '-c', 'user.name=cocoDB-bot', '-c', f'user.email={uid}+cocoDB-bot@users.noreply.github.com', 'commit', '-m', f'sync: agentsdb main@{sha[:8]}'])
    run(GIT + ['-C', str(MIRROR), 'push', 'origin', 'HEAD:main'])
    return run(GIT + ['-C', str(MIRROR), 'rev-parse', 'HEAD']).decode().strip()

def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--dry-run', action='store_true')
    group.add_argument('--push', action='store_true')
    group.add_argument('--if-changed', action='store_true')
    args = parser.parse_args(argv)
    report = {'gate': 'FAIL'}
    lock = None
    try:
        if args.if_changed:
            STATE.mkdir(parents=True, exist_ok=True)
            lock = (STATE / 'sync.lock').open('a+')
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                print(json.dumps({'status': 'busy'}))
                return 0
            current = run(['git', '-C', str(VAULT), 'rev-parse', 'main']).decode().strip()
            cursor_path = STATE / 'last_sync_sha'
            previous = cursor_path.read_text().strip() if cursor_path.exists() else ''
            if previous == current:
                print(json.dumps({'status': 'unchanged', 'sha': current}))
                return 0
        sha, source = export()
        values = originals(source)
        removed = {p for p in source if excluded(p)}
        links = [p for p, e in source.items() if e[0] == 'link' and not safe_link(p, source)]
        removed.update(links)
        counts = Counter()
        tree = {p: (k, redact(d.decode('utf-8', 'surrogateescape'), counts).encode('utf-8', 'surrogateescape'), m) for p, (k, d, m) in source.items() if p not in removed}
        # Known original values can appear in forms the regexes miss; replace them literally too.
        for p, (k, d, m) in list(tree.items()):
            literal = sum(d.count(v) for v in values)
            if literal:
                counts['known-value'] += literal
                for v in values:
                    d = d.replace(v, b'[REDACTED]')
                tree[p] = (k, d, m)
        broken = references(tree, removed)
        tree.update(retained())
        tree['SYNC.md'] = ('file', (f'# AGENTSDB mirror\n\nSource: vault main@{sha}\nUTC: {datetime.now(timezone.utc).isoformat()}\nExclusions: {", ".join(EXCLUDES)}; absolute/outside symlinks discarded.\nRedaction: value-only [REDACTED] for {", ".join(n for n, _ in RULES)}; placeholders preserved.\n由 agentsdb_sync 生成，勿直接编辑镜像内容\n').encode(), 0o644)
        hits = scan(tree, values)
        report.update(source_sha=sha, exported=len(source), excluded=len(removed), dropped_symlinks=links, redactions=dict(counts), files=len(tree), broken_references=sum(broken.values()), reference_examples=dict(broken.most_common(10)), scan_hits=hits)
        if hits or any(not safe_link(p, tree) for p, e in tree.items() if e[0] == 'link'):
            raise GateError('candidate-tree-gate-failed')
        report['gate'] = 'PASS'
        if args.push or args.if_changed:
            report['push_sha'] = push(tree, values, sha)
            if args.if_changed:
                with tempfile.NamedTemporaryFile(mode='w', dir=STATE, prefix='last_sync_sha.', delete=False) as cursor:
                    cursor.write(sha + '\n')
                try:
                    os.replace(cursor.name, cursor_path)
                finally:
                    Path(cursor.name).unlink(missing_ok=True)
    except Exception as exc:
        report.update(gate='FAIL', error=str(exc) if isinstance(exc, GateError) else type(exc).__name__)
    finally:
        if lock is not None:
            lock.close()
    print(json.dumps(report, ensure_ascii=True, indent=2))
    return 0 if report['gate'] == 'PASS' else 1

if __name__ == '__main__':
    raise SystemExit(main())
