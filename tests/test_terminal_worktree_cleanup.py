"""Terminal cleanup uses real Git and immutable, task-bound managed leases."""
from contextlib import closing
import json
from pathlib import Path
import select
import shutil
import subprocess
import sys
import unittest
from unittest import mock

from bridge import bridge_daemon as daemon, core_admin, hapi, journal, owner, task_lifecycle
from test_managed_git import ManagedGitTests, TASK


class TerminalWorktreeCleanupTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(mock.patch.object(journal, '_wake_owner'))
        ManagedGitTests.setUp(self)
        # These tests exercise Git cleanup, not live HAPI session archival.
        self.enterContext(mock.patch.object(hapi, 'Client', side_effect=ValueError('no fixture HAPI client')))

    git = ManagedGitTests.git
    helper = ManagedGitTests.helper
    request = ManagedGitTests.request
    acquire = ManagedGitTests.acquire
    commit_params = ManagedGitTests.commit_params

    def fixture_operator(self):
        def fixture_identity(path):
            self.assertEqual(Path(path), self.path)
            # Temporary-journal stub only, not an authenticated OS principal.
            return {'source': 'fixture_journal'}
        return mock.patch.object(core_admin, 'require_operator', side_effect=fixture_identity)

    def cleanup(self, terminal=True):
        if terminal:
            task_lifecycle.observe(self.path, TASK, 'closed')
        def helper_call(action, params):
            response = self.helper(action, params)
            if response['status'] != 'ok':
                raise daemon.Error(response['error_code'])
            return response['result']
        with self.fixture_operator(), mock.patch.object(daemon, '_git_helper', side_effect=helper_call):
            return owner.cleanup_terminal(self.path, {'task_refs': [TASK]})['tasks'][0]

    def changed(self, branch='agent/task'):
        lease = self.acquire(branch)
        (Path(lease['worktree']) / 'file').write_text(branch + '\n')
        result = self.request('git.commit', self.commit_params(lease))
        self.assertEqual(result['status'], 'ok', result)
        return lease, result['result']['new_oid']

    def branch_exists(self, branch):
        return bool(self.git('for-each-ref', '--format=%(refname)', 'refs/heads/' + branch))

    def audits(self):
        with closing(journal.connect(self.path)) as conn:
            return [tuple(row) for row in conn.execute(
                "SELECT kind,payload_json FROM owner_events WHERE kind LIKE 'terminal_worktree_%' ORDER BY seq")]

    def test_merged_clean_exact_remove_branch_delete_and_idempotent(self):
        lease, head = self.changed()
        self.git('merge', '--ff-only', lease['branch'])
        self.git('update-ref', 'refs/remotes/origin/main', 'HEAD')
        config_before = (self.repo / '.git/config').read_bytes()
        with mock.patch.object(subprocess, 'run', wraps=subprocess.run) as run:
            first = self.cleanup()
        self.assertEqual(first['worktree_cleanup']['warnings'], [])
        self.assertFalse(Path(lease['worktree']).exists())
        self.assertFalse(self.branch_exists(lease['branch']))
        commands = [call.args[0] for call in run.call_args_list]
        removes = [cmd for cmd in commands if 'remove' in cmd]
        self.assertEqual(len(removes), 1)
        self.assertEqual(removes[0][-3:], ['worktree', 'remove', lease['worktree']])
        self.assertFalse(any('prune' in cmd or '--force' in cmd for cmd in commands))
        for cmd in commands:
            for flag in ('gc.auto=0', 'maintenance.auto=false', 'gc.worktreePruneExpire=never'):
                self.assertIn(flag, cmd)
        self.assertEqual((self.repo / '.git/config').read_bytes(), config_before)
        before = self.audits()
        with closing(journal.connect(self.path)) as conn:
            epoch = conn.execute('SELECT owner_epoch FROM owner_slots').fetchone()[0]
        self.assertEqual(self.cleanup()['status'], 'already_stopped')
        self.assertEqual(self.audits(), before)
        with closing(journal.connect(self.path)) as conn:
            self.assertEqual(conn.execute('SELECT owner_epoch FROM owner_slots').fetchone()[0], epoch)
            self.assertEqual(conn.execute('SELECT status FROM worktree_leases').fetchone()[0], 'released')
        self.assertEqual(len(before), 1)

    def test_dirty_and_unmerged_preserved_warned_then_retry(self):
        dirty = self.acquire('agent/dirty')
        (Path(dirty['worktree']) / 'untracked').write_text('keep')
        unmerged, head = self.changed('agent/unmerged')
        with mock.patch.object(subprocess, 'run', wraps=subprocess.run) as run:
            result = self.cleanup()
        commands = [call.args[0] for call in run.call_args_list]
        self.assertFalse(any('remove' in command or ('update-ref' in command and '-d' in command)
                             for command in commands))
        codes = {row['reason'] for row in result['worktree_cleanup']['warnings']}
        self.assertEqual(codes, {'worktree_dirty', 'branch_not_merged'})
        for lease in (dirty, unmerged):
            self.assertTrue(Path(lease['worktree']).is_dir())
            self.assertTrue(self.branch_exists(lease['branch']))
        self.assertEqual(result['status'], 'stopped')
        self.assertEqual(len(self.audits()), 2)
        self.cleanup()
        self.assertEqual(len(self.audits()), 2)
        (Path(dirty['worktree']) / 'untracked').unlink()
        self.git('merge', '--ff-only', unmerged['branch'])
        self.git('update-ref', 'refs/remotes/origin/main', 'HEAD')
        self.assertEqual(self.cleanup()['worktree_cleanup']['warnings'], [])
        self.assertFalse(Path(unmerged['worktree']).exists())

    def test_foreign_task_lease_branch_and_reused_slot_preserved(self):
        foreign = self.acquire('agent/foreign')
        local = self.acquire('agent/local')
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE worktree_leases SET task_ref=? WHERE lease_id=?', ('org/repo#2', foreign['lease_id']))
            # A released historical lease must not remove a path/branch now owned elsewhere.
            conn.execute("UPDATE worktree_leases SET worktree_path=?,branch=?,status='released' WHERE lease_id=?",
                         (foreign['worktree'], foreign['branch'], local['lease_id']))
        result = self.cleanup()
        self.assertTrue(result['worktree_cleanup']['warnings'])
        self.assertTrue(Path(foreign['worktree']).is_dir())
        self.assertTrue(self.branch_exists(foreign['branch']))

    def test_released_missing_directory_still_deletes_merged_branch(self):
        lease = self.acquire()
        self.request('worktree.release', {'lease_id': lease['lease_id']})
        self.assertFalse(Path(lease['worktree']).exists())
        self.assertTrue(self.branch_exists(lease['branch']))
        self.assertEqual(self.cleanup()['worktree_cleanup']['warnings'], [])
        self.assertFalse(self.branch_exists(lease['branch']))
        before = self.audits()
        self.cleanup()
        self.assertEqual(self.audits(), before)

    def test_invisible_registered_lease_is_not_stale_and_other_host_admin_unchanged(self):
        lease = self.acquire()
        admin = Path(self.git('rev-parse', '--absolute-git-dir', cwd=Path(lease['worktree'])))
        external = self.root / 'external'
        self.git('worktree', 'add', '-b', 'host/external', str(external), 'main')
        external_admin = Path(self.git('rev-parse', '--absolute-git-dir', cwd=external))
        (external_admin / 'gitdir').write_text(str(self.root / 'invisible/external/.git') + '\n')
        snapshot = {p.relative_to(external_admin): p.read_bytes() for p in external_admin.rglob('*') if p.is_file()}
        shutil.rmtree(lease['worktree'])
        result = self.cleanup()
        self.assertEqual(result['worktree_cleanup']['warnings'][0]['reason'], 'worktree_not_visible')
        self.assertTrue(admin.is_dir())
        self.assertTrue(self.branch_exists(lease['branch']))
        self.assertEqual({p.relative_to(external_admin): p.read_bytes() for p in external_admin.rglob('*') if p.is_file()}, snapshot)

    def test_cleanup_preserves_unrelated_invisible_host_admin(self):
        lease = self.acquire()
        external = self.root / 'external'
        self.git('worktree', 'add', '-b', 'host/external', str(external), 'main')
        admin = Path(self.git('rev-parse', '--absolute-git-dir', cwd=external))
        (admin / 'gitdir').write_text(str(self.root / 'invisible/.git') + '\n')
        snapshot = {p.relative_to(admin): p.read_bytes() for p in admin.rglob('*') if p.is_file()}
        self.assertEqual(self.cleanup()['worktree_cleanup']['warnings'], [])
        self.assertFalse(Path(lease['worktree']).exists())
        self.assertEqual({p.relative_to(admin): p.read_bytes() for p in admin.rglob('*') if p.is_file()}, snapshot)

    def test_no_native_terminal_no_cleanup_and_public_api_denied(self):
        lease = self.acquire()
        with mock.patch('bridge.issue_tree.api', return_value={'state': 'open'}), \
                mock.patch.object(daemon, '_git_helper') as helper:
            self.assertEqual(self.cleanup(terminal=False)['status'], 'skipped')
            helper.assert_not_called()
        response = self.request('worktree.cleanup_terminal', {'lease_id': lease['lease_id']})
        self.assertEqual(response['error_code'], 'unknown_action')
        self.assertTrue(Path(lease['worktree']).exists())

    def test_terminal_operator_entry_also_cleans_and_helper_failure_keeps_fence(self):
        lease = self.acquire()
        def helper_call(action, params):
            response = self.helper(action, params)
            if response['status'] != 'ok':
                raise daemon.Error(response['error_code'])
            return response['result']
        with self.fixture_operator(), mock.patch('bridge.issue_tree.api', return_value={'state': 'closed'}), \
                mock.patch.object(daemon, '_git_helper', side_effect=helper_call):
            result = owner.terminal(self.path, {'task_ref': TASK})
        self.assertEqual(result['worktree_cleanup']['warnings'], [])
        self.assertFalse(Path(lease['worktree']).exists())

    def test_helper_failure_never_rolls_back_terminal_or_fence(self):
        self.acquire()
        task_lifecycle.observe(self.path, TASK, 'closed')
        with self.fixture_operator(), mock.patch.object(daemon, '_git_helper', side_effect=daemon.Error('helper_unavailable')):
            result = owner.cleanup_terminal(self.path, {'task_refs': [TASK]})['tasks'][0]
        self.assertEqual(result['status'], 'stopped')
        self.assertEqual(result['worktree_cleanup']['warnings'][0]['reason'], 'helper_unavailable')
        with closing(journal.connect(self.path)) as conn:
            self.assertTrue(task_lifecycle.terminal(conn, TASK))
            self.assertEqual(conn.execute('SELECT status FROM owner_slots').fetchone()[0], 'stopped')

    def squash(self):
        lease, head = self.changed()
        self.git('merge', '--squash', lease['branch'])
        self.git('commit', '-m', 'squashed change')
        merged = self.git('rev-parse', 'HEAD')
        self.git('update-ref', 'refs/remotes/origin/main', merged)
        config = json.loads(self.config.read_text())
        config['repos']['test']['remote_repo'] = 'org/repo'
        self.config.write_text(json.dumps(config))
        with journal.transaction(self.path) as conn:
            conn.execute('INSERT INTO reviews(repo,pr,task_ref,repository_root,worktree,reviewed_head,state,round,blocked,created_at,updated_at) '
                         'VALUES (?,?,?,?,?,?,?,1,0,1,1)',
                         ('org/repo', 7, TASK, str(self.repo), lease['worktree'], head, 'merged'))
        return lease, head, merged

    def test_squash_requires_trusted_bound_merged_pr_ancestry_evidence(self):
        lease, head, merged = self.squash()
        with mock.patch('bridge.issue_tree.api', return_value={'number': 7, 'merged': True,
                'head': {'ref': lease['branch'], 'sha': head, 'repo': {'full_name': 'org/repo'}},
                'base': {'ref': 'main', 'repo': {'full_name': 'org/repo'}},
                'merge_commit_sha': merged}) as api:
            result = self.cleanup()
        self.assertEqual(result['worktree_cleanup']['warnings'], [])
        self.assertFalse(Path(lease['worktree']).exists())
        self.assertFalse(self.branch_exists(lease['branch']))
        api.assert_called_once()
        self.assertEqual(api.call_args.args[0], 'repos/org/repo/pulls/7')
        audit = json.loads(self.audits()[0][1])
        self.assertEqual(audit['merged_pr'], {'repo': 'org/repo', 'pr': 7})
        self.assertEqual(audit['merged_oid'], merged)
        self.assertEqual(audit['integration_oid'], merged)

    def test_same_tree_without_trusted_merge_evidence_is_retained(self):
        lease, head, merged = self.squash()
        with mock.patch('bridge.issue_tree.api', return_value={'number': 7, 'merged': False}):
            result = self.cleanup()
        self.assertEqual(result['worktree_cleanup']['warnings'][0]['reason'], 'branch_not_merged')
        self.assertTrue(Path(lease['worktree']).exists())
        self.assertTrue(self.branch_exists(lease['branch']))

    def test_squash_released_review_uses_bound_author_operation(self):
        lease, head, merged = self.squash()
        # Mirror a review prepared after release: worktree is absent from review,
        # but its author operation proves the immutable lease binding.
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE operations SET lease_id=? WHERE operation_id='worker-op'", (lease['lease_id'],))
            conn.execute("UPDATE worktree_leases SET operation_id='worker-op' WHERE lease_id=?", (lease['lease_id'],))
            conn.execute("UPDATE reviews SET worktree=NULL,resolver_evidence_json=?",
                         ('{"review_author_operation_id":"worker-op"}',))
        self.request('worktree.release', {'lease_id': lease['lease_id']})
        with mock.patch('bridge.issue_tree.api', return_value={'number': 7, 'merged': True,
                'head': {'ref': lease['branch'], 'sha': head, 'repo': {'full_name': 'org/repo'}},
                'base': {'ref': 'main', 'repo': {'full_name': 'org/repo'}},
                'merge_commit_sha': merged}):
            result = self.cleanup()
        self.assertEqual(result['worktree_cleanup']['warnings'], [])
        self.assertFalse(self.branch_exists(lease['branch']))

    def test_squash_wrong_pr_binding_and_arbitrary_equal_tree_commit_retained(self):
        lease, head, merged = self.squash()
        unrelated = self.git('commit-tree', self.git('rev-parse', 'HEAD^{tree}'), input='unrelated same tree\n')
        trusted = {'number': 7, 'merged': True, 'head': {'ref': lease['branch'], 'sha': head, 'repo': {'full_name': 'org/repo'}},
                   'base': {'ref': 'main', 'repo': {'full_name': 'org/repo'}}, 'merge_commit_sha': merged}
        for updates in ({'head': {'ref': 'agent/foreign', 'sha': head}},
                        {'head': {'ref': lease['branch'], 'sha': self.base}},
                        {'base': {'ref': 'main', 'repo': {'full_name': 'org/foreign'}}},
                        {'merge_commit_sha': unrelated}):
            with self.subTest(updates=updates), mock.patch('bridge.issue_tree.api', return_value={**trusted, **updates}):
                result = self.cleanup()
            self.assertTrue(result['worktree_cleanup']['warnings'])
            self.assertTrue(Path(lease['worktree']).is_dir())
            self.assertTrue(self.branch_exists(lease['branch']))

    def test_locked_and_branch_switched_worktrees_are_preserved(self):
        locked = self.acquire('agent/locked')
        switched = self.acquire('agent/switched')
        self.git('worktree', 'lock', locked['worktree'])
        self.git('checkout', '-b', 'host/switched', cwd=Path(switched['worktree']))
        result = self.cleanup()
        self.assertEqual({w['reason'] for w in result['worktree_cleanup']['warnings']},
                         {'worktree_locked', 'branch_mismatch'})
        self.assertTrue(Path(locked['worktree']).is_dir())
        self.assertTrue(Path(switched['worktree']).is_dir())

    def test_active_missing_unregistered_path_branch_is_recovered(self):
        lease = self.acquire()
        self.git('worktree', 'remove', lease['worktree'])
        self.assertEqual(self.cleanup()['worktree_cleanup']['warnings'], [])
        self.assertFalse(self.branch_exists(lease['branch']))

    def test_pool_release_detached_clean_slot_is_removed(self):
        config = json.loads(self.config.read_text())
        config['repos']['test'].update(kind='monorepo_pool', max_slots=1, min_free_gb=0)
        self.config.write_text(json.dumps(config))
        lease = self.acquire()
        self.request('worktree.release', {'lease_id': lease['lease_id']})
        self.assertTrue(Path(lease['worktree']).is_dir())
        self.assertEqual(self.cleanup()['worktree_cleanup']['warnings'], [])
        self.assertFalse(Path(lease['worktree']).exists())
        self.assertFalse(self.branch_exists(lease['branch']))

    def pool_reuse_after_cleanup_snapshot(self, acquire_first):
        config = json.loads(self.config.read_text())
        config['repos']['test'].update(kind='monorepo_pool', max_slots=1, min_free_gb=0)
        self.config.write_text(json.dumps(config))
        lease = self.acquire('agent/task-a')
        self.assertEqual(self.request('worktree.release', {'lease_id': lease['lease_id']})['status'], 'ok')
        task_lifecycle.observe(self.path, TASK, 'closed')
        responses = {}

        def after_snapshot(action, params):
            self.assertEqual(action, 'worktree.cleanup_terminal')
            # A has passed the registry conflict snapshot. A fresh core process
            # now creates B's real intent; only helper transport is controlled.
            code = '''
import json, sys
from unittest import mock
from bridge import bridge_daemon as daemon
def helper(action, params):
    print(json.dumps({'action': action, 'params': params}), flush=True)
    response = json.loads(sys.stdin.readline())
    if response['status'] != 'ok':
        raise daemon.Error(response['error_code'])
    return response['result']
with mock.patch.object(daemon, '_git_helper', side_effect=helper):
    result = daemon.managed_git(sys.argv[1], 'worktree.acquire',
        {'repo_id': 'test', 'branch': 'agent/task-b', 'work_item_id': 'item-b', 'base_ref': 'main'},
        {'kind': 'owner', 'task_ref': 'org/repo#2', 'owner_epoch': 1})
print(json.dumps(result), flush=True)
'''
            child = subprocess.Popen([sys.executable, '-c', code, str(self.path)],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            def stop():
                if child.poll() is None:
                    child.kill()
                child.communicate(timeout=5)
            self.addCleanup(stop)
            self.assertTrue(select.select([child.stdout], [], [], 5)[0], 'B did not journal intent')
            request = json.loads(child.stdout.readline())
            self.assertEqual(request['action'], 'worktree.acquire')
            with closing(journal.connect(self.path)) as conn:
                intent = dict(conn.execute('SELECT * FROM worktree_leases WHERE lease_id=?',
                    (request['params']['lease_id'],)).fetchone())
            self.assertEqual((intent['status'], intent['task_ref'], intent['worktree_path']),
                             ('intent', 'org/repo#2', lease['worktree']))
            if acquire_first:
                responses['acquire'] = self.helper(request['action'], request['params'])
            responses['cleanup'] = self.helper(action, params)
            if not acquire_first:
                self.assertFalse(Path(lease['worktree']).exists())
                responses['acquire'] = self.helper(request['action'], request['params'])
            self.assertEqual(responses['acquire']['status'], 'ok', responses['acquire'])
            stdout, stderr = child.communicate(json.dumps(responses['acquire']) + '\n', timeout=10)
            self.assertEqual(child.returncode, 0, stderr)
            responses['lease_b'] = json.loads(stdout)
            if responses['cleanup']['status'] != 'ok':
                raise daemon.Error(responses['cleanup']['error_code'])
            return responses['cleanup']['result']

        with self.fixture_operator(), mock.patch.object(daemon, '_git_helper', side_effect=after_snapshot), \
                mock.patch.object(subprocess, 'run', wraps=subprocess.run) as run:
            result = daemon.cleanup_terminal_worktrees(self.path, TASK)
        lease_b = responses['lease_b']
        self.assertEqual(lease_b['worktree'], lease['worktree'])
        self.assertEqual(lease_b['slot_reused'], acquire_first)
        self.assertEqual(self.git('symbolic-ref', '--short', 'HEAD', cwd=Path(lease_b['worktree'])),
                         'agent/task-b')
        self.assertEqual(self.git('rev-parse', 'HEAD', cwd=Path(lease_b['worktree'])), self.base)
        self.assertTrue(self.branch_exists('agent/task-b'))
        with closing(journal.connect(self.path)) as conn:
            self.assertEqual(conn.execute('SELECT status FROM worktree_leases WHERE lease_id=?',
                (lease_b['lease_id'],)).fetchone()[0], 'active')
        removes = [call.args[0] for call in run.call_args_list if 'remove' in call.args[0]]
        if acquire_first:
            self.assertEqual(responses['cleanup']['error_code'], 'branch_mismatch')
            self.assertEqual(result['warnings'][0]['reason'], 'branch_mismatch')
            self.assertTrue(self.branch_exists(lease['branch']))
            self.assertEqual(removes, [])
        else:
            self.assertEqual(result['warnings'], [])
            self.assertTrue(responses['cleanup']['result']['worktree_removed'])
            self.assertFalse(self.branch_exists(lease['branch']))
            self.assertEqual(len(removes), 1)

    def test_pool_cleanup_before_late_acquire_creates_new_slot(self):
        self.pool_reuse_after_cleanup_snapshot(acquire_first=False)

    def test_pool_late_acquire_before_cleanup_preserves_other_task(self):
        self.pool_reuse_after_cleanup_snapshot(acquire_first=True)

    def test_known_cleanup_refusals_keep_reason_and_actionable_message(self):
        lease = self.acquire()
        task_lifecycle.observe(self.path, TASK, 'closed')
        for reason, guidance in (('lease_mismatch', 'resolve ownership'),
                                 ('branch_mismatch', 'current owner'),
                                 ('cas_conflict', 'HEAD changed'),
                                 ('worktree_mismatch', 'repository configuration')):
            with self.subTest(reason=reason), self.fixture_operator(), \
                    mock.patch.object(daemon, '_git_helper', side_effect=daemon.Error(reason)):
                warning = daemon.cleanup_terminal_worktrees(self.path, TASK)['warnings'][0]
                self.assertEqual(warning['reason'], reason)
                self.assertIn(guidance, warning['message'])
                self.assertIn('retrying cleanup-terminal', warning['message'])
                self.assertTrue(Path(lease['worktree']).is_dir())
                self.assertTrue(self.branch_exists(lease['branch']))
        self.assertEqual({json.loads(payload)['reason'] for kind, payload in self.audits()
                          if kind == 'terminal_worktree_warning'},
                         {'lease_mismatch', 'branch_mismatch', 'cas_conflict', 'worktree_mismatch'})

    def test_tracked_staged_and_untracked_dirty_files_are_never_removed(self):
        (self.repo / '.gitignore').write_text('ignored-output\n')
        self.git('add', '.gitignore')
        self.git('commit', '-m', 'ignore generated output')
        lease = self.acquire()
        work = Path(lease['worktree'])
        for kind in ('tracked', 'staged', 'untracked'):
            with self.subTest(kind=kind):
                target = work / ('untracked-output' if kind == 'untracked' else 'file')
                target.write_text('keep unsaved data\n')
                if kind == 'staged':
                    self.git('add', 'file', cwd=work)
                result = self.cleanup()
                self.assertEqual(result['worktree_cleanup']['warnings'][0]['reason'], 'worktree_dirty')
                self.assertEqual(target.read_text(), 'keep unsaved data\n')
                self.assertTrue(self.branch_exists(lease['branch']))
                if kind != 'untracked':
                    self.git('reset', 'HEAD', '--', 'file', cwd=work)
                    self.git('checkout', '--', 'file', cwd=work)


    def test_origin_contains_tip_with_local_main_stale(self):
        lease, tip = self.changed()
        config_before = (self.repo / '.git/config').read_bytes()
        self.git('update-ref', 'refs/remotes/origin/main', tip)
        result = self.cleanup()
        self.assertEqual(result['worktree_cleanup']['warnings'], [])
        self.assertFalse(self.branch_exists(lease['branch']))
        self.assertFalse(Path(lease['worktree']).exists())
        self.assertEqual(self.git('rev-parse', 'main'), self.base)
        self.assertEqual((self.repo / '.git/config').read_bytes(), config_before)
        audit = json.loads(self.audits()[0][1])
        self.assertEqual(audit['integration_ref'], 'refs/remotes/origin/main')
        self.assertEqual(audit['integration_oid'], tip)

    def test_local_main_private_ahead_is_not_merge_evidence(self):
        lease, tip = self.changed()
        self.git('merge', '--ff-only', lease['branch'])
        result = self.cleanup()
        self.assertEqual(result['worktree_cleanup']['warnings'][0]['reason'], 'branch_not_merged')
        self.assertTrue(self.branch_exists(lease['branch']))
        self.assertTrue(Path(lease['worktree']).exists())
        self.assertEqual(self.git('rev-parse', 'main'), tip)
        self.assertEqual(self.git('rev-parse', 'origin/main'), self.base)

    def test_missing_origin_tracking_ref_is_retained_with_explicit_warning(self):
        lease = self.acquire()
        self.git('update-ref', '-d', 'refs/remotes/origin/main')
        result = self.cleanup()
        warning = result['worktree_cleanup']['warnings'][0]
        self.assertEqual(warning['reason'], 'integration_ref_missing')
        self.assertIn('tracking ref', warning['message'])
        self.assertTrue(Path(lease['worktree']).exists())
        self.assertTrue(self.branch_exists(lease['branch']))

    def test_ignored_cache_does_not_block_git_clean_cleanup(self):
        (self.repo / '.gitignore').write_text('cache/\n__pycache__/\nstate/\nlogs/\n')
        self.git('add', '.gitignore')
        self.git('commit', '-m', 'ignore generated files')
        self.git('update-ref', 'refs/remotes/origin/main', 'HEAD')
        lease = self.acquire()
        work = Path(lease['worktree'])
        for folder in ('cache', '__pycache__', 'state', 'logs'):
            (work / folder).mkdir()
            (work / folder / 'generated').write_text('reproducible')
        self.assertEqual(self.git('status', '--porcelain', cwd=work), '')
        result = self.cleanup()
        self.assertEqual(result['worktree_cleanup']['warnings'], [])
        self.assertFalse(work.exists())
        self.assertFalse(self.branch_exists(lease['branch']))

    def integrated_squash(self):
        # #60: Worker lease tip remains old; integration PR head has two parents,
        # and the squash commit includes base advancement and integration fixes.
        lease, tip = self.changed('agent/issue-60-owner-review')
        (self.repo / 'base-advance').write_text('base advanced')
        self.git('add', 'base-advance')
        self.git('commit', '-m', 'base advancement')
        advanced = self.git('rev-parse', 'HEAD')
        tree = self.git('rev-parse', tip + '^{tree}')
        pr_head = self.git('commit-tree', tree, '-p', advanced, '-p', tip, input='integration head\n')
        merged_tree = self.git('rev-parse', advanced + '^{tree}')
        merged = self.git('commit-tree', merged_tree, '-p', advanced, input='PR61 squash\n')
        self.git('update-ref', 'refs/remotes/origin/main', merged)
        config = json.loads(self.config.read_text())
        config['repos']['test']['remote_repo'] = 'org/repo'
        self.config.write_text(json.dumps(config))
        with closing(journal.connect(self.path)) as conn:
            self.assertEqual(conn.execute('SELECT new_oid FROM worktree_leases').fetchone()[0], tip)
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM reviews').fetchone()[0], 0)
        pull = {'number': 61, 'state': 'closed', 'merged': True, 'merged_at': '2026-11-23',
                'head': {'ref': lease['branch'], 'sha': pr_head, 'repo': {'full_name': 'org/repo'}},
                'base': {'ref': 'main', 'repo': {'full_name': 'org/repo'}}, 'merge_commit_sha': merged}
        return lease, tip, pr_head, merged, pull

    def pull_api(self, pull):
        def api(endpoint, **kwargs):
            if '?' in endpoint:
                return [pull]
            self.assertEqual(endpoint, 'repos/org/repo/pulls/61')
            return pull
        return api

    def test_e5c_unmanaged_review_descendant_pr_head_and_squash_cleanup(self):
        lease, tip, pr_head, merged, pull = self.integrated_squash()
        with mock.patch('bridge.issue_tree.api', side_effect=self.pull_api(pull)) as api:
            result = self.cleanup()
        self.assertEqual(result['worktree_cleanup']['warnings'], [])
        self.assertFalse(Path(lease['worktree']).exists())
        self.assertFalse(self.branch_exists(lease['branch']))
        from urllib.parse import parse_qs, urlsplit
        query = parse_qs(urlsplit(api.call_args_list[0].args[0]).query)
        self.assertEqual(query, {'state': ['closed'], 'head': ['org:' + lease['branch']],
                                 'base': ['main'], 'per_page': ['30']})
        self.assertEqual(api.call_count, 2)
        audit = json.loads(self.audits()[0][1])
        self.assertEqual(audit['merged_pr'], {'repo': 'org/repo', 'pr': 61})
        self.assertEqual(audit['head_oid'], tip)
        self.assertEqual(audit['pr_head_oid'], pr_head)
        self.assertEqual(audit['merged_oid'], merged)
        self.assertEqual(audit['integration_oid'], merged)
        self.assertEqual(audit['merge_evidence'], 'verified_merged_pr_ancestry')

    def test_e5c_untrusted_or_unprovable_pull_is_retained(self):
        lease, tip, pr_head, merged, pull = self.integrated_squash()
        unrelated = self.git('commit-tree', self.git('rev-parse', tip + '^{tree}'), input='unrelated\n')
        cases = {
            'unmerged': {'merged': False, 'merged_at': None},
            'wrong_head_repo': {'head': {**pull['head'], 'repo': {'full_name': 'other/repo'}}},
            'wrong_head_ref': {'head': {**pull['head'], 'ref': 'agent/other'}},
            'wrong_base_repo': {'base': {**pull['base'], 'repo': {'full_name': 'other/repo'}}},
            'wrong_base_ref': {'base': {**pull['base'], 'ref': 'develop'}},
            'tip_not_in_pr_head': {'head': {**pull['head'], 'sha': unrelated}},
            'merge_not_in_origin': {'merge_commit_sha': unrelated},
            'missing_head_object': {'head': {**pull['head'], 'sha': 'a' * 40}},
            'missing_merge_object': {'merge_commit_sha': 'b' * 40},
        }
        for name, updates in cases.items():
            candidate = {**pull, **updates}
            with self.subTest(name=name), mock.patch('bridge.issue_tree.api', side_effect=self.pull_api(candidate)):
                result = self.cleanup()
                self.assertEqual(result['worktree_cleanup']['warnings'][0]['reason'], 'branch_not_merged')
                self.assertTrue(Path(lease['worktree']).exists())
                self.assertTrue(self.branch_exists(lease['branch']))
        self.assertFalse(any(kind == 'terminal_worktree_cleanup' for kind, _ in self.audits()))


    def test_e5c_pull_detail_must_independently_match_exact_bindings(self):
        lease, tip, pr_head, merged, pull = self.integrated_squash()
        changes = (
            {'merged': False},
            {'number': 62},
            {'head': {**pull['head'], 'sha': tip}},
            {'head': {**pull['head'], 'repo': {'full_name': 'foreign/repo'}}},
            {'head': {**pull['head'], 'ref': 'agent/foreign'}},
            {'base': {**pull['base'], 'repo': {'full_name': 'foreign/repo'}}},
            {'base': {**pull['base'], 'ref': 'other'}},
        )
        for updates in changes:
            with self.subTest(updates=updates), mock.patch('bridge.issue_tree.api',
                    side_effect=[[pull], {**pull, **updates}]) as api:
                result = self.cleanup()
                self.assertEqual(api.call_count, 2)
                self.assertEqual(result['worktree_cleanup']['warnings'][0]['reason'], 'branch_not_merged')
                self.assertTrue(self.branch_exists(lease['branch']))
                self.assertTrue(Path(lease['worktree']).exists())

    def test_proven_tip_delete_remains_compare_and_swap(self):
        lease, tip = self.changed()
        self.git('update-ref', 'refs/remotes/origin/main', tip)
        moved = self.git('commit-tree', self.git('rev-parse', tip + '^{tree}'),
                         '-p', tip, input='concurrent branch move\n')
        actual_run = subprocess.run
        def run(argv, **kwargs):
            result = actual_run(argv, **kwargs)
            if argv[-3:] == ['worktree', 'remove', lease['worktree']] and result.returncode == 0:
                self.git('update-ref', 'refs/heads/' + lease['branch'], moved, tip)
            return result
        with mock.patch.object(subprocess, 'run', side_effect=run):
            result = self.cleanup()
        self.assertTrue(result['worktree_cleanup']['warnings'])
        self.assertEqual(self.git('rev-parse', lease['branch']), moved)
        self.assertFalse(Path(lease['worktree']).exists())
        self.assertFalse(any(kind == 'terminal_worktree_cleanup' for kind, _ in self.audits()))
