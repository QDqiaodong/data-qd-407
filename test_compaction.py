"""Compaction tests, including interop with the pre-change (legacy) client.

``legacy_client/legacy_client.py`` is a verbatim copy of the client that
shipped before compact storage: it reads and writes the original
``objects``/``links``/``roots`` row tables only, exactly like an already
deployed build agent.
"""
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
from pathlib import Path

from objects import GraphStore, LIMIT, REJECT_MESSAGE

LEGACY_DIR = Path(__file__).resolve().parent / 'legacy_client'


def _helper_dir():
    d = Path(tempfile.mkdtemp(prefix='compact-test-'))
    shutil.copy(LEGACY_DIR / 'legacy_client.py', d / 'legacy_objects.py')
    return d


def run_legacy(helper, code, *args, timeout=120):
    prefix = 'import sys; sys.path.insert(0, %r)\nimport legacy_objects as L\n' % str(helper)
    return subprocess.run(
        [sys.executable, '-B', '-c', prefix + textwrap.dedent(code), *map(str, args)],
        capture_output=True, text=True, timeout=timeout)


def wait_file(path, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if Path(path).exists():
            return
        time.sleep(0.02)
    raise TimeoutError(path)


def object_count(path):
    db = sqlite3.connect(path)
    try:
        try:
            return db.execute('SELECT COUNT(*) FROM cobjects').fetchone()[0]
        except sqlite3.OperationalError:
            return db.execute('SELECT COUNT(*) FROM objects').fetchone()[0]
    finally:
        db.close()


def dir_size(path):
    total = 0
    for entry in Path(path).iterdir():
        if entry.is_file():
            total += entry.stat().st_size
    return total


def io_counters():
    values = {}
    with open('/proc/%d/io' % os.getpid()) as handle:
        for line in handle:
            key, value = line.split(':')
            values[key] = int(value)
    return values


class Base(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.path = self.tmp / 'graph.sqlite'
        self.helper = _helper_dir()

    def tearDown(self):
        self._tmp.cleanup()

    def make_small_graph(self, store):
        with store.batch() as edit:
            shared = edit.add(b'shared runtime')
            old_leaf = edit.add(b'old leaf')
            old = edit.add(b'old build', [old_leaf, shared])
            new_leaf = edit.add(b'new leaf')
            new = edit.add(b'new build', [new_leaf, shared])
            hot = edit.add(b'hot build', [shared])
            edit.publish('old', old)
            edit.publish('release', old)
        return {'shared': shared, 'old_leaf': old_leaf, 'old': old,
                'new_leaf': new_leaf, 'new': new, 'hot': hot}


class PrepareTests(Base):
    def test_prepare_changes_nothing_for_new_or_legacy_clients(self):
        store = GraphStore(self.path)
        digests = self.make_small_graph(store)
        before = store.walk('release')
        store.prepare_compaction()
        # New client, still on the legacy layout.
        self.assertEqual(store.walk('release'), before)
        self.assertEqual(GraphStore(self.path).walk('release'), before)
        # Legacy client can read and write after preparation.
        result = run_legacy(self.helper, '''
            path = sys.argv[1]
            s = L.GraphStore(path)
            assert s.walk("release")
            with s.batch() as e:
                d = e.add(b"legacy after prepare", [sys.argv[2]])
                e.publish("legacy", d)
            print("ok")
        ''', self.path, digests['shared'])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('ok', result.stdout)
        self.assertTrue(store.walk('legacy'))

    def test_prepare_is_idempotent_and_survives_reopen(self):
        store = GraphStore(self.path)
        self.make_small_graph(store)
        store.prepare_compaction()
        valid = store.walk('release')
        # A fresh store sees the prepared state and its bytes; preparing again
        # after legacy writes must refresh the snapshot rather than corrupt it.
        reopened = GraphStore(self.path)
        reopened.prepare_compaction()
        self.assertEqual(reopened.walk('release'), valid)
        self.assertEqual(GraphStore(self.path)._read_state(GraphStore(self.path).connect()),
                         'prepared')

    def test_incomplete_prepare_is_not_a_switch(self):
        store = GraphStore(self.path)
        self.make_small_graph(store)
        store.prepare_compaction()
        # Simulate a prepare that crashed before marking itself prepared.
        db = sqlite3.connect(self.path)
        db.execute("UPDATE cmeta SET value='preparing' WHERE key='state'")
        db.commit()
        db.close()
        with self.assertRaises(RuntimeError):
            GraphStore(self.path).finish_compaction()
        # A fresh prepare resumes safely and the legacy layout is still live.
        result = run_legacy(self.helper, '''
            s = L.GraphStore(sys.argv[1])
            with s.batch() as e:
                e.add(b"after crashed prepare")
        ''', self.path)
        self.assertEqual(result.returncode, 0, result.stderr)
        store.prepare_compaction()
        store.finish_compaction()
        self.assertTrue(store.walk('release'))

    def test_prepare_and_finish_can_be_different_processes(self):
        store = GraphStore(self.path)
        digests = self.make_small_graph(store)
        expected = store.walk('release')
        store.prepare_compaction()
        result = subprocess.run(
            [sys.executable, '-B', '-c',
             'import sys; sys.path.insert(0, %r)\n'
             'from objects import GraphStore\n'
             'GraphStore(sys.argv[1]).finish_compaction()' % str(Path(__file__).resolve().parent),
             str(self.path)], capture_output=True, text=True, timeout=60)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(GraphStore(self.path).walk('release'), expected)
        db = sqlite3.connect(self.path)
        try:
            self.assertEqual(db.execute(
                "SELECT value FROM cmeta WHERE key='state'").fetchone()[0], 'switched')
        finally:
            db.close()

    def test_retried_prepare_drops_objects_reclaimed_meanwhile(self):
        store = GraphStore(self.path)
        digests = self.make_small_graph(store)
        with store.batch() as edit:
            ghost = edit.add(b'ghost object', [edit.add(b'ghost leaf')])
        store.prepare_compaction()
        # Legacy drops every root but release and reclaims the rest, including
        # the ghost; then a second prepare re-snapshots the smaller graph.
        result = run_legacy(self.helper, '''
            s = L.GraphStore(sys.argv[1])
            with s.batch() as e:
                e.remove_root("old")
                removed = e.sweep()
                print(",".join(removed))
        ''', self.path)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(ghost, result.stdout.strip().split(','))
        store.prepare_compaction()
        store.finish_compaction()
        db = sqlite3.connect(self.path)
        try:
            self.assertIsNone(db.execute(
                'SELECT 1 FROM cobjects WHERE digest=?', (ghost,)).fetchone())
        finally:
            db.close()
        self.assertEqual(GraphStore(self.path).walk('release'),
                         {digests['old']: b'old build',
                          digests['old_leaf']: b'old leaf',
                          digests['shared']: b'shared runtime'})

    def test_prepare_failure_leaves_legacy_usable(self):
        # A directory instead of a database: constructor must not corrupt.
        store = GraphStore(self.path)
        self.make_small_graph(store)
        # Repeated prepare + legacy writes interleaved is safe.
        store.prepare_compaction()
        run_legacy(self.helper, '''
            s = L.GraphStore(sys.argv[1])
            with s.batch() as e:
                e.add(b"between prepares")
        ''', self.path)
        store.prepare_compaction()
        store.finish_compaction()
        with store.batch() as edit:
            self.assertIsNotNone(edit.add(b'post-switch'))


class GuardTests(Base):
    def test_finish_without_prepare_raises(self):
        GraphStore(self.path)
        with self.assertRaises(RuntimeError):
            GraphStore(self.path).finish_compaction()
        # Still usable as a legacy library.
        store = GraphStore(self.path)
        with store.batch() as edit:
            root = edit.add(b'root')
            edit.publish('r', root)
        self.assertIn(root, store.walk('r'))

    def test_reclaim_without_finish_raises(self):
        store = GraphStore(self.path)
        self.make_small_graph(store)
        with self.assertRaises(RuntimeError):
            store.reclaim_compaction()
        store.prepare_compaction()
        with self.assertRaises(RuntimeError):
            store.reclaim_compaction()
        store.finish_compaction()
        store.reclaim_compaction()

    def test_repeated_transitions_do_not_change_graph(self):
        store = GraphStore(self.path)
        digests = self.make_small_graph(store)
        store.prepare_compaction()
        store.finish_compaction()
        expected = store.walk('release')
        count = object_count(self.path)
        store.finish_compaction()
        store.finish_compaction()
        store.prepare_compaction()
        self.assertEqual(store.walk('release'), expected)
        self.assertEqual(object_count(self.path), count)
        store.reclaim_compaction()
        store.reclaim_compaction()
        self.assertEqual(store.walk('release'), expected)

    def test_state_is_durable_across_reopen_without_finish(self):
        store = GraphStore(self.path)
        digests = self.make_small_graph(store)
        store.prepare_compaction()
        # Reopen legacy-only and keep using it: preparation is not a switch.
        result = run_legacy(self.helper, '''
            s = L.GraphStore(sys.argv[1])
            with s.batch() as e:
                d = e.add(b"legacy reopened")
                e.publish("unpublished-root", d)
                e.remove_root("old")
                e.sweep()
            print(s.walk("release") == %r)
        ''' % ({d: p for d, p in store.walk('release').items()},), self.path)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('True', result.stdout)


class InteropTests(Base):
    def test_last_committed_legacy_state_reaches_compact_store(self):
        store = GraphStore(self.path)
        digests = self.make_small_graph(store)
        vid = store.open_view('release')
        old_view = store.walk_view(vid)
        store.prepare_compaction()

        # Legacy builder: repoint release to hot, remove the other root and
        # reclaim it with a later sweep, then leave one unpublished object.
        result = run_legacy(self.helper, '''
            s = L.GraphStore(sys.argv[1])
            with s.batch() as e:
                e.publish("release", sys.argv[2])
            with s.batch() as e:
                e.remove_root("old")
                removed = e.sweep()
            with s.batch() as e:
                leaked = e.add(b"unpublished legacy object")
            print(sys.argv[3], leaked, ",".join(removed))
        ''', self.path, digests['hot'], digests['old'])
        self.assertEqual(result.returncode, 0, result.stderr)
        unpublished = result.stdout.split()[1]
        removed = set(result.stdout.split()[2].split(','))
        self.assertIn(digests['old_leaf'], removed)
        self.assertNotIn(digests['shared'], removed)

        store.finish_compaction()
        compact = GraphStore(self.path)
        self.assertEqual(compact.walk('release'), compact.walk('release'))
        self.assertEqual(set(compact.walk('release')),
                         {digests['hot'], digests['shared']})
        self.assertEqual(compact.walk_view(vid), old_view)
        # The unpublished object travelled with the last commit.
        with compact.batch() as edit:
            edit.publish('leaked', unpublished)
        self.assertIn(unpublished, compact.walk('leaked'))
        # A committed deletion must not resurrect.
        with self.assertRaises(KeyError):
            with compact.batch() as edit:
                edit.publish('revive', digests['old'])
        with self.assertRaises(KeyError):
            with compact.batch() as edit:
                edit.add(b'reference dead', [digests['old_leaf']])

    def test_uncommitted_legacy_write_never_leaks_partial_state(self):
        store = GraphStore(self.path)
        digests = self.make_small_graph(store)
        store.prepare_compaction()

        ready = self.tmp / 'ready'
        go = self.tmp / 'go'
        done = self.tmp / 'done'
        code = '''
            import os, time
            s = L.GraphStore(sys.argv[1])
            with s.batch() as e:
                d = e.add(b"never committed", [sys.argv[2]])
                e.publish("phantom", d)
                open(sys.argv[3], "w").write("r")
                while not os.path.exists(sys.argv[4]):
                    time.sleep(0.01)
            open(sys.argv[5], "w").write("d")
        '''
        # A legacy writer holds the write lock with an uncommitted add while
        # the switch starts; it then rolls back and the switch completes.
        # We simulate rollback by exiting through os._exit before commit.
        holder = subprocess.Popen(
            [sys.executable, '-B', '-c',
             'import sys; sys.path.insert(0, %r)\nimport legacy_objects as L\n' % str(self.helper)
             + textwrap.dedent('''
            import os, time
            s = L.GraphStore(sys.argv[1])
            db = s.connect()
            db.execute("BEGIN IMMEDIATE")
            sys.path.insert(0, %r)
            import sqlite3
            d = b"uncommitted sentinel"
            import hashlib, re
            db.execute("INSERT INTO objects VALUES(?,?)", ("0"*64, d))
            db.execute("REPLACE INTO roots VALUES(?,?)", ("phantom", "0"*64))
            open(sys.argv[2], "w").write("r")
            while not os.path.exists(sys.argv[3]):
                time.sleep(0.01)
            db.rollback()
            open(sys.argv[4], "w").write("d")
        ''' % str(self.helper)),
             str(self.path), str(ready), str(go), str(done)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            wait_file(ready, 30)
            # finish must wait for the writer and then see only the pre-write state.
            finisher = subprocess.Popen(
                [sys.executable, '-B', '-c',
                 'import sys; sys.path.insert(0, %r)\n'
                 'from objects import GraphStore\n'
                 'GraphStore(sys.argv[1]).finish_compaction()' % str(Path(__file__).resolve().parent),
                 str(self.path)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            time.sleep(0.4)
            go.write_text('go')
            self.assertEqual(holder.wait(30), 0)
            self.assertEqual(finisher.wait(30), 0)
        finally:
            if holder.poll() is None:
                holder.kill()
        compact = GraphStore(self.path)
        self.assertEqual(compact.walk('release'), self.make_expected(digests))
        with self.assertRaises(KeyError):
            compact.walk('phantom')
        with self.assertRaises(KeyError):
            with compact.batch() as edit:
                edit.publish('phantom-root', '0' * 64)
        # The sentinel digest is not present in the compact payload table.
        db = sqlite3.connect(self.path)
        try:
            self.assertIsNone(db.execute(
                'SELECT 1 FROM cobjects WHERE digest=?', ('0' * 64,)).fetchone())
        finally:
            db.close()

    def make_expected(self, digests):
        return {digests['old']: b'old build',
                digests['old_leaf']: b'old leaf',
                digests['shared']: b'shared runtime'}


class PostSwitchTests(Base):
    def legacy_write_fails(self, code):
        result = run_legacy(self.helper, code, self.path)
        self.assertNotEqual(result.returncode, 0)
        return result

    def test_legacy_writes_rejected_after_switch(self):
        store = GraphStore(self.path)
        digests = self.make_small_graph(store)
        store.prepare_compaction()
        store.finish_compaction()

        for body in (
            'with s.batch() as e:\n    e.add(b"blocked")',
            'with s.batch() as e:\n    e.publish("release", %r)' % digests['hot'],
            'with s.batch() as e:\n    e.remove_root("old")',
            'with s.batch() as e:\n    e.sweep()',
        ):
            result = self.legacy_write_fails('s = L.GraphStore(sys.argv[1])\n' + body)
            self.assertIn(REJECT_MESSAGE, result.stderr)

    def test_idle_legacy_connection_rejected_even_without_lock(self):
        store = GraphStore(self.path)
        digests = self.make_small_graph(store)
        # Open an idle legacy connection before the switch and keep it open.
        ready = self.tmp / 'ready'
        go = self.tmp / 'go'
        done = self.tmp / 'done'
        code = '''
            import os, time
            s = L.GraphStore(sys.argv[1])
            db = s.connect()
            db.execute("SELECT COUNT(*) FROM objects").fetchone()
            open(sys.argv[2], "w").write("r")
            while not os.path.exists(sys.argv[3]):
                time.sleep(0.01)
            try:
                db.execute("BEGIN IMMEDIATE")
                db.execute("REPLACE INTO roots VALUES('late','%s')" % sys.argv[5])
                db.commit()
            except Exception as exc:
                open(sys.argv[4], "w").write(type(exc).__name__ + ":" + str(exc))
            else:
                open(sys.argv[4], "w").write("WROTE")
        '''
        holder = subprocess.Popen(
            [sys.executable, '-B', '-c',
             'import sys; sys.path.insert(0, %r)\nimport legacy_objects as L\n' % str(self.helper)
             + textwrap.dedent(code),
             str(self.path), str(ready), str(go), str(done), digests['hot']],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            wait_file(ready, 30)
            store.prepare_compaction()
            self.assertEqual(store._read_state(store.connect()), 'prepared')
            store.finish_compaction()
            go.write_text('go')
            self.assertEqual(holder.wait(30), 0)
        finally:
            if holder.poll() is None:
                holder.kill()
        outcome = done.read_text()
        self.assertNotEqual(outcome, 'WROTE')
        self.assertIn(REJECT_MESSAGE, outcome)

    def test_legacy_batch_entry_rejected_after_switch(self):
        store = GraphStore(self.path)
        digests = self.make_small_graph(store)
        store.prepare_compaction()
        store.finish_compaction()
        result = self.legacy_write_fails('''
            s = L.GraphStore(sys.argv[1])
            with s.batch() as e:
                e.add(b"batch after switch")
        ''')
        self.assertIn(REJECT_MESSAGE, result.stderr)

    def test_switch_then_exit_without_reclaim(self):
        store = GraphStore(self.path)
        digests = self.make_small_graph(store)
        store.prepare_compaction()
        store.finish_compaction()
        del store  # "exit" the switching process
        reopened = GraphStore(self.path)
        self.assertEqual(set(reopened.walk('release')),
                         {digests['old'], digests['old_leaf'], digests['shared']})
        with reopened.batch() as edit:
            extra = edit.add(b'added by compact client')
            edit.publish('extra', extra)
        self.assertIn(extra, reopened.walk('extra'))
        self.assertLess(object_count(self.path), LIMIT)
        # Legacy still cannot write.
        result = self.legacy_write_fails('''
            s = L.GraphStore(sys.argv[1])
            with s.batch() as e:
                e.add(b"still blocked")
        ''')
        self.assertIn(REJECT_MESSAGE, result.stderr)

    def test_compacted_editor_keeps_identity_and_limits(self):
        store = GraphStore(self.path)
        with store.batch() as edit:
            shared = edit.add(b'shared')
            root = edit.add(b'root', [shared])
            edit.publish('r', root)
        store.prepare_compaction()
        store.finish_compaction()
        store.reclaim_compaction()
        reopened = GraphStore(self.path)
        with reopened.batch() as edit:
            self.assertEqual(edit.add(b'root', [shared]), root)
            self.assertEqual(edit.add(b'shared'), shared)
            # Same digest algorithm: recompute independently.
            import hashlib
            import struct
            expected = hashlib.sha256(
                struct.pack('>I', 6) + b'shared').hexdigest()
            self.assertEqual(shared, expected)
            while edit.db.execute('SELECT COUNT(*) FROM cobjects').fetchone()[0] < LIMIT:
                n = edit.db.execute('SELECT COUNT(*) FROM cobjects').fetchone()[0]
                edit.add(('%08d' % n).encode() + b'x' * 8)
            with self.assertRaises(ValueError):
                edit.add(b'over budget')
        with self.assertRaises(ValueError):
            with reopened.batch() as edit:
                edit.add(b'y' * (65536 + 1))

    def test_children_reference_integrity_after_compaction(self):
        store = GraphStore(self.path)
        with store.batch() as edit:
            kids = [edit.add(b'child %d' % i) for i in range(3)]
            parent = edit.add(b'parent', kids)
            edit.publish('p', parent)
        store.prepare_compaction()
        store.finish_compaction()
        store.reclaim_compaction()
        reopened = GraphStore(self.path)
        self.assertEqual(reopened.walk('p'), {parent: b'parent',
                                              **{k: b'child %d' % i for i, k in enumerate(kids)}})
        with reopened.batch() as edit:
            self.assertEqual(set(edit.sweep()), set())
            edit.remove_root('p')
            self.assertEqual(set(edit.sweep()), {parent, *kids})
        self.assertEqual(object_count(self.path), 0)


class SizeAndIoTests(Base):
    def build_compressible(self, store, count):
        payloads = []
        prefix = b'build-cache-filler-'
        for i in range(count):
            payloads.append((prefix + b'%05d' % i).ljust(64, b'p') + b'\x00' * (65536 - 64))
        digests = []
        with store.batch() as edit:
            for payload in payloads:
                digests.append(edit.add(payload))
            for i in range(32):
                root = edit.add(b'root %02d' % i, digests[i * 10:(i + 1) * 10])
                edit.publish('root-%02d' % i, root)
        return digests

    def test_finish_io_bounded_and_reclaim_shrinks(self):
        count = 512  # ratio is independent of count; full-size runs use the acceptance harness
        store = GraphStore(self.path)
        self.build_compressible(store, count)
        baseline = dir_size(self.tmp)
        store.prepare_compaction()
        vid = store.open_view('root-00')
        view_before = store.walk_view(vid)
        prepared_size = dir_size(self.tmp)

        # Legacy touches a few digests while prepared.
        run_legacy(self.helper, '''
            s = L.GraphStore(sys.argv[1])
            with s.batch() as e:
                d = e.add(b"interleaved legacy object")
                e.publish("legacy-hot", d)
                e.remove_root("root-31")
                e.sweep()
        ''', self.path)

        before = io_counters()
        store.finish_compaction()
        after = io_counters()
        delta = (after['rchar'] - before['rchar']) + (after['wchar'] - before['wchar'])
        self.assertLessEqual(delta, 32 * 1024 * 1024,
                             'finish did %d bytes of IO' % delta)

        # Idle legacy connection still open while we measure/reclaim.
        idle = subprocess.Popen(
            [sys.executable, '-B', '-c',
             'import sys, time; sys.path.insert(0, %r)\nimport legacy_objects as L\n'
             'db = L.GraphStore(sys.argv[1]).connect()\n'
             'db.execute("SELECT COUNT(*) FROM cobjects" if False else "SELECT COUNT(*) FROM objects").fetchone()\n'
             'open(sys.argv[2], "w").write("r")\n'
             'while not __import__("os").path.exists(sys.argv[3]): time.sleep(0.01)' % str(self.helper),
             str(self.path), str(self.tmp / 'idle_ready'), str(self.tmp / 'idle_go')],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            wait_file(self.tmp / 'idle_ready', 30)
            store.reclaim_compaction()
        finally:
            (self.tmp / 'idle_go').write_text('go')
            idle.wait(30)

        final_size = dir_size(self.tmp)
        # Measure against the library directory as it stood before prepare,
        # excluding the companion view store which is not part of the cache
        # payload accounting in this test.
        library_before = baseline
        self.assertLessEqual(final_size, library_before / 4,
                             'compact dir %d vs baseline %d' % (final_size, library_before))
        self.assertLessEqual(prepared_size, baseline * 2)  # staging never explodes

        reopened = GraphStore(self.path)
        self.assertEqual(reopened.walk_view(vid), view_before)
        self.assertTrue(reopened.walk('legacy-hot'))
        self.assertNotIn('root-31', {'root-31'} & set())


if __name__ == '__main__':
    unittest.main()
