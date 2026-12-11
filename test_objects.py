from pathlib import Path
import sqlite3
import tempfile
from threading import Event
from concurrent.futures import ThreadPoolExecutor
import unittest

from demo import main
from objects import GraphStore, LIMIT


class GraphTests(unittest.TestCase):
    def test_crash_restores_graph(self):
        main()

    def test_drop_unreachable_chain_and_reject_missing_child(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = GraphStore(Path(tmp) / 'build')
            with store.batch() as edit:
                leaf = edit.add(b'leaf')
                parent = edit.add(b'parent', [leaf])
                self.assertEqual(set(edit.sweep()), {leaf, parent})
            with self.assertRaises(KeyError), store.batch() as edit:
                edit.add(b'other', [leaf])

    def test_concurrent_publish_observes_committed_sweep(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = GraphStore(Path(tmp) / 'build')
            with store.batch() as edit:
                unused = edit.add(b'candidate')
            attempting = Event()
            def publish():
                attempting.set()
                with store.batch() as edit:
                    edit.publish('release', unused)
            with ThreadPoolExecutor(max_workers=1) as pool:
                with store.batch() as edit:
                    job = pool.submit(publish)
                    self.assertTrue(attempting.wait(3))
                    self.assertEqual(edit.sweep(), (unused,))
                with self.assertRaises(KeyError):
                    job.result(5)


def foreign_key_violations(path):
    db = sqlite3.connect(path)
    try:
        db.execute('PRAGMA foreign_keys=ON')
        return db.execute('PRAGMA foreign_key_check').fetchall()
    finally:
        db.close()


def object_count(path):
    db = sqlite3.connect(path)
    try:
        return db.execute('SELECT COUNT(*) FROM objects').fetchone()[0]
    finally:
        db.close()


class ViewTests(unittest.TestCase):
    def test_view_pins_closure_through_replace_remove_and_collection(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'build'
            store = GraphStore(path)
            with store.batch() as edit:
                shared = edit.add(b'compiler runtime')
                old = edit.add(b'old build', [shared])
                new = edit.add(b'new build', [shared])
                edit.publish('release', old)
            old_closure = store.walk('release')

            vid = store.open_view('release')
            self.assertIsInstance(vid, str)
            self.assertTrue(vid)
            self.assertEqual(store.walk_view(vid), old_closure)

            # Repoint the same root at a new build.
            with store.batch() as edit:
                edit.publish('release', new)
            self.assertEqual(
                store.walk('release'),
                {new: b'new build', shared: b'compiler runtime'})
            self.assertEqual(store.walk_view(vid), old_closure)

            # Remove the root and collect the whole main graph.
            with store.batch() as edit:
                edit.remove_root('release')
                self.assertEqual(set(edit.sweep()), {old, new, shared})

            # The fixed view survives reclamation and a reopened store.
            self.assertEqual(store.walk_view(vid), old_closure)
            reopened = GraphStore(path)
            self.assertEqual(reopened.walk_view(vid), old_closure)

            # A view never grants access to reclaimed digests in the live graph.
            with self.assertRaises(KeyError):
                with reopened.batch() as edit:
                    edit.publish('revive-old', old)
            with self.assertRaises(KeyError):
                with reopened.batch() as edit:
                    edit.add(b'cannot reference dead digest', [old])

            reopened.close_view(vid)
            reopened.close_view(vid)  # repeated close is a no-op
            with self.assertRaises(KeyError):
                reopened.walk_view(vid)

    def test_open_missing_root_and_four_view_cap_persists_across_reopen(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'build'
            store = GraphStore(path)
            with store.batch() as edit:
                root = edit.add(b'root')
                edit.publish('release', root)

            with self.assertRaises(KeyError):
                store.open_view('missing')

            ids = [store.open_view('release') for _ in range(4)]
            self.assertEqual(len(set(ids)), 4)
            with self.assertRaises(ValueError):
                store.open_view('release')

            store.close_view(ids[0])
            replacement = store.open_view('release')
            self.assertNotIn(replacement, ids)

            # The cap is enforced by durable view records, not process memory.
            reopened = GraphStore(path)
            with self.assertRaises(ValueError):
                reopened.open_view('release')

            reopened.close_view(replacement)
            for vid in ids[1:]:
                store.close_view(vid)
            GraphStore(path).close_view(ids[0])  # already closed: no-op

            fresh = GraphStore(path)
            vid = fresh.open_view('release')
            self.assertEqual(fresh.walk_view(vid), {root: b'root'})
            fresh.close_view(vid)

    def test_open_view_reads_old_commit_while_rewrite_transaction_is_open(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'build'
            store = GraphStore(path)
            with store.batch() as edit:
                old_leaf = edit.add(b'old runtime')
                old_root = edit.add(b'old build', [old_leaf])
                new_leaf = edit.add(b'new runtime')
                new_root = edit.add(b'new build', [new_leaf])
                edit.publish('release', old_root)
            old_closure = store.walk('release')
            new_closure = {new_root: b'new build', new_leaf: b'new runtime'}

            rewrite_started = Event()
            allow_commit = Event()

            def rewrite():
                with store.batch() as edit:
                    edit.publish('release', new_root)
                    rewrite_started.set()
                    self.assertTrue(allow_commit.wait(10))

            with ThreadPoolExecutor(max_workers=1) as pool:
                job = pool.submit(rewrite)
                self.assertTrue(rewrite_started.wait(5))
                # The writer keeps the main write lock; capture must still succeed.
                vid = store.open_view('release')
                self.assertEqual(store.walk_view(vid), old_closure)
                allow_commit.set()
                job.result(10)

            self.assertEqual(store.walk('release'), new_closure)
            self.assertEqual(store.walk_view(vid), old_closure)
            store.close_view(vid)


class SweepStepTests(unittest.TestCase):
    def build_graph(self, store):
        with store.batch() as edit:
            shared = edit.add(b'shared runtime')
            live = edit.add(b'live root', [shared])
            edit.publish('release', live)

            leaf = edit.add(b'unreachable leaf')
            parent = edit.add(b'unreachable parent', [leaf])
            top = edit.add(b'unreachable top', [parent])

            star_leaf = edit.add(b'star leaf')
            stars = [edit.add(b'star parent %d' % i, [star_leaf]) for i in range(5)]
            solos = [edit.add(b'solo %d' % i) for i in range(3)]
        return {
            'live': (live, shared),
            'chain': {leaf, parent, top},
            'star': {star_leaf, *stars},
            'solos': set(solos),
        }

    def test_limit_validation(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = GraphStore(Path(tmp) / 'build')
            with store.batch() as edit:
                for bad in (0, -1, 33, 100, 1.0, '2', None):
                    with self.assertRaises(ValueError):
                        edit.sweep_step(bad)
                self.assertEqual(edit.sweep_step(1), ())
                self.assertEqual(edit.sweep_step(32), ())

    def test_steps_are_sorted_bounded_safe_and_drain(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'build'
            store = GraphStore(path)
            graph = self.build_graph(store)
            unreachable = graph['chain'] | graph['star'] | graph['solos']

            reclaimed = []
            for _ in range(200):
                with store.batch() as edit:
                    removed = edit.sweep_step(2)
                self.assertIsInstance(removed, tuple)
                self.assertEqual(removed, tuple(sorted(removed)))
                self.assertLessEqual(len(removed), 2)
                self.assertEqual(foreign_key_violations(path), [])
                reclaimed.extend(removed)
                if not removed:
                    break
            else:
                self.fail('sweep_step never drained the unreachable set')

            self.assertEqual(set(reclaimed), unreachable)
            self.assertEqual(foreign_key_violations(path), [])
            self.assertEqual(
                store.walk('release'),
                {graph['live'][0]: b'live root', graph['live'][1]: b'shared runtime'})
            with store.batch() as edit:
                self.assertEqual(edit.sweep_step(32), ())

    def test_repeated_steps_inside_one_batch_leave_graph_consistent(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'build'
            store = GraphStore(path)
            with store.batch() as edit:
                leaf = edit.add(b'chain leaf')
                parent = edit.add(b'chain parent', [leaf])
                top = edit.add(b'chain top', [parent])
            # No roots: the whole chain is unreachable. Three limit-1 calls in
            # one transaction must delete parent-before-child and commit cleanly.
            with store.batch() as edit:
                first = edit.sweep_step(1)
                second = edit.sweep_step(1)
                third = edit.sweep_step(1)
                self.assertEqual(len(first) + len(second) + len(third), 3)
                self.assertEqual(edit.sweep_step(1), ())
            self.assertEqual(foreign_key_violations(path), [])
            self.assertEqual(object_count(path), 0)

    def test_root_published_between_steps_is_preserved(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'build'
            store = GraphStore(path)
            with store.batch() as edit:
                permanent = edit.add(b'permanent')
                edit.publish('keep', permanent)
                candidates = [edit.add(b'candidate %d' % i) for i in range(12)]

            with store.batch() as edit:
                removed = edit.sweep_step(1)
            self.assertEqual(len(removed), 1)

            # Promote a digest that still exists into a new root mid-collection.
            db = sqlite3.connect(path)
            survivor = db.execute(
                'SELECT digest FROM objects WHERE digest NOT IN (SELECT digest FROM roots) '
                'ORDER BY digest LIMIT 1').fetchone()[0]
            db.close()
            with store.batch() as edit:
                edit.publish('late', survivor)
            late_closure = store.walk('late')

            reclaimed = []
            for _ in range(100):
                with store.batch() as edit:
                    removed = edit.sweep_step(4)
                self.assertFalse(set(removed) & set(late_closure))
                self.assertEqual(store.walk('late'), late_closure)
                reclaimed.extend(removed)
                if not removed:
                    break
            self.assertIn(survivor, store.walk('late'))
            self.assertEqual(foreign_key_violations(path), [])

            with store.batch() as edit:
                edit.remove_root('late')
            for _ in range(100):
                with store.batch() as edit:
                    removed = edit.sweep_step(32)
                if not removed:
                    break
            self.assertEqual(
                store.walk('keep'), {permanent: b'permanent'})
            self.assertEqual(foreign_key_violations(path), [])

    def test_full_budget_step_slot_and_rolled_back_crash(self):
        """Mirrors the acceptance: full graph, suspended rewrite, view before
        commit, crashed limit-1 step, then one committed step frees one slot."""
        import json
        import os
        import subprocess
        import sys

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            path = tmp_path / 'graph.sqlite'
            store = GraphStore(path)
            with store.batch() as edit:
                old_leaf = edit.add(b'old runtime')
                old_root = edit.add(b'old build', [old_leaf])
                new_leaf = edit.add(b'new runtime')
                new_root = edit.add(b'new build', [new_leaf])
                i = 0
                while edit.db.execute('SELECT COUNT(*) FROM objects').fetchone()[0] < LIMIT:
                    edit.add(('filler %05d' % i).encode())
                    i += 1
                edit.publish('release', old_root)
            old_closure = store.walk('release')
            self.assertEqual(object_count(path), LIMIT)

            ready = tmp_path / 'ready'
            go = tmp_path / 'go'
            done = tmp_path / 'done'
            helper = tmp_path / 'helper.py'
            helper.write_text(r'''
import json, os, sys
sys.path.insert(0, %r)
from objects import GraphStore
mode = sys.argv[1]
path = sys.argv[2]
if mode == "suspend":
    new_root, ready, go, done = sys.argv[3:7]
    import time
    s = GraphStore(path)
    with s.batch() as e:
        e.publish("release", new_root)
        open(ready, "w").write("1")
        for _ in range(600):
            if os.path.exists(go): break
            time.sleep(0.02)
    open(done, "w").write("1")
elif mode == "openview":
    name, out = sys.argv[3], sys.argv[4]
    open(out, "w").write(GraphStore(path).open_view(name))
elif mode == "readview":
    vid, out = sys.argv[3], sys.argv[4]
    m = GraphStore(path).walk_view(vid)
    import base64
    open(out, "w").write(json.dumps({d: base64.b64encode(p).decode() for d, p in m.items()}))
elif mode == "crashstep":
    out = sys.argv[3]
    s = GraphStore(path)
    with s.batch() as e:
        removed = e.sweep_step(1)
        open(out, "w").write(json.dumps(list(removed)))
        os._exit(75)
''' % str(Path(__file__).resolve().parent))

            susp = subprocess.Popen(
                [sys.executable, '-B', str(helper), 'suspend', str(path),
                 new_root, str(ready), str(go), str(done)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            try:
                deadline = __import__('time').time() + 20
                while not ready.exists() and __import__('time').time() < deadline:
                    __import__('time').sleep(0.02)
                self.assertTrue(ready.exists())

                vid_out = tmp_path / 'vid'
                child = subprocess.run(
                    [sys.executable, '-B', str(helper), 'openview', str(path),
                     'release', str(vid_out)], capture_output=True, text=True, timeout=20)
                self.assertEqual(child.returncode, 0, child.stderr)
                vid = vid_out.read_text().strip()
                self.assertTrue(vid)

                go.write_text('1')
                deadline = __import__('time').time() + 20
                while not done.exists() and __import__('time').time() < deadline:
                    __import__('time').sleep(0.02)
                self.assertTrue(done.exists())
                susp.wait(timeout=20)
                susp_err = susp.stderr.read() if susp.stderr is not None else ''
                self.assertEqual(susp.returncode, 0, susp_err)
            finally:
                if susp.poll() is None:
                    susp.kill()
                    susp.wait(timeout=10)
                for stream in (susp.stdout, susp.stderr):
                    if stream is not None:
                        stream.close()

            self.assertEqual(store.walk('release'),
                             {new_root: b'new build', new_leaf: b'new runtime'})
            view_out = tmp_path / 'view.json'
            child = subprocess.run(
                [sys.executable, '-B', str(helper), 'readview', str(path), vid,
                 str(view_out)], capture_output=True, text=True, timeout=20)
            self.assertEqual(child.returncode, 0, child.stderr)
            import base64
            cross = {d: base64.b64decode(p) for d, p in json.loads(view_out.read_text()).items()}
            self.assertEqual(cross, old_closure)

            step_out = tmp_path / 'step.json'
            crash = subprocess.run(
                [sys.executable, '-B', str(helper), 'crashstep', str(path),
                 str(step_out)], capture_output=True, text=True, timeout=20)
            self.assertEqual(crash.returncode, 75, crash.stderr)
            crashed = tuple(json.loads(step_out.read_text()))
            self.assertEqual(len(crashed), 1)
            self.assertEqual(object_count(path), LIMIT)
            db = sqlite3.connect(path)
            self.assertTrue(db.execute('SELECT 1 FROM objects WHERE digest=?',
                                       (crashed[0],)).fetchone())
            db.close()

            reopened = GraphStore(path)
            with reopened.batch() as edit:
                edit.publish('salvage', crashed[0])
            salvage_closure = reopened.walk('salvage')
            with reopened.batch() as edit:
                removed = edit.sweep_step(1)
            self.assertEqual(len(removed), 1)
            self.assertEqual(object_count(path), LIMIT - 1)
            with reopened.batch() as edit:
                edit.add(b'exactly one slot freed')
            self.assertEqual(object_count(path), LIMIT)
            with self.assertRaises(ValueError):
                with reopened.batch() as edit:
                    edit.add(b'no slot left')

            # Drain while the later-published salvage root must stay intact.
            for _ in range(200):
                with reopened.batch() as edit:
                    removed = edit.sweep_step(32)
                self.assertFalse(set(removed) & set(salvage_closure))
                self.assertEqual(reopened.walk('salvage'), salvage_closure)
                if not removed:
                    break
            with reopened.batch() as edit:
                edit.remove_root('salvage')
            for _ in range(200):
                with reopened.batch() as edit:
                    removed = edit.sweep_step(32)
                if not removed:
                    break
            self.assertEqual(object_count(path), 2)
            self.assertEqual(reopened.walk_view(vid), old_closure)
            db = sqlite3.connect(path)
            self.assertFalse(db.execute('SELECT 1 FROM objects WHERE digest=?',
                                        (old_root,)).fetchone())
            db.close()
            with self.assertRaises(KeyError):
                with reopened.batch() as edit:
                    edit.publish('dead-old', old_root)
            reopened.close_view(vid)


if __name__ == '__main__':
    unittest.main()
