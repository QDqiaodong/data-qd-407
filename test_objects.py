from pathlib import Path
import tempfile
from threading import Event
from concurrent.futures import ThreadPoolExecutor
import unittest

from demo import main
from objects import GraphStore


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
