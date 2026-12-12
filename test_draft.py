"""Tests for durable, process-independent build drafts."""
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
from objects import GraphStore, _object_digest  # noqa: E402

PROJECT = Path(__file__).resolve().parent


class DraftBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.path = self.tmp / 'graph.sqlite'
        self.store = self._reclaim_library()

    def tearDown(self):
        self._tmp.cleanup()

    def _reclaim_library(self):
        store = GraphStore(self.path)
        with store.batch() as edit:
            boot = edit.add(b'draft test bootstrap')
            edit.publish('_bootstrap', boot)
        store.prepare_compaction()
        store.finish_compaction()
        store.reclaim_compaction()
        store = GraphStore(self.path)
        with store.batch() as edit:
            edit.remove_root('_bootstrap')
            self.assertEqual(edit.sweep(), (boot,))
        return store

    def count_objects(self):
        db = sqlite3.connect(self.path)
        try:
            return db.execute('SELECT COUNT(*) FROM cobjects').fetchone()[0]
        finally:
            db.close()

    def make_source(self):
        with self.store.batch() as edit:
            leaf = edit.add(b'old source leaf')
            root = edit.add(b'old source root', [leaf])
            edit.publish('source', root)
        return root, leaf


class DraftLifecycleTests(DraftBase):
    def test_draft_requires_reclaimed_layout(self):
        legacy_path = self.tmp / 'legacy.sqlite'
        legacy = GraphStore(legacy_path)
        with legacy.batch() as edit:
            edit.add(b'legacy object')

        with self.assertRaises(RuntimeError):
            legacy.fork_draft('whatever')
        with self.assertRaises(RuntimeError):
            legacy.add_draft('draft', b'x')
        with self.assertRaises(RuntimeError):
            legacy.walk_draft('draft', '0' * 64)
        with self.assertRaises(RuntimeError):
            legacy.drop_draft('draft')
        with legacy.batch() as edit:
            with self.assertRaises(RuntimeError):
                edit.publish_draft('draft', '0' * 64, 'release')

    def test_freeze_add_deduplicate_walk_and_drop(self):
        old_root, old_leaf = self.make_source()
        draft_id = self.store.fork_draft('source')
        self.assertIsInstance(draft_id, str)
        self.assertTrue(draft_id.startswith('draft_'))

        # Exactly one unfinished draft is allowed.
        with self.assertRaises(ValueError):
            self.store.fork_draft('source')

        expected_old = {old_root: b'old source root', old_leaf: b'old source leaf'}
        self.assertEqual(self.store.walk_draft(draft_id, old_root), expected_old)

        draft_leaf_payload = b'draft added leaf'
        draft_root_payload = b'draft added root'
        draft_leaf = self.store.add_draft(draft_id, draft_leaf_payload)
        draft_root = self.store.add_draft(
            draft_id, draft_root_payload, [old_root, draft_leaf])
        self.assertEqual(
            draft_root,
            _object_digest(draft_root_payload, sorted([old_root, draft_leaf])))

        # Canonical children and digest identity make repeats a no-op.
        self.assertEqual(
            self.store.add_draft(
                draft_id, draft_root_payload, [draft_leaf, old_root]),
            draft_root)

        expected_closure = {
            draft_root: draft_root_payload,
            draft_leaf: draft_leaf_payload,
            old_root: b'old source root',
            old_leaf: b'old source leaf',
        }
        self.assertEqual(self.store.walk_draft(draft_id, draft_root), expected_closure)

        with self.assertRaises(KeyError):
            self.store.add_draft(draft_id, b'missing child', ['0' * 64])
        with self.assertRaises(KeyError):
            self.store.walk_draft(draft_id, '0' * 64)
        with self.assertRaises(KeyError):
            self.store.walk_draft('unknown-draft', old_root)
        with self.assertRaises(KeyError):
            self.store.add_draft('unknown-draft', b'x')

        self.assertTrue(self.store.drop_draft(draft_id))
        self.assertFalse(self.store.drop_draft(draft_id))
        with self.assertRaises(KeyError):
            self.store.walk_draft(draft_id, draft_root)

        next_id = self.store.fork_draft('source')
        self.assertNotEqual(next_id, draft_id)
        self.assertTrue(self.store.drop_draft(next_id))
        self.assertFalse(self.store.drop_draft(next_id))

    def test_draft_is_independent_of_main_reclamation_and_slots(self):
        old_root, old_leaf = self.make_source()
        draft_id = self.store.fork_draft('source')
        draft_only = self.store.add_draft(draft_id, b'only in draft', [old_root])

        with self.store.batch() as edit:
            edit.remove_root('source')
            removed = edit.sweep_step(32)
        self.assertEqual(set(removed), {old_root, old_leaf})
        self.assertEqual(self.count_objects(), 0)

        # The materialized draft closure remains byte-exact.
        self.assertEqual(
            self.store.walk_draft(draft_id, draft_only),
            {draft_only: b'only in draft',
             old_root: b'old source root',
             old_leaf: b'old source leaf'})

        # Main graph calls cannot see draft-only or reclaimed digests.
        with self.assertRaises(KeyError):
            with self.store.batch() as edit:
                edit.add(b'ordinary uses draft-only', [draft_only])
        with self.assertRaises(KeyError):
            with self.store.batch() as edit:
                edit.add(b'ordinary uses reclaimed', [old_root])

        # Draft storage consumes no main slot: one main object now fits.
        with self.store.batch() as edit:
            main_digest = edit.add(b'new main object')
        self.assertEqual(self.count_objects(), 1)
        db = sqlite3.connect(self.path)
        try:
            self.assertIsNotNone(
                db.execute('SELECT 1 FROM cobjects WHERE digest=?',
                           (main_digest,)).fetchone())
        finally:
            db.close()

    def test_publish_reuses_live_objects_and_delivers_feed_once(self):
        with self.store.batch() as edit:
            shared = edit.add(b'shared runtime')
            old_leaf = edit.add(b'old leaf', [shared])
            old_root = edit.add(b'old root', [old_leaf])
            edit.publish('source', old_root)
            edit.publish('keep-shared', shared)

        draft_id = self.store.fork_draft('source')
        draft_leaf = self.store.add_draft(draft_id, b'draft leaf')
        draft_root = self.store.add_draft(
            draft_id, b'draft release root', [old_root, draft_leaf])

        # Reclaim the obsolete source closure; the shared object stays rooted.
        with self.store.batch() as edit:
            edit.remove_root('source')
            removed = edit.sweep_step(32)
        self.assertEqual(set(removed), {old_root, old_leaf})
        self.assertEqual(self.count_objects(), 1)

        self.store.enable_feed('release')
        with self.store.batch() as edit:
            published = edit.publish_draft(draft_id, draft_root, 'release')
        self.assertEqual(published, draft_root)

        expected = {
            draft_root: b'draft release root',
            draft_leaf: b'draft leaf',
            old_root: b'old root',
            old_leaf: b'old leaf',
            shared: b'shared runtime',
        }
        reopened = GraphStore(self.path)
        self.assertEqual(reopened.walk('release'), expected)
        self.assertEqual(self.count_objects(), len(expected))

        head = reopened.peek_feed()
        self.assertIsNotNone(head)
        self.assertEqual((head[0], head[1], head[2]), (1, draft_root, expected))
        feed_db = sqlite3.connect(self.path)
        try:
            feed_count = feed_db.execute(
                'SELECT COUNT(*) FROM feed_deliveries').fetchone()[0]
        finally:
            feed_db.close()
        self.assertEqual(feed_count, 1)

        # Completion is durable and the draft can never be used again.
        with self.assertRaises(KeyError):
            reopened.walk_draft(draft_id, draft_root)
        with self.assertRaises(KeyError):
            with reopened.batch() as edit:
                edit.publish_draft(draft_id, draft_root, 'release-again')
        self.assertFalse(reopened.drop_draft(draft_id))

    def test_failed_outer_batch_rolls_draft_completion_back(self):
        old_root, old_leaf = self.make_source()
        with self.store.batch() as edit:
            edit.publish('release', old_root)
        draft_id = self.store.fork_draft('release')
        draft_root = self.store.add_draft(
            draft_id, b'rollback draft root', [old_root])

        with self.assertRaises(RuntimeError):
            with self.store.batch() as edit:
                edit.publish_draft(draft_id, draft_root, 'release')
                raise RuntimeError('simulated outer failure')

        self.assertEqual(self.store.walk('release'),
                         {old_root: b'old source root', old_leaf: b'old source leaf'})
        self.assertIn(draft_root, self.store.walk_draft(draft_id, draft_root))

        with self.store.batch() as edit:
            self.assertEqual(edit.publish_draft(draft_id, draft_root, 'release'),
                             draft_root)
        self.assertEqual(
            GraphStore(self.path).walk('release'),
            {draft_root: b'rollback draft root',
             old_root: b'old source root',
             old_leaf: b'old source leaf'})
        self.assertFalse(self.store.drop_draft(draft_id))

    def test_capacity_overflow_is_retryable_after_freeing_space(self):
        with self.store.batch() as edit:
            junk = edit.add(b'capacity junk')
            edit.publish('_junk', junk)
            leaf = edit.add(b'capacity leaf')
            root = edit.add(b'capacity root', [leaf])
            edit.publish('source', root)

        draft_id = self.store.fork_draft('source')
        draft_root = self.store.add_draft(draft_id, b'capacity draft root', [root])

        with self.store.batch() as edit:
            edit.remove_root('source')
            edit.sweep()
        self.assertEqual(self.count_objects(), 1)

        with mock.patch('objects.LIMIT', 3):
            # One live junk object leaves two slots; the selected closure has
            # three missing objects (draft root, old root and old leaf).
            with self.assertRaises(OverflowError):
                with self.store.batch() as edit:
                    edit.publish_draft(draft_id, draft_root, 'release')
            self.assertTrue(self.store.walk_draft(draft_id, draft_root))

            with self.store.batch() as edit:
                edit.remove_root('_junk')
                edit.sweep()
            self.assertEqual(self.count_objects(), 0)

            with self.store.batch() as edit:
                self.assertEqual(
                    edit.publish_draft(draft_id, draft_root, 'release'), draft_root)

        expected = {
            draft_root: b'capacity draft root',
            root: b'capacity root',
            leaf: b'capacity leaf',
        }
        self.assertEqual(GraphStore(self.path).walk('release'), expected)
        self.assertFalse(self.store.drop_draft(draft_id))


if __name__ == '__main__':
    unittest.main()
