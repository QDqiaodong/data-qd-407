"""Tests for the ordered build feed (``GraphStore.enable_feed`` and friends).

The feed is available only on a library that has completed
``reclaim_compaction()``.  These tests pin down the subscription rules, the
per-batch at-most-one delivery condition, the contiguous seq/ack state
machine, the two-entry unacked cap with full-batch rollback, cross-process
acknowledgement while the publisher holds the write transaction, survival of
acknowledgements across a pre-commit publisher crash, and the fact that
materialized feed copies keep reclaimed closure bytes deliverable without
occupying fixed-view slots.
"""
import json
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from objects import GraphStore, LIMIT, _object_digest

PROJECT = Path(__file__).resolve().parent

P_L1 = b'feed test leaf one'
P_R1 = b'feed test root one'
P_S = b'feed test shared leaf'
P_R2 = b'feed test root two, references root one and the shared leaf'
P_R3 = b'feed test root three, references the shared leaf'


def wait_file(path, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if Path(path).exists():
            return True
        time.sleep(0.02)
    raise TimeoutError(path)


def compact_count(path):
    db = sqlite3.connect(path)
    try:
        return db.execute('SELECT COUNT(*) FROM cobjects').fetchone()[0]
    finally:
        db.close()


def compact_exists(path, digest):
    db = sqlite3.connect(path)
    try:
        return db.execute('SELECT 1 FROM cobjects WHERE digest=?',
                          (digest,)).fetchone() is not None
    finally:
        db.close()


def feed_seq_rows(path):
    """Return (seq, root_digest, acked) rows joining main deliveries to acks."""
    db = sqlite3.connect(path)
    try:
        db.execute('ATTACH DATABASE ? AS feedack', (str(path) + '.feed',))
        return db.execute(
            'SELECT d.seq, d.root_digest, CASE WHEN a.seq IS NOT NULL THEN 1 ELSE 0 END '
            'FROM feed_deliveries d LEFT JOIN feedack.feed_acks a ON a.seq = d.seq '
            'ORDER BY d.seq').fetchall()
    finally:
        db.close()


def feed_ack_seqs(path):
    db = sqlite3.connect(str(path) + '.feed')
    try:
        return [row[0] for row in db.execute('SELECT seq FROM feed_acks ORDER BY seq')]
    finally:
        db.close()


class FeedBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.path = self.tmp / 'graph.sqlite'

    def tearDown(self):
        self._tmp.cleanup()

    def reclaim_library(self):
        """Run the full compaction/reclaim transition on the test library."""
        store = GraphStore(self.path)
        with store.batch() as edit:
            boot = edit.add(b'compaction bootstrap')
            edit.publish('_bootstrap', boot)
        store.prepare_compaction()
        store.finish_compaction()
        store.reclaim_compaction()
        store = GraphStore(self.path)
        with store.batch() as edit:
            edit.remove_root('_bootstrap')
            self.assertEqual(edit.sweep(), (boot,))
        return GraphStore(self.path)

    def build_two(self, store=None):
        """Enable the feed and commit build 1 (seq 1) and build 2 (seq 2)."""
        store = store or GraphStore(self.path)
        store.enable_feed('release')
        with store.batch() as edit:
            l1 = edit.add(P_L1)
            r1 = edit.add(P_R1, [l1])
            edit.publish('release', r1)
        with store.batch() as edit:
            s = edit.add(P_S)
            r2 = edit.add(P_R2, [r1, s])
            edit.publish('release', r2)
        return {
            'l1': l1, 'r1': r1, 's': s, 'r2': r2,
            'C1': {r1: P_R1, l1: P_L1},
            'C2': {r2: P_R2, r1: P_R1, s: P_S, l1: P_L1},
        }

    def run_python(self, code, *args, timeout=60):
        prefix = 'import sys; sys.path.insert(0, %r)\n' % str(PROJECT)
        return subprocess.run(
            [sys.executable, '-B', '-c', prefix + code, *map(str, args)],
            capture_output=True, text=True, timeout=timeout)


class EnableFeedTests(FeedBase):
    def test_requires_reclaimed_layout(self):
        store = GraphStore(self.path)
        with store.batch() as edit:
            digest = edit.add(b'x')
            edit.publish('release', digest)
        # Original row layout.
        with self.assertRaises(RuntimeError):
            GraphStore(self.path).enable_feed('release')
        store.prepare_compaction()
        with self.assertRaises(RuntimeError):
            GraphStore(self.path).enable_feed('release')
        store.finish_compaction()
        with self.assertRaises(RuntimeError):
            GraphStore(self.path).enable_feed('release')
        store.reclaim_compaction()
        GraphStore(self.path).enable_feed('release')  # now allowed

    def test_invalid_root_name(self):
        self.reclaim_library()
        store = GraphStore(self.path)
        for bad in ('', 'x' * 65, 123, None, b'release'):
            with self.assertRaises(ValueError):
                store.enable_feed(bad)

    def test_can_subscribe_to_missing_root_and_does_not_backfill(self):
        store = self.reclaim_library()
        # Publish a root before enabling: it must not be delivered.
        with store.batch() as edit:
            old_leaf = edit.add(b'pre-enable leaf')
            old_root = edit.add(b'pre-enable root', [old_leaf])
            edit.publish('release', old_root)
        store.enable_feed('release')
        self.assertIsNone(store.peek_feed())
        # A later repoint is the first delivery.
        with store.batch() as edit:
            new_root = edit.add(b'post-enable root')
            edit.publish('release', new_root)
        head = store.peek_feed()
        self.assertEqual(head[0], 1)
        self.assertEqual(head[1], new_root)
        self.assertEqual(head[2], {new_root: b'post-enable root'})

    def test_repeated_same_name_is_noop_and_config_durable(self):
        store = self.reclaim_library()
        info = self.build_two(store)
        store.enable_feed('release')  # repeated
        store.enable_feed('release')  # repeated
        # Progress survives reopening.
        reopened = GraphStore(self.path)
        self.assertEqual(reopened.peek_feed()[:2], (1, info['r1']))
        self.assertTrue(reopened.ack_feed(1))
        again = GraphStore(self.path)
        self.assertFalse(again.ack_feed(1))
        self.assertEqual(again.peek_feed()[:2], (2, info['r2']))

    def test_changing_subscription_raises_runtime_error(self):
        store = self.reclaim_library()
        store.enable_feed('release')
        self.assertIsNone(store.peek_feed())  # no builds yet
        with self.assertRaises(RuntimeError):
            store.enable_feed('other-root')
        # The original subscription is still in force in a reopened client.
        with self.assertRaises(RuntimeError):
            GraphStore(self.path).enable_feed('other-root')
        from contextlib import closing
        with closing(GraphStore(self.path).connect_feed()) as fdb:
            self.assertEqual(
                GraphStore(self.path)._feed_subscribed_name(fdb), 'release')

    def test_peek_and_ack_require_enabled_feed(self):
        store = GraphStore(self.path)  # brand-new legacy library
        with self.assertRaises(RuntimeError):
            store.peek_feed()
        with self.assertRaises(RuntimeError):
            store.ack_feed(1)
        # A reclaimed library without enable_feed still has no feed.
        self.reclaim_library()
        bare = GraphStore(self.path)
        with self.assertRaises(RuntimeError):
            bare.peek_feed()
        with self.assertRaises(RuntimeError):
            bare.ack_feed(1)


class DeliveryRuleTests(FeedBase):
    def setUp(self):
        super().setUp()
        self.store = self.reclaim_library()
        self.info = self.build_two(self.store)

    def test_seq_contiguous_and_mapping_matches_walk_format(self):
        head = self.store.peek_feed()
        self.assertIsNotNone(head)
        seq, root_digest, objects = head
        self.assertEqual(seq, 1)
        self.assertEqual(root_digest, self.info['r1'])
        self.assertEqual(objects, self.info['C1'])
        # Peek does not consume.
        self.assertEqual(self.store.peek_feed()[0], 1)
        # Ack seq 1 exposes seq 2 with the full second closure, identical to
        # what walk() returns for the current root.
        self.assertTrue(self.store.ack_feed(1))
        head2 = self.store.peek_feed()
        self.assertEqual(head2[0], 2)
        self.assertEqual(head2[1], self.info['r2'])
        self.assertEqual(head2[2], self.info['C2'])
        self.assertEqual(head2[2], self.store.walk('release'))

    def test_empty_queue_returns_none(self):
        self.store.ack_feed(1)
        self.store.ack_feed(2)
        self.assertIsNone(self.store.peek_feed())

    def test_batch_deleting_root_produces_no_delivery(self):
        before = feed_seq_rows(self.path)
        with self.store.batch() as edit:
            edit.remove_root('release')
        self.assertEqual(feed_seq_rows(self.path), before)
        self.assertEqual(self.store.peek_feed()[0], 1)  # queue unchanged

    def test_delete_and_recreate_same_digest_in_one_batch_no_delivery(self):
        with self.store.batch() as edit:
            edit.remove_root('release')
            edit.publish('release', self.info['r2'])
        self.assertEqual([r[0] for r in feed_seq_rows(self.path)], [1, 2])
        self.assertEqual([r[2] for r in feed_seq_rows(self.path)], [0, 0])

    def test_repoint_away_and_back_in_one_batch_no_delivery(self):
        with self.store.batch() as edit:
            other = edit.add(b'temporary third root')
            edit.publish('release', other)
            edit.publish('release', self.info['r2'])
        self.assertEqual([r[0] for r in feed_seq_rows(self.path)], [1, 2])

    def test_same_digest_republish_and_other_root_only_no_delivery(self):
        with self.store.batch() as edit:
            edit.publish('release', self.info['r2'])
        with self.store.batch() as edit:
            canary = edit.add(b'only another root')
            edit.publish('canary', canary)
        self.assertEqual([r[0] for r in feed_seq_rows(self.path)], [1, 2])

    def test_add_without_root_change_no_delivery(self):
        with self.store.batch() as edit:
            edit.add(b'unrooted new object')
        self.assertEqual([r[0] for r in feed_seq_rows(self.path)], [1, 2])

    def test_one_batch_at_most_one_delivery_final_state(self):
        # Drain the full queue first so this repoint batch is admissible.
        self.assertTrue(self.store.ack_feed(1))
        self.assertTrue(self.store.ack_feed(2))
        # A single batch that repoints release several times delivers once,
        # carrying the final root and its complete closure.
        with self.store.batch() as edit:
            a = edit.add(b'final-a', [self.info['s']])
            b = edit.add(b'final-b', [a])
            edit.publish('release', self.info['r2'])
            edit.publish('release', a)
            edit.publish('release', b)
        head = self.store.peek_feed()
        self.assertEqual(head[0], 3)
        self.assertEqual(head[1], b)
        self.assertEqual(head[2], self.store.walk('release'))
        self.assertEqual(set(head[2]), {b, a, self.info['s']})


class AckStateMachineTests(FeedBase):
    def setUp(self):
        super().setUp()
        self.store = self.reclaim_library()
        self.info = self.build_two(self.store)

    def test_ack_head_true_replay_false(self):
        self.assertTrue(self.store.ack_feed(1))
        self.assertFalse(self.store.ack_feed(1))
        # The head moved to seq 2.
        self.assertEqual(self.store.peek_feed()[0], 2)
        self.assertTrue(self.store.ack_feed(2))
        self.assertFalse(self.store.ack_feed(2))
        self.assertFalse(self.store.ack_feed(1))

    def test_ack_non_head_and_unknown_seq_value_error(self):
        with self.assertRaises(ValueError):
            self.store.ack_feed(2)  # seq 1 is still the head
        with self.assertRaises(ValueError):
            self.store.ack_feed(3)  # never delivered
        for bad in (0, -1, '1', None, 1.0, True):
            with self.assertRaises(ValueError):
                self.store.ack_feed(bad)
        # The queue is still intact and seq 1 can be confirmed.
        self.assertTrue(self.store.ack_feed(1))

    def test_ack_state_durable_across_reopen(self):
        self.store.ack_feed(1)
        reopened = GraphStore(self.path)
        self.assertFalse(reopened.ack_feed(1))
        self.assertEqual(reopened.peek_feed()[0], 2)
        reopened.ack_feed(2)
        again = GraphStore(self.path)
        self.assertIsNone(again.peek_feed())
        self.assertFalse(again.ack_feed(2))
        with self.assertRaises(ValueError):
            again.ack_feed(3)


class OverflowTests(FeedBase):
    def setUp(self):
        super().setUp()
        self.store = self.reclaim_library()
        self.info = self.build_two(self.store)

    def test_full_queue_overflow_rolls_back_entire_batch(self):
        r3 = None
        with self.assertRaises(OverflowError):
            with self.store.batch() as edit:
                r3 = edit.add(P_R3, [self.info['s']])
                edit.publish('release', r3)
                edit.sweep_step(1)
                edit.sweep()
        # Pointer and every batch change are revoked.
        self.assertEqual(self.store.walk('release'), self.info['C2'])
        self.assertEqual(compact_count(self.path), 4)
        self.assertFalse(compact_exists(self.path, r3))
        for digest in (self.info['r2'], self.info['r1'], self.info['l1'],
                       self.info['s']):
            self.assertTrue(compact_exists(self.path, digest))
        # No delivery was appended and the queue is still the two entries.
        self.assertEqual(feed_seq_rows(self.path),
                         [(1, self.info['r1'], 0), (2, self.info['r2'], 0)])
        # The failed batch did not consume seq numbers.
        self.assertEqual(self.store.peek_feed()[0], 1)

    def test_ack_then_retry_succeeds_and_queue_stays_at_cap(self):
        self.assertTrue(self.store.ack_feed(1))
        r3 = _object_digest(P_R3, sorted([self.info['s']]))
        with self.store.batch() as edit:
            added = edit.add(P_R3, [self.info['s']])
            self.assertEqual(added, r3)
            edit.publish('release', r3)
        rows = feed_seq_rows(self.path)
        self.assertEqual([r[0] for r in rows], [1, 2, 3])
        self.assertEqual([r[2] for r in rows], [1, 0, 0])
        head = self.store.peek_feed()
        self.assertEqual((head[0], head[1]), (2, self.info['r2']))
        self.assertEqual(head[2], self.info['C2'])
        # Queue is full again: the next delivery must overflow.
        with self.assertRaises(OverflowError):
            with self.store.batch() as edit:
                r4 = edit.add(b'build four')
                edit.publish('release', r4)
        # The overflow batch rolled the fourth build away; build three stands.
        self.assertEqual(self.store.walk('release'),
                         {r3: P_R3, self.info['s']: P_S})

    def test_other_root_batch_commit_with_full_queue(self):
        # A batch that does not move the subscribed root is allowed even with
        # two unacked deliveries.
        with self.store.batch() as edit:
            other = edit.add(b'other root object')
            edit.publish('other', other)
        self.assertEqual(len(feed_seq_rows(self.path)), 2)


class CrossProcessConcurrencyTests(FeedBase):
    def test_consumer_acks_head_while_publisher_paused_in_batch(self):
        store = self.reclaim_library()
        info = self.build_two(store)
        ready = self.tmp / 'pub_ready'
        go = self.tmp / 'pub_go'
        r3 = _object_digest(b'cross-process third', sorted([info['s']]))
        # Publisher child: open a third-build batch, mutate, pause in body.
        code = r'''
import os, sys, time
from objects import GraphStore
path = sys.argv[1]; shared = sys.argv[2]; ready = sys.argv[3]; go = sys.argv[4]
s = GraphStore(path)
with s.batch() as e:
    r3 = e.add(b'cross-process third', [shared])
    e.publish('release', r3)
    e.sweep_step(32)
    open(ready, 'w').write('ready')
    while not os.path.exists(go):
        time.sleep(0.01)
'''
        pub = subprocess.Popen(
            [sys.executable, '-B', '-c',
             'import sys; sys.path.insert(0, %r)\n' % str(PROJECT) + code,
             str(self.path), info['s'], str(ready), str(go)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            wait_file(ready)
            # Consumer in a separate process must read + ack the committed
            # head well inside the 5-second budget despite the main lock.
            t0 = time.time()
            cr = self.run_python(r'''
from objects import GraphStore
s = GraphStore(sys.argv[1])
head = s.peek_feed()
assert head is not None and head[0] == 1, head
assert s.ack_feed(1) is True
second = s.peek_feed()
assert second is not None and second[0] == 2
''', str(self.path))
            elapsed = time.time() - t0
            self.assertEqual(cr.returncode, 0, cr.stderr)
            self.assertLess(elapsed, 5.0, 'consumer took %.2fs' % elapsed)
            # The ack is visible to the parent process immediately.
            self.assertEqual(GraphStore(self.path).peek_feed()[0], 2)
            go.write_text('go')
            pub.wait(timeout=30)
            self.assertEqual(pub.returncode, 0, pub.stderr)
            pub.stdout.close()
            pub.stderr.close()
        finally:
            if pub.poll() is None:
                pub.kill()
                pub.wait()
            for stream in (pub.stdout, pub.stderr):
                if stream is not None and not stream.closed:
                    stream.close()
        # The paused batch was admitted because the ack landed before exit.
        rows = feed_seq_rows(self.path)
        self.assertEqual([r[0] for r in rows], [1, 2, 3])
        self.assertEqual([r[2] for r in rows], [1, 0, 0])
        self.assertEqual(
            GraphStore(self.path).walk('release'),
            {r3: b'cross-process third', info['s']: P_S})


class ReclamationInteractionTests(FeedBase):
    def setUp(self):
        super().setUp()
        self.store = self.reclaim_library()
        self.info = self.build_two(self.store)
        # Claim seq 1 so the third-build batch below has queue room; the
        # unacked head is then delivery 2 whose bytes reclamation must keep.
        self.assertTrue(self.store.ack_feed(1))

    def test_feed_copy_survives_sweep_and_blocks_republish(self):
        r3 = None
        with self.store.batch() as edit:
            r3 = edit.add(P_R3, [self.info['s']])
            edit.publish('release', r3)
            step = edit.sweep_step(1)
            rest = edit.sweep()
        self.assertEqual(step, (self.info['r2'],))
        self.assertEqual(set(rest), {self.info['r1'], self.info['l1']})

        # Main graph retains only the shared build-three closure.
        self.assertEqual(compact_count(self.path), 2)
        for dead in (self.info['r2'], self.info['r1'], self.info['l1']):
            self.assertFalse(compact_exists(self.path, dead))

        # Delivery 2 still returns every deleted byte exactly.
        second = self.store.peek_feed()
        self.assertEqual((second[0], second[1]), (2, self.info['r2']))
        self.assertEqual(second[2], self.info['C2'])

        # Reclaimed digests cannot be published or referenced.
        for dead in (self.info['r2'], self.info['r1'], self.info['l1']):
            with self.assertRaises(KeyError) as ctx:
                with self.store.batch() as edit:
                    edit.publish('revive', dead)
            self.assertEqual(ctx.exception.args[0], dead)
            with self.assertRaises(KeyError):
                with self.store.batch() as edit:
                    edit.add(b'reference dead', [dead])

        # The current root still reads build three.
        self.assertEqual(self.store.walk('release'),
                         {r3: P_R3, self.info['s']: P_S})

    def test_slot_budget_is_the_original_4096_after_reclamation(self):
        with self.store.batch() as edit:
            r3 = edit.add(P_R3, [self.info['s']])
            edit.publish('release', r3)
            edit.sweep()
        self.assertEqual(compact_count(self.path), 2)
        with self.store.batch() as edit:
            i = 0
            while edit.db.execute(
                    'SELECT COUNT(*) FROM cobjects').fetchone()[0] < LIMIT:
                edit.add(('slot-filler-%05d' % i).encode())
                i += 1
        self.assertEqual(compact_count(self.path), LIMIT)
        with self.assertRaises(ValueError) as ctx:
            with self.store.batch() as edit:
                edit.add(b'one too many')
        self.assertIn('budget exhausted', str(ctx.exception))
        # The pending delivery 2 remains readable and unchanged.
        self.assertEqual(self.store.peek_feed()[2], self.info['C2'])

    def test_feed_does_not_consume_view_capacity(self):
        # Two deliveries are pending (seq 2 and the seq-3 build from the
        # previous tests are absent here because each test gets a fresh lib);
        # all four fixed views must still open.
        vids = [self.store.open_view('release') for _ in range(4)]
        self.assertEqual(len(set(vids)), 4)
        with self.assertRaises(ValueError):
            self.store.open_view('release')
        for vid in vids:
            self.store.close_view(vid)
        # Feed queue is untouched by view operations.
        self.assertEqual(self.store.peek_feed()[:2], (2, self.info['r2']))


class CrashDurabilityTests(FeedBase):
    def test_ack_survives_pre_commit_publisher_crash_no_delivery_three(self):
        store = self.reclaim_library()
        info = self.build_two(store)
        # Confirm seq 1 durably before the crashing candidate starts.
        self.assertTrue(store.ack_feed(1))

        out = self.tmp / 'crash_out.json'
        code = r'''
import json, os, sys
from pathlib import Path
from objects import GraphStore
path, shared, out = sys.argv[1], sys.argv[2], sys.argv[3]
s = GraphStore(path)
with s.batch() as e:
    r3 = e.add(b'crashing third build', [shared])
    e.publish('release', r3)
    removed = e.sweep_step(1)
    Path(out).write_text(json.dumps({'r3': r3, 'step': list(removed)}))
    sys.stdout.flush()
    os._exit(75)  # crash before the outer batch commits
'''
        cr = self.run_python(code, str(self.path), info['s'], str(out))
        self.assertEqual(cr.returncode, 75, (cr.returncode, cr.stderr))
        body = json.loads(out.read_text())
        self.assertEqual(body['step'], [info['r2']])

        # Reopen: the acknowledgement is kept, the old root and delivery 2
        # survive, and the crashed batch leaked neither graph nor delivery.
        reopened = GraphStore(self.path)
        self.assertFalse(reopened.ack_feed(1))
        head = reopened.peek_feed()
        self.assertEqual((head[0], head[1]), (2, info['r2']))
        self.assertEqual(head[2], info['C2'])
        self.assertEqual(feed_seq_rows(self.path),
                         [(1, info['r1'], 1), (2, info['r2'], 0)])
        self.assertEqual(reopened.walk('release'), info['C2'])
        self.assertEqual(compact_count(self.path), 4)
        self.assertTrue(compact_exists(self.path, info['r2']))
        self.assertFalse(compact_exists(self.path, body['r3']))

    def test_committed_delivery_and_ack_survive_repeated_reopen(self):
        store = self.reclaim_library()
        info = self.build_two(store)
        store.ack_feed(1)
        r3 = _object_digest(P_R3, sorted([info['s']]))
        with store.batch() as edit:
            edit.add(P_R3, [info['s']])
            edit.publish('release', r3)
        for _ in range(3):
            reopened = GraphStore(self.path)
            self.assertFalse(reopened.ack_feed(1))
            self.assertEqual(reopened.peek_feed()[0], 2)
        self.assertTrue(GraphStore(self.path).ack_feed(2))
        for _ in range(3):
            again = GraphStore(self.path)
            self.assertFalse(again.ack_feed(2))
            self.assertEqual(again.peek_feed()[0], 3)
        final = GraphStore(self.path)
        self.assertTrue(final.ack_feed(3))
        self.assertIsNone(final.peek_feed())


class FeedWithProtectionTests(FeedBase):
    def test_feed_and_protection_coexist(self):
        store = self.reclaim_library()
        info = self.build_two(store)
        store.ack_feed(1)  # room for the third-build delivery
        store.enable_protection()
        r3 = _object_digest(P_R3, sorted([info['s']]))
        # A new healthy build is delivered with authenticated bytes.
        with store.batch() as edit:
            edit.add(P_R3, [info['s']])
            edit.publish('release', r3)
        second = store.peek_feed()
        self.assertEqual((second[0], second[1]), (2, info['r2']))
        self.assertEqual(second[2], info['C2'])
        self.assertTrue(store.ack_feed(2))
        third = store.peek_feed()
        self.assertEqual((third[0], third[1]), (3, r3))
        self.assertEqual(third[2], {r3: P_R3, info['s']: P_S})


if __name__ == '__main__':
    unittest.main(verbosity=2)
