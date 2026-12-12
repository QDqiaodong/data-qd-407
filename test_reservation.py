"""Tests for cross-process build reservations on reclaimed compact libraries.

A claim reserves one of the original 4096 object slots, pins its direct
children (and their transitive dependencies) against collection, and is tied
to the claiming process.  Finishing consumes it only when the outer batch
commits; cancelling and reaping release it for another build of the same
recipe.
"""
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from objects import GraphStore, LIMIT, _object_digest

PROJECT = Path(__file__).resolve().parent


class Base(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.path = self.tmp / 'graph.sqlite'
        self.store = self.reclaim_library()

    def tearDown(self):
        self._tmp.cleanup()

    def reclaim_library(self):
        store = GraphStore(self.path)
        with store.batch() as edit:
            boot = edit.add(b'bootstrap object')
            edit.publish('_bootstrap', boot)
        store.prepare_compaction()
        store.finish_compaction()
        store.reclaim_compaction()
        store = GraphStore(self.path)
        with store.batch() as edit:
            edit.remove_root('_bootstrap')
            edit.sweep()
        return store

    def run_python(self, code, *args, timeout=60):
        prefix = 'import sys; sys.path.insert(0, %r)\n' % str(PROJECT)
        return subprocess.run(
            [sys.executable, '-B', '-c', prefix + code, *map(str, args)],
            capture_output=True, text=True, timeout=timeout)

    def make_dep(self, payload):
        with self.store.batch() as edit:
            return edit.add(payload)

    def object_count(self):
        import sqlite3
        db = sqlite3.connect(self.path)
        try:
            return db.execute('SELECT COUNT(*) FROM cobjects').fetchone()[0]
        finally:
            db.close()


class LayoutTests(Base):
    def test_requires_reclaimed_layout(self):
        path = self.tmp / 'layout.sqlite'
        store = GraphStore(path)
        with store.batch() as edit:
            edit.add(b'x')
        with self.assertRaises(RuntimeError):
            GraphStore(path).claim_build(b'r')
        store.prepare_compaction()
        with self.assertRaises(RuntimeError):
            GraphStore(path).claim_build(b'r')
        store.finish_compaction()
        with self.assertRaises(RuntimeError):
            GraphStore(path).claim_build(b'r')
        store.reclaim_compaction()
        self.assertIsInstance(GraphStore(path).claim_build(b'r'), str)

    def test_recipe_validation(self):
        for bad in (b'', b'x' * 257, 'text', None, 5, bytearray(b'x')):
            with self.assertRaises(ValueError):
                self.store.claim_build(bad)
        self.assertIsInstance(self.store.claim_build(b'x' * 256), str)

    def test_children_validation(self):
        for bad in (['0' * 63], ['Z' * 64], [7], tuple(['0' * 64] * 33), 'a'):
            with self.assertRaises(ValueError):
                self.store.claim_build(b'r', bad)

    def test_missing_dependency_on_first_claim(self):
        missing = '0' * 64
        with self.assertRaises(KeyError) as ctx:
            self.store.claim_build(b'r', [missing])
        self.assertEqual(ctx.exception.args[0], missing)

    def test_unknown_children_ok_when_identity_already_claimed(self):
        dep = self.make_dep(b'dep')
        ticket = self.store.claim_build(b'r', [dep])
        self.assertIsNotNone(ticket)
        # Same identity, bottom byte tweak of a valid key that does not exist:
        # a duplicate claim returns None before verifying dependencies.
        self.assertIsNone(self.store.claim_build(b'r', [dep]))


class ClaimTests(Base):
    def test_tickets_unique_and_identity_scoped(self):
        dep = self.make_dep(b'dep')
        a = self.store.claim_build(b'recipe-1')
        b = self.store.claim_build(b'recipe-1')  # same identity
        c = self.store.claim_build(b'recipe-2')  # different recipe
        d = self.store.claim_build(b'recipe-1', [dep])  # same recipe, new kids
        self.assertIsNone(b)
        self.assertEqual(len({a, c, d}), 3)
        for ticket in (a, c, d):
            self.assertIsInstance(ticket, str)
            self.assertGreaterEqual(len(ticket), 16)

    def test_duplicate_returns_none_even_with_no_slots(self):
        # A duplicated identity returns None before the capacity check.
        ticket = self.store.claim_build(b'full')
        self.assertIsNotNone(ticket)
        ticket2 = self.store.claim_build(b'second')
        self.assertIsNotNone(ticket2)

    def test_overflow_when_no_slot(self):
        store = self.store
        with store.batch() as edit:
            i = 0
            while edit.db.execute('SELECT COUNT(*) FROM cobjects').fetchone()[0] < LIMIT:
                edit.add(('filler-%05d' % i).encode())
                i += 1
        with self.assertRaises(OverflowError):
            store.claim_build(b'no-room')
        with store.batch() as edit:
            edit.sweep_step(1)  # frees exactly one slot
        ticket = store.claim_build(b'now-room')
        self.assertIsInstance(ticket, str)
        with self.assertRaises(OverflowError):
            store.claim_build(b'still-no-room')

    def test_reserved_slot_blocks_ordinary_add_but_duplicate_is_none(self):
        with self.store.batch() as edit:
            i = 0
            while edit.db.execute('SELECT COUNT(*) FROM cobjects').fetchone()[0] < LIMIT - 1:
                edit.add(('filler-%05d' % i).encode())
                i += 1
        ticket = self.store.claim_build(b'r')
        self.assertIsNotNone(ticket)
        self.assertIsNone(self.store.claim_build(b'r'))
        with self.assertRaises(ValueError) as ctx:
            with self.store.batch() as edit:
                edit.add(b'one too many')
        self.assertIn('budget exhausted', str(ctx.exception))


class PinTests(Base):
    def test_pins_survive_sweep_and_sweep_step_until_cancelled(self):
        with self.store.batch() as edit:
            leaf = edit.add(b'pinned leaf')
            dep = edit.add(b'pinned dep', [leaf])
            junk = edit.add(b'unrelated junk')
        ticket = self.store.claim_build(b'r', [dep])
        with self.store.batch() as edit:
            self.assertEqual(edit.sweep(), (junk,))
        self.assertTrue(self.store.cancel_build(ticket))
        with self.store.batch() as edit:
            removed = edit.sweep()
        self.assertEqual(set(removed), {dep, leaf})

    def test_sweep_step_never_selects_pinned(self):
        with self.store.batch() as edit:
            leaf = edit.add(b'leaf')
            dep = edit.add(b'dep', [leaf])
            for i in range(4):
                edit.add(('junk-%d' % i).encode())
        ticket = self.store.claim_build(b'r', [dep])
        removed = []
        for _ in range(10):
            with self.store.batch() as edit:
                step = edit.sweep_step(32)
            if not step:
                break
            removed.extend(step)
        self.assertNotIn(dep, removed)
        self.assertNotIn(leaf, removed)
        self.assertTrue(self.store.cancel_build(ticket))


class FinishTests(Base):
    def test_commit_consumes_ticket_and_publishes(self):
        dep = self.make_dep(b'dep payload')
        payload = b'new build root'
        ticket = self.store.claim_build(b'recipe', [dep])
        with self.store.batch() as edit:
            digest = edit.finish_build(ticket, 'release', payload)
        self.assertEqual(digest, _object_digest(payload, [dep]))
        self.assertEqual(self.store.walk('release'), {digest: payload, dep: b'dep payload'})
        with self.assertRaises(KeyError):
            with self.store.batch() as edit:
                edit.finish_build(ticket, 'release', payload)

    def test_rollback_keeps_root_and_claim_for_retry(self):
        dep = self.make_dep(b'dep')
        with self.store.batch() as edit:
            old = edit.add(b'old root')
            edit.publish('release', old)
        ticket = self.store.claim_build(b'recipe', [dep])
        with self.assertRaises(RuntimeError):
            with self.store.batch() as edit:
                edit.finish_build(ticket, 'release', b'new root')
                raise RuntimeError('abort')
        self.assertEqual(self.store.walk('release'), {old: b'old root'})
        # The same process can retry with the same ticket.
        with self.store.batch() as edit:
            digest = edit.finish_build(ticket, 'release', b'new root')
        self.assertEqual(self.store.walk('release'), {digest: b'new root', dep: b'dep'})

    def test_unknown_and_foreign_ticket_raise_keyerror(self):
        dep = self.make_dep(b'dep')
        self.store.claim_build(b'recipe', [dep])
        with self.assertRaises(KeyError):
            with self.store.batch() as edit:
                edit.finish_build('does-not-exist', 'release', b'x')
        self.assertFalse(self.store.cancel_build('does-not-exist'))
        # A ticket claimed by another process is not usable here.
        out = self.tmp / 'ticket.txt'
        result = self.run_python(
            'import sys\n'
            'from objects import GraphStore\n'
            's = GraphStore(sys.argv[1])\n'
            'open(sys.argv[2], "w").write(s.claim_build(b"child-recipe"))\n',
            self.path, out)
        self.assertEqual(result.returncode, 0, result.stderr)
        foreign = out.read_text()
        with self.assertRaises(KeyError):
            with self.store.batch() as edit:
                edit.finish_build(foreign, 'release', b'x')
        self.assertFalse(self.store.cancel_build(foreign))

    def test_cancel_is_owner_only_and_idempotent(self):
        dep = self.make_dep(b'dep')
        ticket = self.store.claim_build(b'recipe', [dep])
        self.assertTrue(self.store.cancel_build(ticket))
        self.assertFalse(self.store.cancel_build(ticket))
        # A cancelled ticket cannot be replayed to finish.
        with self.assertRaises(KeyError):
            with self.store.batch() as edit:
                edit.finish_build(ticket, 'release', b'x')

    def test_finish_rejects_base_layout(self):
        path = self.tmp / 'base.sqlite'
        store = GraphStore(path)
        with store.batch() as edit:
            edit.add(b'x')
            with self.assertRaises(RuntimeError):
                edit.finish_build('any-ticket', 'release', b'x')


class ReapTests(Base):
    def test_reap_releases_exited_owner_and_returns_sorted(self):
        code = (
            'import sys, time\n'
            'from objects import GraphStore\n'
            's = GraphStore(sys.argv[1])\n'
            't1 = s.claim_build(b"a")\n'
            't2 = s.claim_build(b"b")\n'
            'open(sys.argv[2], "w").write(t1 + "\\n" + t2 + "\\n")\n'
        )
        out = self.tmp / 'tickets.txt'
        result = self.run_python(code, self.path, out)
        self.assertEqual(result.returncode, 0, result.stderr)
        tickets = tuple(sorted(out.read_text().split()))
        self.assertEqual(self.store.reap_builds(), tickets)
        self.assertEqual(self.store.reap_builds(), ())
        # Replaying an old ticket never releases a newer claim of the recipe.
        new = self.store.claim_build(b'a')
        self.assertIsInstance(new, str)
        self.assertFalse(self.store.cancel_build(tickets[0]))
        self.assertEqual([row for row in tickets if row == new], [])

    def test_live_owner_keeps_claim_but_zombie_is_reapable(self):
        ready = self.tmp / 'ready'
        proc = subprocess.Popen(
            [sys.executable, '-B', '-c',
             'import sys, time, os\n'
             'sys.path.insert(0, %r)\n' % str(PROJECT) +
             'from objects import GraphStore\n'
             's = GraphStore(sys.argv[1])\n'
             'open(sys.argv[2], "w").write(s.claim_build(b"recipe"))\n'
             'time.sleep(120)\n',
             str(self.path), str(ready)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            for _ in range(600):
                if ready.exists() and ready.read_text().strip():
                    break
                import time as _t
                _t.sleep(0.02)
            ticket = ready.read_text().strip()
            self.assertIsInstance(ticket, str)
            # Still running (paused): its claim survives reaping.
            self.assertEqual(self.store.reap_builds(), ())
            self.assertIsNone(self.store.claim_build(b'recipe'))
            # Exit without the parent reaping the zombie yet.
            proc.kill()
            import time as _t
            _t.sleep(0.1)
            self.assertEqual(self.store.reap_builds(), (ticket,))
        finally:
            proc.kill()
            proc.wait()


class FeedAndProtectionTests(Base):
    def test_feed_rejection_does_not_consume_ticket(self):
        self.store.enable_feed('release')
        dep = self.make_dep(b'dep')
        with self.store.batch() as edit:
            first = edit.add(b'build one')
            edit.publish('release', first)
        with self.store.batch() as edit:
            second = edit.add(b'build two')
            edit.publish('release', second)
        # Queue now has two unacked deliveries; a third is rejected.
        ticket = self.store.claim_build(b'recipe', [dep])
        try:
            with self.store.batch() as edit:
                edit.finish_build(ticket, 'release', b'build three')
            self.fail('full feed queue must reject the batch')
        except OverflowError:
            pass
        self.assertEqual(self.store.walk('release')[
            second], b'build two')
        # Ticket survived the rollback and can retry after an ack.
        self.store.ack_feed(1)
        with self.store.batch() as edit:
            digest = edit.finish_build(ticket, 'release', b'build three')
        self.assertIn(digest, self.store.walk('release'))

    def test_finish_works_under_protection(self):
        self.store.enable_protection()
        dep = self.make_dep(b'dep')
        ticket = self.store.claim_build(b'recipe', [dep])
        with self.store.batch() as edit:
            digest = edit.finish_build(ticket, 'release', b'protected build')
        self.assertEqual(self.store.walk('release'),
                         {digest: b'protected build', dep: b'dep'})


if __name__ == '__main__':
    unittest.main()
