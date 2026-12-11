"""Tests for integrity protection on reclaimed compact libraries.

Covers ``enable_protection()`` state rules, strict ``walk()``/``publish()``
verification, the single-object ``repair_object()`` recovery contract
(including an outer-batch rollback and reopen), sweeps while damage is
present, the ``fixture_body`` test hook and the directory size limits.
"""
import os
import sqlite3
import tempfile
import unittest
import zlib
from pathlib import Path

from objects import (
    GraphStore,
    LIMIT,
    MAX_PAYLOAD,
    MAX_REPAIR_SPAN,
    PROTECT_DIR_NAME,
)


def dir_bytes(directory):
    total = 0
    for root, _dirs, files in os.walk(directory):
        for name in files:
            total += (Path(root) / name).stat().st_size
    return total


def _flip(body, indices, xor=0xA5):
    for i in indices:
        body[i] ^= xor
    return body


def build_compact(store, roots=True, big_seed=0):
    """Build a small multi-level graph and run the full compaction."""
    rng = os.urandom
    payloads = {
        'leaf_a': rng(7000),       # incompressible -> stored deflate blocks
        'leaf_b': rng(7000),
        'mid': b'middle object',
        'root': b'root object',
        'junk': b'unreachable junk',
    }
    with store.batch() as edit:
        leaf_a = edit.add(payloads['leaf_a'])
        leaf_b = edit.add(payloads['leaf_b'])
        mid = edit.add(payloads['mid'], [leaf_a, leaf_b])
        root = edit.add(payloads['root'], [mid])
        junk = edit.add(payloads['junk'])
        if roots:
            edit.publish('release', root)
    store.prepare_compaction()
    store.finish_compaction()
    store.reclaim_compaction()
    digests = {'leaf_a': leaf_a, 'leaf_b': leaf_b, 'mid': mid,
               'root': root, 'junk': junk}
    return digests, payloads


class Base(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.path = self.tmp / 'graph.sqlite'

    def tearDown(self):
        self._tmp.cleanup()

    def protected_store(self):
        store = GraphStore(self.path)
        digests, payloads = build_compact(store)
        store = GraphStore(self.path)
        store.enable_protection()
        return store, digests, payloads

    def damage(self, store, digest, start=0, length=MAX_REPAIR_SPAN, xor=0xA5):
        body = bytearray(store.fixture_body(digest))
        self.assertLessEqual(start + length, len(body))
        for i in range(start, start + length):
            body[i] ^= xor
        store.fixture_body(digest, bytes(body))
        return bytes(body)


class EnableProtectionTests(Base):
    def test_only_reclaimed_libraries_may_be_protected(self):
        store = GraphStore(self.path)
        with store.batch() as edit:
            digest = edit.add(b'x')
            edit.publish('r', digest)
        # Brand new / legacy layout.
        with self.assertRaises(RuntimeError):
            GraphStore(self.path).enable_protection()
        # Prepared but not switched.
        store.prepare_compaction()
        with self.assertRaises(RuntimeError):
            GraphStore(self.path).enable_protection()
        # Switched but not reclaimed.
        store.finish_compaction()
        with self.assertRaises(RuntimeError):
            GraphStore(self.path).enable_protection()
        store.reclaim_compaction()
        GraphStore(self.path).enable_protection()
        self.assertTrue(GraphStore(self.path).protected)

    def test_repeated_enable_is_idempotent_and_durable(self):
        store, digests, _ = self.protected_store()
        before = store.walk('release')
        store.enable_protection()
        store.enable_protection()
        reopened = GraphStore(self.path)
        self.assertTrue(reopened.protected)
        self.assertEqual(reopened.walk('release'), before)

    def test_enable_rejects_damaged_library_without_half_state(self):
        store = GraphStore(self.path)
        digests, _ = build_compact(store)
        store = GraphStore(self.path)
        body = bytearray(store.fixture_body(digests['leaf_a']))
        body[10] ^= 0xFF
        store.fixture_body(digests['leaf_a'], bytes(body))
        with self.assertRaises(ValueError):
            store.enable_protection()
        # No flag, no protection directory, library keeps its old semantics.
        self.assertFalse(GraphStore(self.path).protected)
        self.assertFalse((self.tmp / PROTECT_DIR_NAME).exists())
        # A healthy root whose closure does not include the damaged object can
        # still be published and read without any authentication layer.
        with store.batch() as edit:
            leaf = edit.add(b'clean leaf')
            clean = edit.add(b'clean root', [leaf])
            edit.publish('clean', clean)
        self.assertEqual(store.walk('clean'),
                         {clean: b'clean root', leaf: b'clean leaf'})

    def test_unprotected_library_keeps_legacy_semantics(self):
        store = GraphStore(self.path)
        digests, payloads = build_compact(store)
        store = GraphStore(self.path)
        self.assertFalse(store.protected)
        # Raw stored bodies are still exposed by the fixture hook.
        self.assertIsInstance(store.fixture_body(digests['root']), bytes)
        # And repair is not available without protection.
        with self.assertRaises(RuntimeError):
            with store.batch() as edit:
                edit.repair_object(digests['root'])
        # Ordinary compact reads and writes keep working.
        self.assertEqual(store.walk('release')[digests['root']], payloads['root'])

    def test_protection_material_uses_a_dedicated_directory(self):
        store, digests, _ = self.protected_store()
        protect_dir = self.tmp / PROTECT_DIR_NAME
        self.assertTrue(protect_dir.is_dir())
        db = sqlite3.connect(self.path)
        try:
            count = db.execute('SELECT COUNT(*) FROM cobjects').fetchone()[0]
            names = {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
        finally:
            db.close()
        # Five graph objects (the unreachable junk is still stored); the
        # manifest tables live only in the companion directory.
        self.assertEqual(count, 5)
        self.assertNotIn('pobjects', names)
        self.assertNotIn('pparity', names)
        manifest = sqlite3.connect(store.protection_path)
        try:
            self.assertEqual(
                manifest.execute('SELECT COUNT(*) FROM pobjects').fetchone()[0], count)
        finally:
            manifest.close()


class VerificationTests(Base):
    def test_walk_delivers_same_mapping_when_healthy(self):
        store, digests, payloads = self.protected_store()
        expected = {
            digests['root']: payloads['root'],
            digests['mid']: payloads['mid'],
            digests['leaf_a']: payloads['leaf_a'],
            digests['leaf_b']: payloads['leaf_b'],
        }
        self.assertEqual(store.walk('release'), expected)

    def test_walk_raises_value_error_for_every_damage_shape(self):
        cases = {
            # Break the deflate stream near its adler trailer.
            'checksum': lambda b: _flip(b, range(len(b) - 6, len(b) - 4)),
            # Interior corruption zlib rejects outright.
            'interior': lambda b: _flip(b, range(7, 7 + 128)),
            # A flipped header byte usually invalidates block structure.
            'header': lambda b: _flip(b, range(2, 4)),
        }
        for shape, mutate in cases.items():
            with self.subTest(shape=shape):
                with tempfile.TemporaryDirectory() as other:
                    path = Path(other) / 'g.sqlite'
                    store = GraphStore(path)
                    digests, _ = build_compact(store, big_seed=hash(shape) & 0xFFFF)
                    store = GraphStore(path)
                    store.enable_protection()
                    body = bytearray(store.fixture_body(digests['leaf_a']))
                    store.fixture_body(digests['leaf_a'], bytes(mutate(body)))
                    with self.assertRaises(ValueError):
                        GraphStore(path).walk('release')

    def test_strict_decode_rejects_incomplete_trailing_and_oversize(self):
        from objects import _strict_decode, MAX_PAYLOAD
        good = zlib.compress(b'hello' * 100, 6)
        # Incomplete stream: eof never arrives.
        with self.assertRaises(ValueError):
            _strict_decode(good[:-2])
        # Extra trailing bytes.
        with self.assertRaises(ValueError):
            _strict_decode(good + b'trailing')
        # Output above 64 KiB.
        huge = zlib.compress(b'Q' * (MAX_PAYLOAD + 5), 6)
        with self.assertRaises(ValueError):
            _strict_decode(huge)
        # A clean round trip is accepted.
        self.assertEqual(_strict_decode(good), b'hello' * 100)

    def test_healthy_roots_remain_readable_alongside_a_damaged_one(self):
        store, digests, payloads = self.protected_store()
        with store.batch() as edit:
            safe_leaf = edit.add(b'safe leaf')
            safe_root = edit.add(b'safe root', [safe_leaf])
            edit.publish('healthy', safe_root)
        self.damage(store, digests['leaf_a'], start=51)
        store = GraphStore(self.path)
        with self.assertRaises(ValueError):
            store.walk('release')
        self.assertEqual(store.walk('healthy'),
                         {safe_root: b'safe root', safe_leaf: b'safe leaf'})

    def test_publish_rejects_damaged_closure_and_keeps_root_value(self):
        store, digests, _ = self.protected_store()
        # Damage an indirectly depended object.
        self.damage(store, digests['leaf_b'], start=300)
        store = GraphStore(self.path)
        db = sqlite3.connect(self.path)
        try:
            before = dict(db.execute('SELECT name, digest FROM croots'))
        finally:
            db.close()
        # Repointing the same root name at the bad closure is rejected, even
        # though the damage is only an indirect dependency.
        with self.assertRaises(ValueError):
            with store.batch() as edit:
                edit.publish('release', digests['root'])
        db = sqlite3.connect(self.path)
        try:
            after = dict(db.execute('SELECT name, digest FROM croots'))
        finally:
            db.close()
        self.assertEqual(before, after)

    def test_publish_of_a_healthy_build_still_works_while_another_is_bad(self):
        store, digests, _ = self.protected_store()
        self.damage(store, digests['leaf_a'], start=99)
        store = GraphStore(self.path)
        with store.batch() as edit:
            leaf = edit.add(b'fresh leaf')
            root = edit.add(b'fresh root', [leaf])
            edit.publish('fresh', root)
        self.assertEqual(store.walk('fresh'),
                         {root: b'fresh root', leaf: b'fresh leaf'})


class RepairTests(Base):
    def test_unknown_digest_raises_keyerror(self):
        store, _, _ = self.protected_store()
        with self.assertRaises(KeyError):
            with store.batch() as edit:
                edit.repair_object('f' * 64)

    def test_repair_healthy_object_returns_false(self):
        store, digests, _ = self.protected_store()
        with store.batch() as edit:
            self.assertFalse(edit.repair_object(digests['root']))

    def test_repair_unaligned_4096_span_and_reopen_byte_exact(self):
        store, digests, payloads = self.protected_store()
        start = 137
        self.damage(store, digests['leaf_a'], start=start,
                    length=MAX_REPAIR_SPAN)
        store = GraphStore(self.path)
        with self.assertRaises(ValueError):
            store.walk('release')
        with store.batch() as edit:
            changed = edit.repair_object(digests['leaf_a'])
        self.assertTrue(changed)
        reopened = GraphStore(self.path)
        self.assertEqual(reopened.walk('release'), {
            digests['root']: payloads['root'],
            digests['mid']: payloads['mid'],
            digests['leaf_a']: payloads['leaf_a'],
            digests['leaf_b']: payloads['leaf_b'],
        })

    def test_repair_decodable_but_wrong_body(self):
        # An incompressible payload small enough for one stored block yields a
        # body of 2 (zlib header) + 5 (block header) + N (payload) + 4 (adler).
        # Flipping the last one or two payload bytes and fixing up the adler32
        # trailer leaves a stream that still decodes but to different bytes.
        # Digest verification must catch it and repair must recover the
        # original body; the whole changed window is contiguous and far below
        # the 4096-byte guarantee.
        import random
        rng = random.Random(0xC0FFEE)
        payload = bytes(rng.getrandbits(8) for _ in range(1000))
        store = GraphStore(self.path)
        with store.batch() as edit:
            digest = edit.add(payload)
            edit.publish('r', digest)
        store.prepare_compaction()
        store.finish_compaction()
        store.reclaim_compaction()
        store = GraphStore(self.path)
        store.enable_protection()
        original_body = store.fixture_body(digest)
        body = bytearray(original_body)
        self.assertEqual(len(body), 2 + 5 + len(payload) + 4)
        original_trailer = bytes(body[-4:])

        modified = None
        new_trailer = None
        span = None
        # Prefer changing just the final payload byte (a five-byte window);
        # fall back to the final two bytes (a six-byte window) if no single
        # byte makes every adler trailer byte change.
        for candidate_span in (1, 2):
            for delta in range(1, 256):
                candidate = bytearray(payload)
                for k in range(candidate_span):
                    candidate[-1 - k] ^= delta
                trailer = zlib.adler32(bytes(candidate)).to_bytes(4, 'big')
                if all(a != b for a, b in zip(trailer, original_trailer)):
                    modified = candidate
                    new_trailer = trailer
                    span = candidate_span
                    break
            if modified is not None:
                break
        self.assertIsNotNone(modified)
        # Payload ends at offset len(body)-5; overwrite its final span bytes.
        body[len(body) - 4 - span:len(body) - 4] = modified[-span:]
        body[-4:] = new_trailer
        decoded = zlib.decompress(bytes(body))
        self.assertEqual(decoded, bytes(modified))
        self.assertNotEqual(decoded, payload)
        diffs = [i for i in range(len(body)) if body[i] != original_body[i]]
        self.assertEqual(diffs, list(range(len(body) - 4 - span, len(body))))
        store.fixture_body(digest, bytes(body))
        with self.assertRaises(ValueError):
            store.walk('r')
        with GraphStore(self.path).batch() as edit:
            self.assertTrue(edit.repair_object(digest))
        self.assertEqual(GraphStore(self.path).walk('r'), {digest: payload})

    def test_rolled_back_repair_leaves_damage_visible_after_reopen(self):
        store, digests, _ = self.protected_store()
        self.damage(store, digests['leaf_a'], start=211)
        store = GraphStore(self.path)
        with self.assertRaises(RuntimeError):
            with store.batch() as edit:
                self.assertTrue(edit.repair_object(digests['leaf_a']))
                raise RuntimeError('abort the outer batch')
        reopened = GraphStore(self.path)
        with self.assertRaises(ValueError):
            reopened.walk('release')
        # The staged repair must have been discarded; a later committed
        # repair still works exactly once.
        with reopened.batch() as edit:
            self.assertTrue(edit.repair_object(digests['leaf_a']))
        GraphStore(self.path).walk('release')

    def test_repair_refuses_span_over_4096_bytes(self):
        store, digests, _ = self.protected_store()
        body = bytearray(store.fixture_body(digests['leaf_a']))
        for i in range(0, MAX_REPAIR_SPAN + 1):
            body[i] ^= 0x39
        store.fixture_body(digests['leaf_a'], bytes(body))
        store = GraphStore(self.path)
        with self.assertRaises(ValueError):
            with store.batch() as edit:
                edit.repair_object(digests['leaf_a'])
        # Failure leaves no change behind.
        with self.assertRaises(ValueError):
            store.walk('release')

    def test_repair_refuses_two_damaged_objects(self):
        store, digests, _ = self.protected_store()
        for name in ('leaf_a', 'leaf_b'):
            body = bytearray(store.fixture_body(digests[name]))
            body[12] ^= 0xFF
            store.fixture_body(digests[name], bytes(body))
        with self.assertRaises(ValueError):
            with GraphStore(self.path).batch() as edit:
                edit.repair_object(digests['leaf_a'])

    def test_repair_on_healthy_object_while_another_is_damaged_raises(self):
        store, digests, _ = self.protected_store()
        self.damage(store, digests['leaf_b'], start=100)
        # leaf_a is healthy, but the single-damage precondition is violated.
        with self.assertRaises(ValueError):
            with GraphStore(self.path).batch() as edit:
                edit.repair_object(digests['leaf_a'])
        # Once the genuinely damaged object is fixed, healthy returns False.
        with GraphStore(self.path).batch() as edit:
            self.assertTrue(edit.repair_object(digests['leaf_b']))
        with GraphStore(self.path).batch() as edit:
            self.assertFalse(edit.repair_object(digests['leaf_a']))

    def test_span_boundary_exactly_4096_repairs_4097_refused(self):
        store, digests, _ = self.protected_store()
        target = digests['leaf_a']
        body = bytearray(store.fixture_body(target))
        for i in range(MAX_REPAIR_SPAN):
            body[i] ^= 0x77
        store.fixture_body(target, bytes(body))
        with GraphStore(self.path).batch() as edit:
            self.assertTrue(edit.repair_object(target))

        body = bytearray(store.fixture_body(target))
        for i in range(MAX_REPAIR_SPAN + 1):
            body[i] ^= 0x77
        store.fixture_body(target, bytes(body))
        with self.assertRaises(ValueError):
            with GraphStore(self.path).batch() as edit:
                edit.repair_object(target)

    def test_repair_keeps_digest_links_roots_and_budget(self):
        store, digests, _ = self.protected_store()
        db = sqlite3.connect(self.path)
        try:
            before_links = sorted(db.execute('SELECT parent, child FROM clinks'))
            before_roots = sorted(db.execute('SELECT name, digest FROM croots'))
            before_count = db.execute('SELECT COUNT(*) FROM cobjects').fetchone()[0]
        finally:
            db.close()
        self.damage(store, digests['leaf_a'], start=401)
        with GraphStore(self.path).batch() as edit:
            self.assertTrue(edit.repair_object(digests['leaf_a']))
        db = sqlite3.connect(self.path)
        try:
            self.assertEqual(sorted(db.execute('SELECT parent, child FROM clinks')),
                             before_links)
            self.assertEqual(sorted(db.execute('SELECT name, digest FROM croots')),
                             before_roots)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM cobjects').fetchone()[0],
                             before_count)
        finally:
            db.close()


class SweepWithDamageTests(Base):
    def test_step_and_full_sweep_reclaim_unreachable_while_damaged(self):
        store, digests, _ = self.protected_store()
        # Add an unreachable chain (the fixture also contains one junk object).
        with store.batch() as edit:
            leaf = edit.add(b'gone leaf')
            parent = edit.add(b'gone parent', [leaf])
            top = edit.add(b'gone top', [parent])
        # Damage a reachable object.
        self.damage(store, digests['leaf_b'], start=600)
        store = GraphStore(self.path)
        with store.batch() as edit:
            removed = edit.sweep_step(2)
        self.assertEqual(len(removed), 2)
        with store.batch() as edit:
            rest = edit.sweep()
        # Everything unreachable is gone: the chain plus the original junk.
        self.assertEqual(set(rest), {digests['junk'], leaf, parent, top} - set(removed))
        # The damaged reachable object is still present and repairable.
        with store.batch() as edit:
            self.assertTrue(edit.repair_object(digests['leaf_b']))
        GraphStore(self.path).walk('release')


class FixtureBodyTests(Base):
    def test_roundtrip_before_and_after_protection(self):
        store = GraphStore(self.path)
        digests, _ = build_compact(store)
        store = GraphStore(self.path)
        original = store.fixture_body(digests['mid'])
        self.assertIsInstance(original, bytes)
        replacement = bytearray(original)
        replacement[0] ^= 0x01
        # The hook works before protection is enabled and returns the old body.
        returned = store.fixture_body(digests['mid'], bytes(replacement))
        self.assertEqual(returned, original)
        self.assertEqual(store.fixture_body(digests['mid']), bytes(replacement))
        # Restore the original so the library can be enabled afterwards.
        store.fixture_body(digests['mid'], original)
        store.enable_protection()
        self.assertEqual(store.fixture_body(digests['mid']), original)
        # And still works after protection, without touching the manifest.
        pdb = sqlite3.connect(store.protection_path)
        try:
            hash_before = pdb.execute(
                'SELECT hash32 FROM pobjects WHERE digest=?',
                (digests['mid'],)).fetchone()[0]
        finally:
            pdb.close()
        again = bytearray(original)
        again[1] ^= 0x02
        store.fixture_body(digests['mid'], bytes(again))
        self.assertEqual(store.fixture_body(digests['mid']), bytes(again))
        store.fixture_body(digests['mid'], original)
        pdb = sqlite3.connect(store.protection_path)
        try:
            hash_after = pdb.execute(
                'SELECT hash32 FROM pobjects WHERE digest=?',
                (digests['mid'],)).fetchone()[0]
        finally:
            pdb.close()
        self.assertEqual(hash_after, hash_before)

    def test_unknown_digest_and_bad_length(self):
        store, digests, _ = self.protected_store()
        with self.assertRaises(KeyError):
            store.fixture_body('a' * 64)
        body = store.fixture_body(digests['root'])
        with self.assertRaises(ValueError):
            store.fixture_body(digests['root'], body + b'x')

    def test_fixture_does_not_touch_keys_links_or_manifest(self):
        store, digests, _ = self.protected_store()
        db = sqlite3.connect(self.path)
        try:
            links_before = sorted(db.execute('SELECT parent, child FROM clinks'))
            count_before = db.execute('SELECT COUNT(*) FROM cobjects').fetchone()[0]
        finally:
            db.close()
        pdb = sqlite3.connect(store.protection_path)
        try:
            hash_before = pdb.execute(
                'SELECT hash32 FROM pobjects WHERE digest=?',
                (digests['root'],)).fetchone()[0]
        finally:
            pdb.close()
        body = bytearray(store.fixture_body(digests['root']))
        body[2] ^= 0x04
        store.fixture_body(digests['root'], bytes(body))
        db = sqlite3.connect(self.path)
        try:
            self.assertEqual(sorted(db.execute('SELECT parent, child FROM clinks')),
                             links_before)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM cobjects').fetchone()[0],
                             count_before)
        finally:
            db.close()
        pdb = sqlite3.connect(store.protection_path)
        try:
            hash_after = pdb.execute(
                'SELECT hash32 FROM pobjects WHERE digest=?',
                (digests['root'],)).fetchone()[0]
        finally:
            pdb.close()
        self.assertEqual(hash_after, hash_before)


class ParityInvariantTests(Base):
    def test_recovery_works_after_wide_bodies_are_reclaimed(self):
        store = GraphStore(self.path)
        with store.batch() as edit:
            wide = [edit.add(os.urandom(MAX_PAYLOAD)) for _ in range(4)]
            small = edit.add(b'small survivor')
            edit.publish('keep', small)
            for digest in wide:
                edit.publish('wide-%d' % wide.index(digest), digest)
        store.prepare_compaction()
        store.finish_compaction()
        store.reclaim_compaction()
        store = GraphStore(self.path)
        store.enable_protection()

        # Reclaim every wide object; the parity must shrink to the small body.
        with store.batch() as edit:
            for i in range(len(wide)):
                edit.remove_root('wide-%d' % i)
            edit.sweep()
        pdb = sqlite3.connect(store.protection_path)
        width = len(pdb.execute('SELECT value FROM pparity').fetchone()[0])
        pdb.close()
        small_body = store.fixture_body(small)
        self.assertEqual(width, len(small_body))

        # The remaining small object stays recoverable after the shrink.
        body = bytearray(small_body)
        body[3] ^= 0x9C
        store.fixture_body(small, bytes(body))
        with GraphStore(self.path).batch() as edit:
            self.assertTrue(edit.repair_object(small))
        self.assertEqual(store.walk('keep'), {small: b'small survivor'})

    def test_two_sequential_repairs_both_recover_byte_exact(self):
        store = GraphStore(self.path)
        with store.batch() as edit:
            first = edit.add(os.urandom(7000))
            second = edit.add(os.urandom(7000))
            root = edit.add(b'root', [first, second])
            edit.publish('r', root)
        store.prepare_compaction()
        store.finish_compaction()
        store.reclaim_compaction()
        store = GraphStore(self.path)
        store.enable_protection()
        first_payload = store.walk('r')[first]
        second_payload = store.walk('r')[second]

        self.damage(store, first, start=200)
        with GraphStore(self.path).batch() as edit:
            self.assertTrue(edit.repair_object(first))
        self.damage(store, second, start=700)
        with GraphStore(self.path).batch() as edit:
            self.assertTrue(edit.repair_object(second))
        self.assertEqual(GraphStore(self.path).walk('r'), {
            root: b'root', first: first_payload, second: second_payload})


class ReconciliationTests(Base):
    def test_committed_add_without_manifest_sync_is_repaired_on_reopen(self):
        store, digests, _ = self.protected_store()
        with store.batch() as edit:
            new_digest = edit.add(os.urandom(7000))
        # Simulate a crash after the main commit but before the whole atomic
        # manifest transaction: the new object is in neither manifest table.
        pdb = sqlite3.connect(store.protection_path)
        pdb.execute('DELETE FROM pobjects WHERE digest=?', (new_digest,))
        parity = pdb.execute('SELECT value FROM pparity').fetchone()[0]
        rolled_back = (int.from_bytes(parity, 'little')
                       ^ int.from_bytes(store.fixture_body(new_digest), 'little')
                       ).to_bytes(len(parity), 'little')
        pdb.execute('UPDATE pparity SET value=? WHERE id=1', (rolled_back,))
        pdb.commit()
        pdb.close()
        reopened = GraphStore(self.path)
        pdb = sqlite3.connect(reopened.protection_path)
        tracked = {row[0] for row in pdb.execute('SELECT digest FROM pobjects')}
        pdb.close()
        main = sqlite3.connect(self.path)
        current = {row[0] for row in main.execute('SELECT digest FROM cobjects')}
        main.close()
        self.assertEqual(tracked, current)
        # The reconciled object is fully protected and repairable.
        body = bytearray(reopened.fixture_body(new_digest))
        start = 200
        for i in range(start, start + MAX_REPAIR_SPAN):
            body[i] ^= 0x2B
        reopened.fixture_body(new_digest, bytes(body))
        with reopened.batch() as edit:
            self.assertTrue(edit.repair_object(new_digest))

    def test_stale_pending_marker_does_not_destroy_repair_material(self):
        store, digests, _ = self.protected_store()
        original = store.walk('release')
        self.damage(store, digests['leaf_a'], start=313)
        pdb = sqlite3.connect(store.protection_path)
        pdb.execute('INSERT OR REPLACE INTO ppending(digest, body) VALUES(?, ?)',
                    (digests['leaf_a'], b'stale'))
        pdb.commit()
        pdb.close()
        with self.assertRaises(ValueError):
            GraphStore(self.path).walk('release')
        with GraphStore(self.path).batch() as edit:
            self.assertTrue(edit.repair_object(digests['leaf_a']))
        self.assertEqual(GraphStore(self.path).walk('release'), original)

    def test_missing_protection_directory_is_rebuilt(self):
        import shutil
        store, digests, payloads = self.protected_store()
        shutil.rmtree(self.tmp / PROTECT_DIR_NAME)
        reopened = GraphStore(self.path)
        self.assertTrue((self.tmp / PROTECT_DIR_NAME).is_dir())
        self.assertEqual(reopened.walk('release'), {
            digests['root']: payloads['root'],
            digests['mid']: payloads['mid'],
            digests['leaf_a']: payloads['leaf_a'],
            digests['leaf_b']: payloads['leaf_b'],
        })


class SizeLimitTests(Base):
    def test_directory_size_bounds(self):
        libdir = self.tmp / 'library'
        libdir.mkdir()
        path = libdir / 'graph.sqlite'
        store = GraphStore(path)
        with store.batch() as edit:
            leaves = [edit.add(os.urandom(MAX_PAYLOAD)) for _ in range(256)]
            t1 = edit.add(b'tiny-one', [leaves[0]])
            t2 = edit.add(b'tiny-two', [t1])
            t3 = edit.add(b'tiny-three', [t2, leaves[7]])
            t4 = edit.add(b'tiny-four')
            edit.publish('keep', t3)
            edit.publish('four', t4)
        db = sqlite3.connect(path)
        try:
            self.assertLessEqual(db.execute('SELECT COUNT(*) FROM objects').fetchone()[0],
                                 256 + 4)
        finally:
            db.close()
        baseline = dir_bytes(libdir)
        store.prepare_compaction()
        store.finish_compaction()
        store.reclaim_compaction()
        store = GraphStore(path)
        store.enable_protection()
        del store
        enabled_size = dir_bytes(libdir)
        self.assertLessEqual(
            enabled_size, baseline * 1.25,
            'protected dir %d exceeds 125%% of baseline %d' % (enabled_size, baseline))

        # Reduce to three retained objects of at most 64 KiB.
        store = GraphStore(path)
        with store.batch() as edit:
            edit.remove_root('keep')
            edit.remove_root('four')
            edit.sweep()
            a = edit.add(b'alpha')
            b = edit.add(b'beta', [a])
            c = edit.add(b'gamma', [b])
            edit.publish('final', c)
            edit.sweep()
        store.reclaim_compaction()
        db = sqlite3.connect(path)
        try:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM cobjects').fetchone()[0], 3)
        finally:
            db.close()
        del store
        final_size = dir_bytes(libdir)
        self.assertLessEqual(final_size, 4 * 1024 * 1024,
                             'final dir %d exceeds 4 MiB' % final_size)


if __name__ == '__main__':
    unittest.main()
