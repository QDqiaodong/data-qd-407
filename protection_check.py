"""Acceptance choreography for integrity protection on compact libraries.

Mirrors the task specification end to end:

* a damaged, indirectly depended object makes its closure unreadable while a
  healthy root stays readable, and repointing the same root name at the bad
  closure is rejected with the original root value preserved;
* step-wise and full sweeps still reclaim unreachable objects while the
  damaged reachable object stays in place and repairable;
* a repair that returns but whose outer batch never commits leaves the damage
  visible after reopen, while a later committed repair yields a byte-exact
  build after reopen;
* both an unaligned 4096-byte replacement and a still-decodable wrong body are
  covered;
* the two directory-size measurements are checked against 125% and 4 MiB.
"""
import os
import sqlite3
import sys
import tempfile
import zlib
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from objects import GraphStore, MAX_PAYLOAD, MAX_REPAIR_SPAN, PROTECT_DIR_NAME  # noqa: E402


def dir_bytes(directory):
    return sum(entry.stat().st_size for root, _dirs, files in os.walk(directory)
               for entry in [Path(root) / f for f in files] if entry.is_file())


def replace_span(store, digest, start, length, xor=0xA5):
    body = bytearray(store.fixture_body(digest))
    assert start + length <= len(body)
    for i in range(start, start + length):
        body[i] ^= xor
    store.fixture_body(digest, bytes(body))


def main():
    tmp = Path(tempfile.mkdtemp(prefix='protect-accept-'))
    print('workdir:', tmp)

    # ---------------- size library ----------------
    libdir = tmp / 'library'
    libdir.mkdir()
    path = libdir / 'graph.sqlite'
    store = GraphStore(path)
    with store.batch() as edit:
        leaves = [edit.add(os.urandom(MAX_PAYLOAD)) for _ in range(256)]
        t1 = edit.add(b'tiny one', [leaves[0]])
        t2 = edit.add(b'tiny two', [t1])
        t3 = edit.add(b'tiny three', [t2, leaves[9]])
        t4 = edit.add(b'tiny four')
        edit.publish('keep', t3)
        edit.publish('four', t4)
        # Reachable working graph used by the damage choreography.
        deep_leaf = edit.add(os.urandom(9000))          # incompressible
        deep_mid = edit.add(b'deep middle', [deep_leaf])
        hot_root = edit.add(b'hot root', [deep_mid])
        edit.publish('hot', hot_root)
        safe_leaf = edit.add(b'safe leaf')
        safe_root = edit.add(b'safe root', [safe_leaf])
        edit.publish('healthy', safe_root)
        # Unreachable objects for the sweep checks.
        junk_leaf = edit.add(b'junk leaf')
        junk_parent = edit.add(b'junk parent', [junk_leaf])
        junk_top = edit.add(b'junk top', [junk_parent])
        junk_solo = edit.add(b'junk solo')

    db = sqlite3.connect(path)
    object_total = db.execute('SELECT COUNT(*) FROM objects').fetchone()[0]
    db.close()
    assert object_total <= 256 + 4 + 12, object_total
    baseline = dir_bytes(libdir)

    store.prepare_compaction()
    store.finish_compaction()
    store.reclaim_compaction()
    store = GraphStore(path)
    store.enable_protection()
    store.enable_protection()  # idempotent
    del store
    enabled_size = dir_bytes(libdir)
    print('enabled dir %.2f MiB vs pre-enable %.2f MiB (ratio %.4f)'
          % (enabled_size / 1048576, baseline / 1048576, enabled_size / baseline))
    assert enabled_size <= baseline * 1.25, (enabled_size, baseline)
    first_measurement = enabled_size

    # ---------------- damage an indirect dependency ----------------
    store = GraphStore(path)
    expected_hot = store.walk('hot')
    expected_healthy = store.walk('healthy')

    # Case 1: unaligned 4096-byte equal-length replacement on the leaf that
    # hot depends on only indirectly.
    replace_span(store, deep_leaf, start=137, length=MAX_REPAIR_SPAN)
    store = GraphStore(path)

    try:
        store.walk('hot')
        raise AssertionError('walk on damaged closure must fail')
    except ValueError:
        print('damaged hot closure rejected by walk()')
    assert store.walk('healthy') == expected_healthy
    print('healthy root still readable byte-for-byte')

    roots_before = dict(sqlite3.connect(path).execute('SELECT name, digest FROM croots'))
    try:
        with store.batch() as edit:
            edit.publish('hot', hot_root)
        raise AssertionError('publishing the damaged closure must be rejected')
    except ValueError:
        print('publish of damaged closure (indirect member) rejected')
    roots_after = dict(sqlite3.connect(path).execute('SELECT name, digest FROM croots'))
    assert roots_before == roots_after
    print('target root name kept its original value')
    assert store.walk('healthy') == expected_healthy

    # ---------------- sweeps while damage is present ----------------
    with store.batch() as edit:
        step1 = edit.sweep_step(2)
    assert len(step1) == 2 and step1 == tuple(sorted(step1))
    with store.batch() as edit:
        step2 = edit.sweep_step(32)
    with store.batch() as edit:
        rest = edit.sweep()
    reclaimed = set(step1) | set(step2) | set(rest)
    assert {junk_leaf, junk_parent, junk_top, junk_solo} <= reclaimed
    # The damaged reachable object must survive and stay damaged.
    db = sqlite3.connect(path)
    assert db.execute('SELECT 1 FROM cobjects WHERE digest=?',
                      (deep_leaf,)).fetchone() is not None
    db.close()
    try:
        store.walk('hot')
        raise AssertionError('damage must still be present after sweeps')
    except ValueError:
        print('step + full sweep reclaimed unreachable objects; damage preserved')

    # ---------------- repair rolled back at the outer batch ----------------
    try:
        with store.batch() as edit:
            changed = edit.repair_object(deep_leaf)
            assert changed is True
            raise RuntimeError('deliberate outer abort')
    except RuntimeError as exc:
        assert 'deliberate outer abort' in str(exc)
    reopened = GraphStore(path)
    try:
        reopened.walk('hot')
        raise AssertionError('rolled-back repair must not persist')
    except ValueError:
        print('repair that never committed left the damage visible after reopen')

    # ---------------- committed repair, byte-exact after reopen ----------------
    with reopened.batch() as edit:
        assert edit.repair_object(deep_leaf) is True
    final = GraphStore(path)
    assert final.walk('hot') == expected_hot
    with final.batch() as edit:
        assert edit.repair_object(deep_leaf) is False
    print('committed repair restored a byte-exact build; healthy repair returns False')

    # ---------------- still-decodable wrong body ----------------
    import random
    rng = random.Random(4242)
    payload = bytes(rng.getrandbits(8) for _ in range(1000))
    with final.batch() as edit:
        wrong_digest = edit.add(payload)
        edit.publish('wrong-root', wrong_digest)
    body = bytearray(final.fixture_body(wrong_digest))
    assert len(body) == 2 + 5 + len(payload) + 4
    original_trailer = bytes(body[-4:])
    modified, new_trailer, span = None, None, None
    for candidate_span in (1, 2):
        for delta in range(1, 256):
            candidate = bytearray(payload)
            for k in range(candidate_span):
                candidate[-1 - k] ^= delta
            trailer = zlib.adler32(bytes(candidate)).to_bytes(4, 'big')
            if all(a != b for a, b in zip(trailer, original_trailer)):
                modified, new_trailer, span = candidate, trailer, candidate_span
                break
        if modified is not None:
            break
    assert modified is not None
    body[len(body) - 4 - span:len(body) - 4] = modified[-span:]
    body[-4:] = new_trailer
    decoded = zlib.decompress(bytes(body))
    assert decoded == bytes(modified) and decoded != payload
    final.fixture_body(wrong_digest, bytes(body))
    try:
        GraphStore(path).walk('wrong-root')
        raise AssertionError('decodable-but-wrong body must fail verification')
    except ValueError:
        print('still-decodable wrong body rejected by digest verification')
    with GraphStore(path).batch() as edit:
        assert edit.repair_object(wrong_digest) is True
    assert GraphStore(path).walk('wrong-root') == {wrong_digest: payload}
    print('decodable-wrong object repaired byte-exactly')

    # ---------------- second directory measurement ----------------
    store = GraphStore(path)
    with store.batch() as edit:
        edit.remove_root('keep')
        edit.remove_root('four')
        edit.remove_root('hot')
        edit.remove_root('healthy')
        edit.remove_root('wrong-root')
        edit.sweep()
        a = edit.add(b'alpha')
        b = edit.add(b'beta', [a])
        c = edit.add(b'gamma', [b])
        edit.publish('final', c)
        edit.sweep()
    store.reclaim_compaction()
    db = sqlite3.connect(path)
    remaining = db.execute('SELECT COUNT(*) FROM cobjects').fetchone()[0]
    db.close()
    assert remaining == 3, remaining
    del store
    final_size = dir_bytes(libdir)
    print('final dir %.3f MiB with %d retained objects (limit 4 MiB)'
          % (final_size / 1048576, remaining))
    assert final_size <= 4 * 1024 * 1024, final_size
    assert first_measurement <= baseline * 1.25
    assert (Path(libdir) / PROTECT_DIR_NAME).is_dir()

    print('\nPROTECTION ACCEPTANCE PASSED')
    return 0


if __name__ == '__main__':
    sys.exit(main())
