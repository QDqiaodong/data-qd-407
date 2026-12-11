"""Faithful reproduction of the task's acceptance choreography.

Modes (child processes):
  suspend   <path> <new_root> <ready> <go> <done>
  openview  <path> <name> <out>
  readview  <path> <vid> <out>
  crashstep <path> <out>
  legacywrite <path> <out>            # attempt a write through the old layout
  idlehold  <path> <ready> <go> <out> # hold a connection open across a switch

Default mode runs the full acceptance and prints ACCEPTANCE PASSED.
  --compact runs the compact-storage choreography instead and prints
  COMPACTION ACCEPTANCE PASSED.
"""
import base64
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from objects import GraphStore, LIMIT  # noqa: E402

SCRIPT = Path(__file__).resolve()


def b64d(s):
    return base64.b64decode(s.encode())


def dump_mapping(mapping):
    return {d: base64.b64encode(p).decode() for d, p in mapping.items()}


def load_mapping(text):
    return {d: b64d(p) for d, p in json.loads(text).items()}


def wait_file(path, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if Path(path).exists():
            return True
        time.sleep(0.02)
    raise TimeoutError('timed out waiting for %s' % path)


def raw_count(path):
    db = sqlite3.connect(path)
    try:
        return db.execute('SELECT COUNT(*) FROM objects').fetchone()[0]
    finally:
        db.close()


def raw_exists(path, digest):
    db = sqlite3.connect(path)
    try:
        return db.execute('SELECT 1 FROM objects WHERE digest=?', (digest,)).fetchone() is not None
    finally:
        db.close()


# ---------------- child modes ----------------

def mode_suspend(path, new_root, ready, go, done):
    store = GraphStore(path)
    with store.batch() as edit:
        edit.publish('release', new_root)
        Path(ready).write_text('ready')
        wait_file(go)
    Path(done).write_text('done')


def mode_openview(path, name, out):
    vid = GraphStore(path).open_view(name)
    Path(out).write_text(vid)


def mode_readview(path, vid, out):
    mapping = GraphStore(path).walk_view(vid)
    Path(out).write_text(json.dumps(dump_mapping(mapping)))


def mode_crashstep(path, out):
    store = GraphStore(path)
    with store.batch() as edit:
        removed = edit.sweep_step(1)
        Path(out).write_text(json.dumps(list(removed)))
        sys.stdout.flush()
        os._exit(75)  # crash before the outer batch commits


def mode_legacywrite(path, out):
    # Simulates the pre-change client's batch entry point by writing the old
    # row tables directly.  After a switch this must be rejected.
    db = sqlite3.connect(path)
    try:
        db.execute('BEGIN IMMEDIATE')
        db.execute("INSERT INTO roots(name, digest) VALUES('legacy-late', ?)", ('0' * 64,))
        db.commit()
    except Exception as exc:  # noqa: BLE001 - the outcome is the assertion
        Path(out).write_text(type(exc).__name__ + ':' + str(exc))
    else:
        Path(out).write_text('WROTE')
    finally:
        db.close()


def mode_idlehold(path, ready, go, out):
    db = sqlite3.connect(path)
    try:
        db.execute('SELECT COUNT(*) FROM objects').fetchone()  # idle, no lock
        Path(ready).write_text('ready')
        wait_file(go)
        try:
            db.execute('BEGIN IMMEDIATE')
            db.execute("REPLACE INTO roots VALUES('legacy-idle', ?)", ('0' * 64,))
            db.commit()
        except Exception as exc:  # noqa: BLE001
            Path(out).write_text(type(exc).__name__ + ':' + str(exc))
        else:
            Path(out).write_text('WROTE')
    finally:
        db.close()


def run_child(*args, timeout=60):
    return subprocess.run([sys.executable, '-B', str(SCRIPT), *args],
                          capture_output=True, text=True, timeout=timeout)


# ---------------- acceptance driver ----------------

def main():
    tmp = Path(tempfile.mkdtemp(prefix='view-accept-'))
    path = tmp / 'graph.sqlite'
    print('workdir:', tmp)
    store = GraphStore(path)

    # Fill the main graph to the original 4096-object budget.
    with store.batch() as edit:
        old_leaf = edit.add(b'old compiler runtime')
        old_root = edit.add(b'OLD release closure payload', [old_leaf])
        new_leaf = edit.add(b'new compiler runtime')
        new_root = edit.add(b'NEW release closure payload', [new_leaf])
        i = 0
        while edit.db.execute('SELECT COUNT(*) FROM objects').fetchone()[0] < LIMIT:
            edit.add(('filler-object-%05d' % i).encode())
            i += 1
        edit.publish('release', old_root)
    assert raw_count(path) == LIMIT, raw_count(path)
    old_closure = store.walk('release')
    new_closure = {new_root: b'NEW release closure payload', new_leaf: b'new compiler runtime'}
    assert old_closure == {old_root: b'OLD release closure payload', old_leaf: b'old compiler runtime'}
    print('filled main graph to', LIMIT, '; old_root =', old_root[:12], 'new_root =', new_root[:12])

    # Builder suspends inside the transaction that repoints release.
    ready, go, done = tmp / 'ready', tmp / 'go', tmp / 'done'
    susp = subprocess.Popen([sys.executable, '-B', str(SCRIPT), 'suspend',
                             str(path), new_root, str(ready), str(go), str(done)],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        wait_file(ready)
        # Reader (separate process) opens the view BEFORE the rewrite commits.
        vid_out = tmp / 'vid.txt'
        r = run_child('openview', str(path), 'release', str(vid_out))
        assert r.returncode == 0, r.stderr
        vid = vid_out.read_text().strip()
        assert isinstance(vid, str) and vid and vid != old_root and vid != new_root
        print('reader opened view while rewrite uncommitted:', vid)

        # Let the builder commit the pointer change.
        go.write_text('go')
        assert wait_file(done, timeout=30)
        susp.wait(timeout=30)
        assert susp.returncode == 0, susp.stderr
    finally:
        if susp.poll() is None:
            susp.kill()

    # Current root sees the new closure.
    assert store.walk('release') == new_closure, store.walk('release')
    print('after commit: walk(release) -> new closure')

    # Another process reads the OLD closure by view id.
    view_out = tmp / 'oldview.json'
    r = run_child('readview', str(path), vid, str(view_out))
    assert r.returncode == 0, r.stderr
    cross_process_old = load_mapping(view_out.read_text())
    assert cross_process_old == old_closure, cross_process_old
    print('another process read old closure via view id:', sorted(cross_process_old))

    # A limit-1 sweep returns, then the process crashes before outer commit.
    step_out = tmp / 'step.json'
    cr = subprocess.run([sys.executable, '-B', str(SCRIPT), 'crashstep',
                        str(path), str(step_out)], capture_output=True, text=True, timeout=30)
    assert cr.returncode == 75, (cr.returncode, cr.stdout, cr.stderr)
    crashed_removed = tuple(json.loads(step_out.read_text()))
    assert len(crashed_removed) == 1 and crashed_removed == tuple(sorted(crashed_removed))
    d_digest = crashed_removed[0]
    print('crashed limit-1 step returned digest:', d_digest[:12])

    # Reopen: main graph is still full; the returned digest is publishable.
    store = GraphStore(path)
    assert raw_count(path) == LIMIT, raw_count(path)
    assert raw_exists(path, d_digest)
    salvage_closure_expected = store.walk  # noqa
    with store.batch() as edit:
        edit.publish('salvage', d_digest)
    salvage_closure = store.walk('salvage')
    assert d_digest in salvage_closure
    print('reopened with full graph; published crashed digest as root salvage with',
          len(salvage_closure), 'objects')

    # One committed limit-1 reclamation frees exactly one slot -> exactly one add.
    with store.batch() as edit:
        removed = edit.sweep_step(1)
    assert len(removed) == 1 and removed == tuple(sorted(removed))
    assert d_digest not in removed  # salvage root protects it
    assert raw_count(path) == LIMIT - 1
    with store.batch() as edit:
        added = edit.add(b'one new object after one reclaim')
    assert raw_count(path) == LIMIT
    try:
        with store.batch() as edit:
            edit.add(b'second new object must hit budget')
        raise AssertionError('second add unexpectedly succeeded')
    except ValueError as exc:
        assert 'budget exhausted' in str(exc)
    print('committed sweep_step(1) freed one slot; exactly one new object could be added')

    # Continue stepping while the later-published salvage root must survive.
    seen_removed = []
    for round_i in range(6):
        with store.batch() as edit:
            removed = edit.sweep_step(32)
        assert removed == tuple(sorted(removed))
        seen_removed.extend(removed)
        assert not (set(removed) & set(salvage_closure)), removed
        assert store.walk('salvage') == salvage_closure
        assert store.walk_view(vid) == old_closure  # in-process view stays stable
    print('six sweep_step(32) rounds preserved salvage root and the fixed view')

    # Remove the later root, then step-sweep the unreachable set to empty.
    with store.batch() as edit:
        edit.remove_root('salvage')
    all_removed = []
    for round_i in range(500):
        with store.batch() as edit:
            removed = edit.sweep_step(32)
        if not removed:
            break
        assert removed == tuple(sorted(removed))
        all_removed.extend(removed)
    else:
        raise AssertionError('sweep_step never drained')
    assert all_removed, 'expected some reclamation after removing salvage'
    print('step sweep drained unreachable set after removing salvage;',
          len(all_removed), 'digests reclaimed across rounds')

    # Only the current release (new closure) remains in the main graph.
    remaining = raw_count(path)
    assert remaining == len(new_closure), remaining
    assert store.walk('release') == new_closure

    # Old view still reads the complete old closure, from yet another process.
    view_out2 = tmp / 'oldview2.json'
    r = run_child('readview', str(path), vid, str(view_out2))
    assert r.returncode == 0, r.stderr
    assert load_mapping(view_out2.read_text()) == old_closure
    assert store.walk_view(vid) == old_closure
    print('old view still reads complete old closure after main graph drained to', remaining)

    # The reclaimed original root digest can no longer be published.
    assert not raw_exists(path, old_root)
    try:
        with store.batch() as edit:
            edit.publish('revive-old', old_root)
        raise AssertionError('publishing reclaimed old root unexpectedly succeeded')
    except KeyError as exc:
        assert exc.args[0] == old_root
    # Nor can it be referenced as a child of a new object.
    try:
        with store.batch() as edit:
            edit.add(b'cannot reference reclaimed digest', [old_root])
        raise AssertionError('referencing reclaimed digest unexpectedly succeeded')
    except KeyError:
        pass
    print('reclaimed original root cannot be published or referenced in the current graph')

    # close_view semantics.
    store.close_view(vid)
    store.close_view(vid)  # idempotent
    try:
        store.walk_view(vid)
        raise AssertionError('walk_view after close must raise KeyError')
    except KeyError as exc:
        assert exc.args[0] == vid
    print('close_view is idempotent and subsequent walk_view raises KeyError')

    # Missing root -> KeyError.
    try:
        store.open_view('does-not-exist')
        raise AssertionError('open_view on missing root must raise KeyError')
    except KeyError as exc:
        assert exc.args[0] == 'does-not-exist'

    # Four open views max, ValueError on the fifth; closing frees a slot.
    ids = [store.open_view('release') for _ in range(4)]
    assert len(set(ids)) == 4 and all(isinstance(x, str) for x in ids)
    closed_id = ids[0]
    store.close_view(closed_id)
    replacement = store.open_view('release')
    assert replacement not in ids
    try:
        store.open_view('release')
        raise AssertionError('fifth open view must raise ValueError')
    except ValueError:
        pass
    for vid2 in ids[1:] + [replacement]:
        store.close_view(vid2)
    print('view cap of 4 enforced; close frees capacity; ids unique and non-reused')

    # Invalid sweep_step limits.
    with store.batch() as edit:
        for bad in (0, -1, 33, 100, 1.0, '2', None, True):
            try:
                edit.sweep_step(bad)
                raise AssertionError('limit %r must raise ValueError' % (bad,))
            except ValueError:
                pass
        assert edit.sweep_step(1) == ()
        assert edit.sweep_step(32) == ()
    print('sweep_step validates limit to integers in [1, 32]; empty graph returns ()')

    # Legacy full sweep() still works and preserves confirmed views.
    ghost = None
    with store.batch() as edit:
        ghost = edit.add(b'legacy-sweep-ghost')
    vid3 = store.open_view('release')
    with store.batch() as edit:
        swept = edit.sweep()
    assert swept == (ghost,), swept
    assert store.walk_view(vid3) == new_closure
    store.close_view(vid3)
    print('legacy sweep() reclaims all unreachable and preserves fixed views')

    print('\nACCEPTANCE PASSED')
    return 0


if __name__ == '__main__':
    if len(sys.argv) >= 2 and sys.argv[1] in (
            'suspend', 'openview', 'readview', 'crashstep', 'legacywrite', 'idlehold'):
        mode = sys.argv[1]
        if mode == 'suspend':
            mode_suspend(*sys.argv[2:7])
        elif mode == 'openview':
            mode_openview(*sys.argv[2:5])
        elif mode == 'readview':
            mode_readview(*sys.argv[2:5])
        elif mode == 'crashstep':
            mode_crashstep(*sys.argv[2:4])
        elif mode == 'legacywrite':
            mode_legacywrite(*sys.argv[2:4])
        elif mode == 'idlehold':
            mode_idlehold(*sys.argv[2:6])
    elif '--compact' in sys.argv:
        from compaction_check import main as compaction_main
        sys.exit(compaction_main())
    else:
        sys.exit(main())
