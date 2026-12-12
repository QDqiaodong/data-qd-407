"""End-to-end choreography for cross-process build reservations.

Mirrors the task specification:

* a reclaimed compact library holds 4094 objects; two builds claim
  reservations, the first reusing a dependency with no published root, the
  second partially sharing that dependency plus an exclusive subtree;
* both builds pause in the compile stage: the duplicate claim of the first
  returns ``None``, an ordinary add is refused by the reservation, and a
  one-object step sweep followed by exactly one ordinary add restores the
  full budget;
* the first build reaches its finish call and its process exits before the
  outer batch commits; reopening keeps the old root, and reaping releases
  exactly the dead owner's one slot;
* re-claiming the same recipe yields a new ticket; replaying the old ticket
  can neither release nor finish the new claim, and the new claim commits a
  complete build with the right dependencies;
* the still-live second build keeps its slot and its dependencies available;
  only after it cancels its own claim can its exclusive rootless dependency
  be reclaimed.

Child modes:
  compile <path> <recipe_b64> <children_json> <payload_b64> <ready> <go> <done> crash
  hold    <path> <recipe_b64> <children_json> <ready> <go> <out>
"""
import base64
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from objects import GraphStore, LIMIT, _object_digest  # noqa: E402

SCRIPT = Path(__file__).resolve()

RECIPE_ONE = b'compiler recipe: build release'
RECIPE_TWO = b'compiler recipe: build release with extra'

P_SHARED_LEAF = b'shared leaf payload'
P_SHARED_DEP = b'shared dependency payload'
P_SECOND_LEAF = b'second build exclusive leaf'
P_SECOND_EXTRA = b'second build exclusive dependency'
P_OLD_LEAF = b'old release leaf'
P_OLD_ROOT = b'old release root'
P_NEW_ROOT = b'new release root built under reservation'


def b64(s):
    return base64.b64encode(s).decode()


def b64d(s):
    return base64.b64decode(s.encode())


def wait_file(path, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if Path(path).exists():
            return True
        time.sleep(0.02)
    raise TimeoutError('timed out waiting for %s' % path)


def raw_count(path):
    import sqlite3
    db = sqlite3.connect(path)
    try:
        return db.execute('SELECT COUNT(*) FROM cobjects').fetchone()[0]
    finally:
        db.close()


def raw_exists(path, digest):
    import sqlite3
    db = sqlite3.connect(path)
    try:
        return db.execute('SELECT 1 FROM cobjects WHERE digest=?',
                          (digest,)).fetchone() is not None
    finally:
        db.close()


# ---------------- child modes ----------------

def mode_compile(path, recipe_b64, children_json, payload_b64, ready, go, done, crash):
    store = GraphStore(path)
    ticket = store.claim_build(b64d(recipe_b64), json.loads(children_json))
    Path(ready).write_text(json.dumps({'ticket': ticket}))
    wait_file(go)
    with store.batch() as edit:
        digest = edit.finish_build(ticket, 'release', b64d(payload_b64))
        Path(done).write_text(json.dumps({'digest': digest, 'ticket': ticket}))
        if crash == 'crash':
            sys.stdout.flush()
            os._exit(75)
    if crash == 'crash':
        os._exit(75)


def mode_hold(path, recipe_b64, children_json, ready, go, out):
    store = GraphStore(path)
    ticket = store.claim_build(b64d(recipe_b64), json.loads(children_json))
    Path(ready).write_text(json.dumps({'ticket': ticket}))
    wait_file(go)
    cancelled = store.cancel_build(ticket)
    Path(out).write_text(json.dumps({'cancelled': cancelled, 'ticket': ticket}))


def run_child(*args, timeout=120):
    return subprocess.run([sys.executable, '-B', str(SCRIPT), *map(str, args)],
                          capture_output=True, text=True, timeout=timeout)


# ---------------- driver ----------------

def main():
    tmp = Path(tempfile.mkdtemp(prefix='reserve-accept-'))
    path = tmp / 'cache' / 'graph.sqlite'
    path.parent.mkdir(parents=True)
    print('workdir:', tmp)

    # Reclaimed compact library with one old published build.
    store = GraphStore(path)
    with store.batch() as edit:
        boot = edit.add(b'compaction bootstrap')
        edit.publish('_bootstrap', boot)
    store.prepare_compaction()
    store.finish_compaction()
    store.reclaim_compaction()
    store = GraphStore(path)
    with store.batch() as edit:
        edit.remove_root('_bootstrap')
        assert edit.sweep() == (boot,)

    with store.batch() as edit:
        shared_leaf = edit.add(P_SHARED_LEAF)
        shared_dep = edit.add(P_SHARED_DEP, [shared_leaf])
        second_leaf = edit.add(P_SECOND_LEAF)
        second_extra = edit.add(P_SECOND_EXTRA, [second_leaf])
        old_leaf = edit.add(P_OLD_LEAF)
        old_root = edit.add(P_OLD_ROOT, [old_leaf])
        edit.publish('release', old_root)
        i = 0
        while edit.db.execute('SELECT COUNT(*) FROM cobjects').fetchone()[0] < 4094:
            edit.add(('unrelated-filler-%05d' % i).encode())
            i += 1
    assert raw_count(path) == 4094, raw_count(path)
    old_closure = store.walk('release')
    assert old_closure == {old_root: P_OLD_ROOT, old_leaf: P_OLD_LEAF}
    print('library holds 4094 objects with old build release root')

    children_one = [shared_dep]
    children_two = [shared_dep, second_extra]

    # Both builds claim and then pause in the compile stage.
    ready1, go1, done1 = tmp / 'ready1', tmp / 'go1', tmp / 'done1'
    build1 = subprocess.Popen(
        [sys.executable, '-B', str(SCRIPT), 'compile', str(path),
         b64(RECIPE_ONE), json.dumps(children_one), b64(P_NEW_ROOT),
         str(ready1), str(go1), str(done1), 'crash'],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    hold_ready, hold_go, hold_out = tmp / 'hready', tmp / 'hgo', tmp / 'hout'
    build2 = subprocess.Popen(
        [sys.executable, '-B', str(SCRIPT), 'hold', str(path),
         b64(RECIPE_TWO), json.dumps(children_two),
         str(hold_ready), str(hold_go), str(hold_out)],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        wait_file(ready1)
        wait_file(hold_ready)
        ticket1 = json.loads(ready1.read_text())['ticket']
        ticket2 = json.loads(hold_ready.read_text())['ticket']
        assert isinstance(ticket1, str) and isinstance(ticket2, str)
        assert ticket1 != ticket2
        print('two builds claimed reservations and paused in compile')

        # The same recipe already has an unreleased claim: None even though
        # the two reservations plus 4094 objects leave no slot at all.
        started = time.time()
        assert store.claim_build(RECIPE_ONE, children_one) is None
        assert store.claim_build(RECIPE_TWO, children_two) is None
        assert time.time() - started < 5.0, 'duplicate claim waited on compile'
        print('duplicate claims return None while both builds are paused')

        # An ordinary add is refused by the reservations...
        started = time.time()
        try:
            with store.batch() as edit:
                edit.add(b'object that the reservations must reject')
            raise AssertionError('add unexpectedly succeeded under reservations')
        except ValueError as exc:
            assert 'budget exhausted' in str(exc)
        assert time.time() - started < 5.0, 'ordinary batch waited on compile'
        # ...but re-adding an existing payload still returns its digest.
        with store.batch() as edit:
            assert edit.add(P_SHARED_DEP, [shared_leaf]) == shared_dep
        print('ordinary add refused; existing digest still returned')

        # A one-object step sweep deletes one unrelated object and exactly one
        # ordinary write fills that position back.
        started = time.time()
        with store.batch() as edit:
            removed = edit.sweep_step(1)
        assert time.time() - started < 5.0, 'reclamation waited on compile'
        assert len(removed) == 1 and removed == tuple(sorted(removed)), removed
        assert removed[0] not in {shared_leaf, shared_dep, second_leaf,
                                  second_extra, old_leaf, old_root}
        assert raw_count(path) == 4093
        with store.batch() as edit:
            edit.add(b'one new object after one reclaim')
        assert raw_count(path) == 4094
        try:
            with store.batch() as edit:
                edit.add(b'second ordinary object must be refused')
            raise AssertionError('second add unexpectedly succeeded')
        except ValueError as exc:
            assert 'budget exhausted' in str(exc)
        print('sweep_step(1) removed one unrelated object; exactly one add fit')

        # Let the first build reach its finish call and exit before the outer
        # batch commits.
        go1.write_text('go')
        assert wait_file(done1, timeout=30)
        build1.wait(timeout=30)
        assert build1.returncode == 75, (build1.returncode, build1.stderr)
        digest1_attempt = json.loads(done1.read_text())['digest']
        assert digest1_attempt == _object_digest(P_NEW_ROOT, children_one)
        assert raw_count(path) == 4094  # nothing committed
        print('first build finished then exited before its outer commit')

        # Reopen: root is still the old build; the uncommitted add left nothing.
        store = GraphStore(path)
        assert store.walk('release') == old_closure
        assert not raw_exists(path, digest1_attempt)
        reaped = store.reap_builds()
        assert reaped == tuple(sorted(reaped))
        assert ticket1 in reaped and ticket2 not in reaped, reaped
        assert len(reaped) == 1, reaped
        print('reopened: root is old build; reaping released only the dead one')

        # Re-claim the same recipe: a fresh ticket.  Replaying the old one can
        # neither cancel nor finish it.
        new_ticket = store.claim_build(RECIPE_ONE, children_one)
        assert isinstance(new_ticket, str) and new_ticket not in (ticket1, ticket2)
        assert store.cancel_build(ticket1) is False
        try:
            with store.batch() as edit:
                edit.finish_build(ticket1, 'release', P_NEW_ROOT)
            raise AssertionError('replayed ticket unexpectedly finished the build')
        except KeyError:
            pass
        # The replayed ticket did not disturb the new claim.
        assert store.claim_build(RECIPE_ONE, children_one) is None
        # And a stray foreign ticket cannot finish it either.
        try:
            with store.batch() as edit:
                edit.finish_build(ticket2, 'release', P_NEW_ROOT)
            raise AssertionError('foreign ticket unexpectedly finished a build')
        except KeyError:
            pass
        print('same recipe re-claimed; old/foreign tickets cannot release it')

        # Commit the new claim: a complete build with the right dependencies.
        with store.batch() as edit:
            digest = edit.finish_build(new_ticket, 'release', P_NEW_ROOT)
        assert digest == _object_digest(P_NEW_ROOT, children_one)
        assert store.walk('release') == {
            digest: P_NEW_ROOT,
            shared_dep: P_SHARED_DEP,
            shared_leaf: P_SHARED_LEAF,
        }
        print('new claim committed a complete build with the shared dependency')

        # The second build is still alive: its slot stays reserved and its
        # exclusive dependencies stay stored even across a full sweep.
        assert raw_count(path) == 4095
        try:
            with store.batch() as edit:
                edit.add(b'no slot while the second build is alive')
            raise AssertionError('add succeeded while the live claim held a slot')
        except ValueError as exc:
            assert 'budget exhausted' in str(exc)
        for dep in (shared_dep, shared_leaf, second_extra, second_leaf):
            assert raw_exists(path, dep), dep[:12]
        with store.batch() as edit:
            swept = set(edit.sweep())
        assert second_extra not in swept and second_leaf not in swept, swept
        assert shared_dep not in swept and shared_leaf not in swept
        assert old_root in swept and old_leaf in swept
        assert second_extra in store.walk('release') or raw_exists(path, second_extra)
        print('live second build keeps its slot; sweep preserves its dependencies')

        # Let the second build cancel its own claim; only then can its
        # exclusive rootless dependency be reclaimed.
        hold_go.write_text('go')
        assert wait_file(hold_out, timeout=30)
        build2.wait(timeout=30)
        assert build2.returncode == 0, build2.stderr
        assert json.loads(hold_out.read_text()) == {
            'cancelled': True, 'ticket': ticket2}
        with store.batch() as edit:
            final_removed = set(edit.sweep())
        assert final_removed == {second_extra, second_leaf}, final_removed
        assert not raw_exists(path, second_extra)
        assert not raw_exists(path, second_leaf)
        assert raw_exists(path, shared_dep) and raw_exists(path, shared_leaf)
        assert store.walk('release') == {
            digest: P_NEW_ROOT,
            shared_dep: P_SHARED_DEP,
            shared_leaf: P_SHARED_LEAF,
        }
        print('after the owner cancelled, its exclusive subtree was reclaimed')
    finally:
        for proc in (build1, build2):
            if proc.poll() is None:
                proc.kill()
                proc.wait()

    assert store.reap_builds() == ()
    print('\nRESERVATION ACCEPTANCE PASSED')
    return 0


if __name__ == '__main__':
    if len(sys.argv) >= 2 and sys.argv[1] == 'compile':
        mode_compile(*sys.argv[2:10])
    elif len(sys.argv) >= 2 and sys.argv[1] == 'hold':
        mode_hold(*sys.argv[2:8])
    else:
        sys.exit(main())
