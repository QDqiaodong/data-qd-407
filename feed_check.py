"""End-to-end choreography for the ordered build feed.

Mirrors the acceptance sequence from the task specification:

* a reclaimed compact library enables ``feed('release')``; the two builds
  committed afterwards are delivered as seq 1 and seq 2 (the second closure
  still contains the first root and a shared object used by build three);
* a third repoint whose batch also runs a step sweep and a full sweep hits
  the two-unacked queue cap: ``OverflowError`` rolls the repoint, the add and
  both reclamations back;
* the same third-build candidate then pauses inside its batch body while
  another process peeks the committed head, acknowledges seq 1 (visible to the
  still-open publisher transaction at commit time) and reads seq 2 byte for
  byte; releasing the candidate commits build three together with delivery 3;
* after reopening ``walk('release')`` reads build three while the deployment
  side reads delivery two first and delivery three afterwards;
* the objects the two reclamation routes actually deleted from build two can
  neither be republished nor referenced, feed copies still deliver the bytes,
  and the 4096 main-graph slots can be refilled;
* replaying the full-queue setup with the publisher killed before commit keeps
  the durable acknowledgement of seq 1, the old root (build two), delivery two
  and produces no delivery three.

Child modes:
  candidate <path> <shared_digest> <ready> <go> <done>
  consumer  <path> <ack_seq> <out>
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
from objects import GraphStore, LIMIT, _object_digest  # noqa: E402

SCRIPT = Path(__file__).resolve()

# Fixed payloads make every digest reproducible across the two libraries.
P_L1 = b'build-one leaf payload'
P_R1 = b'build-one root payload'
P_S = b'shared runtime object, reused by build two and build three'
P_R2 = b'build-two root payload (contains build-one root and shared leaf)'
P_R3 = b'build-three root payload (reuses the shared leaf)'


def b64d(s):
    return base64.b64decode(s.encode())


def dump_mapping(mapping):
    return {d: base64.b64encode(p).decode() for d, p in mapping.items()}


def load_mapping(text):
    return {d: b64d(p) for d, p in json.loads(text).items()}


def wait_file(path, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if Path(path).exists():
            return True
        time.sleep(0.02)
    raise TimeoutError('timed out waiting for %s' % path)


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


def feed_rows(path):
    """Return (seq, root_digest, acked) joining main deliveries and acks."""
    db = sqlite3.connect(path)
    try:
        db.execute('ATTACH DATABASE ? AS feedack', (str(path) + '.feed',))
        return db.execute(
            'SELECT d.seq, d.root_digest, CASE WHEN a.seq IS NOT NULL THEN 1 ELSE 0 END '
            'FROM feed_deliveries d LEFT JOIN feedack.feed_acks a ON a.seq = d.seq '
            'ORDER BY d.seq').fetchall()
    finally:
        db.close()


def run_child(*args, timeout=120):
    return subprocess.run([sys.executable, '-B', str(SCRIPT), *map(str, args)],
                          capture_output=True, text=True, timeout=timeout)


# ---------------- child modes ----------------

def mode_candidate(path, shared_digest, ready, go, done):
    """Third-build candidate: add/republish + step + full sweep, then pause."""
    store = GraphStore(path)
    with store.batch() as edit:
        r3 = edit.add(P_R3, [shared_digest])
        edit.publish('release', r3)
        step_removed = list(edit.sweep_step(1))
        full_removed = list(edit.sweep())
        Path(ready).write_text(json.dumps({
            'r3': r3,
            'step': step_removed,
            'swept': full_removed,
        }))
        wait_file(go)
    Path(done).write_text('done')


def mode_consumer(path, ack_seq, out):
    """Read the head, acknowledge one seq, then read the new head."""
    store = GraphStore(path)
    first = store.peek_feed()
    acked = store.ack_feed(int(ack_seq))
    second = store.peek_feed()
    payload = {
        'first': [first[0], first[1]] if first is not None else None,
        'ack': acked,
        'second': ([second[0], second[1], dump_mapping(second[2])]
                   if second is not None else None),
    }
    Path(out).write_text(json.dumps(payload))


# ---------------- shared setup ----------------

def setup_two_builds(path):
    """Reclaim a compact library, enable the feed and commit builds 1 and 2.

    Returns the digest/payload expectations for the choreography.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    store = GraphStore(path)
    # Bootstrap the layout through compaction/reclaim on a throwaway root.
    with store.batch() as edit:
        boot = edit.add(b'compaction bootstrap object')
        edit.publish('_bootstrap', boot)
    store.prepare_compaction()
    store.finish_compaction()
    store.reclaim_compaction()
    store = GraphStore(path)
    # Remove the bootstrap so the deterministic unreachable chain is exactly
    # the superseded build-one/build-two objects.
    with store.batch() as edit:
        edit.remove_root('_bootstrap')
        assert edit.sweep() == (boot,)
    store.enable_feed('release')
    store.enable_feed('release')  # repeated same subscription: no side effect

    with store.batch() as edit:
        l1 = edit.add(P_L1)
        r1 = edit.add(P_R1, [l1])
        edit.publish('release', r1)

    with store.batch() as edit:
        s = edit.add(P_S)
        r2 = edit.add(P_R2, [r1, s])
        edit.publish('release', r2)

    r3 = _object_digest(P_R3, sorted([s]))
    return {
        'l1': l1, 'r1': r1, 's': s, 'r2': r2, 'r3': r3,
        'C1': {r1: P_R1, l1: P_L1},
        'C2': {r2: P_R2, r1: P_R1, s: P_S, l1: P_L1},
        'C3': {r3: P_R3, s: P_S},
    }


def run_paused_candidate(tmp, path, info, label):
    """Spawn the paused third-build candidate and return (proc, files)."""
    ready = tmp / ('%s_ready' % label)
    go = tmp / ('%s_go' % label)
    done = tmp / ('%s_done' % label)
    for f in (ready, go, done):
        if f.exists():
            f.unlink()
    proc = subprocess.Popen(
        [sys.executable, '-B', str(SCRIPT), 'candidate',
         str(path), info['s'], str(ready), str(go), str(done)],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    wait_file(ready)
    body = json.loads(ready.read_text())
    return proc, {'ready': ready, 'go': go, 'done': done}, body


def consumer_ack_head(tmp, path, ack_seq, label):
    """Run the consumer child and time the cross-process head read + ack."""
    out = tmp / ('%s_consumer.json' % label)
    started = time.time()
    result = run_child('consumer', str(path), ack_seq, str(out))
    elapsed = time.time() - started
    assert result.returncode == 0, result.stderr
    return json.loads(out.read_text()), elapsed


# ---------------- driver ----------------

def main():
    tmp = Path(tempfile.mkdtemp(prefix='feed-accept-'))
    print('workdir:', tmp)

    # ============ Library 1: full happy + overflow choreography ============
    path = tmp / 'cache' / 'graph.sqlite'
    info = setup_two_builds(path)
    r1, r2, r3, s = info['r1'], info['r2'], info['r3'], info['s']
    C1, C2, C3 = info['C1'], info['C2'], info['C3']

    store = GraphStore(path)
    assert compact_count(path) == 4, compact_count(path)

    # The two builds were delivered in commit order, seq from 1, and peeking
    # never consumes: the head is still seq 1.
    head = store.peek_feed()
    assert head == (1, r1, C1), head[:2]
    assert store.peek_feed() == (1, r1, C1)
    deliveries = feed_rows(path)
    assert [row[0] for row in deliveries] == [1, 2]
    assert [row[2] for row in deliveries] == [0, 0]
    print('two builds delivered as seq 1 (%s) and seq 2 (%s); queue full'
          % (r1[:12], r2[:12]))

    # ---- Third attempt with step + full reclamation: queue is full ----
    step_seen = full_seen = None
    try:
        with store.batch() as edit:
            r3_try = edit.add(P_R3, [s])
            assert r3_try == r3
            edit.publish('release', r3_try)
            step_seen = edit.sweep_step(1)
            full_seen = edit.sweep()
        raise AssertionError('full queue must raise OverflowError')
    except OverflowError as exc:
        print('full-queue third batch rejected with OverflowError:', exc)
    assert step_seen == (r2,), step_seen
    assert set(full_seen) == {r1, info['l1']}, full_seen
    # The whole batch was revoked: pointer, new object and deletions.
    assert store.walk('release') == C2
    assert compact_count(path) == 4
    for digest in (r1, info['l1'], s, r2):
        assert compact_exists(path, digest), digest
    assert not compact_exists(path, r3)
    assert feed_rows(path) == [(1, r1, 0), (2, r2, 0)]
    print('overflow rollback restored release=build2 and every reclaimed slot')

    # ---- Same candidate pauses inside its batch body --------------------
    cand, files, body = run_paused_candidate(tmp, path, info, 'cand1')
    try:
        assert body['r3'] == r3
        assert body['step'] == [r2], body
        assert set(body['swept']) == {r1, info['l1']}, body
        print('candidate paused in-batch after sweep_step(1)=%s sweep=%s'
              % ([d[:12] for d in body['step']],
                 [d[:12] for d in body['swept']]))

        # Another process reads the committed head and confirms seq 1 while
        # the publisher still holds the main write transaction.
        cinfo, elapsed = consumer_ack_head(tmp, path, 1, 'cons1')
        assert elapsed < 5.0, 'consumer took %.3fs' % elapsed
        assert cinfo['first'] == [1, r1], cinfo['first']
        assert cinfo['ack'] is True
        second_seq, second_root, second_map = cinfo['second']
        assert (second_seq, second_root) == (2, r2)
        assert load_mapping(json.dumps(second_map)) == C2
        print('cross-process consumer read+acked head in %.3fs; '
              'seq 2 still byte-exact while publisher is paused' % elapsed)

        # The ack committed by the other process is visible in this process
        # before the candidate's body exits.
        head = store.peek_feed()
        assert head == (2, r2, C2), (head[0], head[1])
        assert store.ack_feed(1) is False  # replay of the durable confirmation

        # Release the publisher: its commit must admit delivery 3 now that
        # only seq 2 remains unacknowledged.
        files['go'].write_text('go')
        assert wait_file(files['done'], timeout=30)
        cand.wait(timeout=30)
        assert cand.returncode == 0, cand.stderr
        print('paused candidate committed; third build + delivery 3 landed')
    finally:
        if cand.poll() is None:
            cand.kill()
            cand.wait()

    # ---- Reopen: current root is build three; feed order is two then three
    store = GraphStore(path)
    assert store.walk('release') == C3
    print('reopened: walk(release) reads third build (%d objects)' % len(C3))

    head = store.peek_feed()
    assert head == (2, r2, C2), (head is not None and head[0], head is not None and head[1])
    assert store.ack_feed(2) is True
    head = store.peek_feed()
    assert head == (3, r3, C3), (head is not None and head[0], head is not None and head[1])
    print('deployment read delivery 2 byte-for-byte, then delivery 3')
    assert store.ack_feed(3) is True
    assert store.ack_feed(1) is False
    assert store.ack_feed(2) is False
    assert store.ack_feed(3) is False
    try:
        store.ack_feed(4)
        raise AssertionError('ack of never-delivered seq must raise ValueError')
    except ValueError:
        pass
    assert store.peek_feed() is None
    print('ack state machine: first True, replays False, foreign seq ValueError')

    # ---- Objects deleted by the two reclamation routes are gone from main
    for dead, route in ((r2, 'sweep_step'), (r1, 'sweep'), (info['l1'], 'sweep')):
        assert not compact_exists(path, dead), (dead, route)
        try:
            with store.batch() as edit:
                edit.publish('revive-' + route, dead)
            raise AssertionError('publishing reclaimed %s via %s succeeded'
                                 % (dead[:12], route))
        except KeyError as exc:
            assert exc.args[0] == dead
        try:
            with store.batch() as edit:
                edit.add(b'cannot reference reclaimed ' + dead[:8].encode(), [dead])
            raise AssertionError('referencing reclaimed %s succeeded' % dead[:12])
        except KeyError:
            pass
    assert compact_count(path) == len(C3) == 2
    print('build-two objects removed by sweep_step/sweep cannot be published '
          'or referenced; main graph holds only the shared closure')

    # The feed subscription does not consume fixed-view capacity.
    vids = [store.open_view('release') for _ in range(4)]
    assert len(set(vids)) == 4
    try:
        store.open_view('release')
        raise AssertionError('feed must not occupy fixed-view slots')
    except ValueError:
        pass
    for vid in vids:
        store.close_view(vid)
    print('feed uses no fixed-view slots; view cap remains four')

    # ---- Refill the original 4096 slots ----
    with store.batch() as edit:
        i = 0
        while edit.db.execute('SELECT COUNT(*) FROM cobjects').fetchone()[0] < LIMIT:
            edit.add(('feed-refill-filler-%05d' % i).encode())
            i += 1
    assert compact_count(path) == LIMIT
    assert store.walk('release') == C3
    try:
        with store.batch() as edit:
            edit.add(b'one object beyond the budget')
        raise AssertionError('budget overflow add unexpectedly succeeded')
    except ValueError as exc:
        assert 'budget exhausted' in str(exc)
    print('main graph refilled to the original %d slots; next add rejected' % LIMIT)

    # ============ Library 2: same full queue, publisher exits pre-commit ====
    path2 = tmp / 'crash' / 'graph.sqlite'
    info2 = setup_two_builds(path2)
    r1b, r2b, l1b, sb = info2['r1'], info2['r2'], info2['l1'], info2['s']
    C2b = info2['C2']

    cand2, files2, body2 = run_paused_candidate(tmp, path2, info2, 'cand2')
    try:
        assert body2['step'] == [r2b]
        assert set(body2['swept']) == {r1b, l1b}
        cinfo2, elapsed2 = consumer_ack_head(tmp, path2, 1, 'cons2')
        assert elapsed2 < 5.0, elapsed2
        assert cinfo2['ack'] is True
        assert cinfo2['second'][0] == 2
        assert load_mapping(json.dumps(cinfo2['second'][2])) == C2b
        print('crash replay: consumer acked seq 1 in %.3fs; seq 2 verified'
              % elapsed2)

        # Publisher exits (SIGKILL) while still inside the batch body, before
        # any commit / feed delivery three.
        cand2.kill()
        cand2.wait(timeout=30)
        assert cand2.returncode == -9, cand2.returncode
    finally:
        if cand2.poll() is None:
            cand2.kill()
            cand2.wait()
    time.sleep(0.2)

    # Reopen: the acknowledgement, the old root and delivery two survive;
    # the uncommitted third candidate left no delivery and no graph change.
    reopened = GraphStore(path2)
    assert reopened.walk('release') == C2b
    head = reopened.peek_feed()
    assert head is not None and head[0] == 2 and head[1] == r2b and head[2] == C2b
    assert reopened.ack_feed(1) is False
    assert feed_rows(path2) == [(1, r1b, 1), (2, r2b, 0)], feed_rows(path2)
    assert compact_count(path2) == 4
    for digest in (r1b, l1b, sb, r2b):
        assert compact_exists(path2, digest), digest
    assert not compact_exists(path2, info2['r3'])
    print('after pre-commit publisher exit + reopen: ack of seq 1 kept, '
          'release still build two, delivery 2 readable, no delivery 3')

    print('\nFEED ACCEPTANCE PASSED')
    return 0


if __name__ == '__main__':
    if len(sys.argv) >= 2 and sys.argv[1] in ('candidate', 'consumer'):
        mode = sys.argv[1]
        if mode == 'candidate':
            mode_candidate(*sys.argv[2:7])
        else:
            mode_consumer(*sys.argv[2:6])
    else:
        sys.exit(main())
