"""Independent end-to-end verification for durable drafts."""
import base64
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PROJECT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT))
from objects import GraphStore, LIMIT, _object_digest  # noqa: E402

SCRIPT = Path(__file__).resolve()

P_OLD_LEAF = b'old source leaf payload'
P_OLD_ROOT = b'old source root payload'
P_NEW_LEAF = b'new source leaf payload'
P_NEW_ROOT = b'new source root payload'
P_RELEASE_BASE = b'original release baseline payload'
P_DRAFT_LEAF = b'draft added dependency payload'
P_DRAFT_ROOT = b'draft candidate release root payload'


def b64d(s):
    return base64.b64decode(s.encode())


def wait_file(path, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if Path(path).exists():
            return True
        time.sleep(0.02)
    raise TimeoutError('waiting for %s' % path)


def run_child(*args, timeout=120):
    return subprocess.run([sys.executable, '-B', str(SCRIPT), *map(str, args)],
                          capture_output=True, text=True, timeout=timeout)


def raw_count(path, table='cobjects'):
    db = sqlite3.connect(path)
    try:
        return db.execute('SELECT COUNT(*) FROM %s' % table).fetchone()[0]
    finally:
        db.close()


def raw_exists(path, digest):
    db = sqlite3.connect(path)
    try:
        return db.execute('SELECT 1 FROM cobjects WHERE digest=?', (digest,)).fetchone() is not None
    finally:
        db.close()


# ---------------- child modes ----------------

def mode_switch(path, new_root, ready, go, done):
    store = GraphStore(path)
    with store.batch() as edit:
        edit.publish('source', new_root)
        removed = edit.sweep_step(1)
        Path(ready).write_text(json.dumps({'removed': list(removed)}))
        wait_file(go)
    Path(done).write_text('done')


def mode_draft_worker(path, old_root, ready, go, out):
    store = GraphStore(path)
    t0 = time.time()
    did = store.fork_draft('source')
    t_fork = time.time() - t0
    t0 = time.time()
    digest = store.add_draft(did, P_DRAFT_ROOT, [old_root])
    t_add = time.time() - t0
    Path(ready).write_text(json.dumps({
        'draft_id': did, 'digest': digest,
        'fork_seconds': t_fork, 'add_seconds': t_add,
    }))
    wait_file(go)
    Path(out).write_text('alive')


def mode_checkpoint(path, out):
    db = sqlite3.connect(path)
    try:
        started = time.time()
        result = db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
        elapsed = time.time() - started
        wal_size = Path(str(path) + '-wal').stat().st_size if Path(str(path) + '-wal').exists() else -1
        Path(out).write_text(json.dumps({
            'result': list(result), 'seconds': elapsed, 'wal_size': wal_size,
        }))
    finally:
        db.close()


def mode_publish_crash(path, did, digest, name, out):
    store = GraphStore(path)
    with store.batch() as edit:
        result = edit.publish_draft(did, digest, name)
        Path(out).write_text(result)
        sys.stdout.flush()
        os._exit(75)


def main():
    tmp = Path(tempfile.mkdtemp(prefix='draft-accept-'))
    path = tmp / 'cache' / 'graph.sqlite'
    path.parent.mkdir(parents=True)
    print('workdir', tmp)

    store = GraphStore(path)
    with store.batch() as edit:
        boot = edit.add(b'bootstrap')
        edit.publish('_bootstrap', boot)
    store.prepare_compaction()
    store.finish_compaction()
    store.reclaim_compaction()
    store = GraphStore(path)
    with store.batch() as edit:
        edit.remove_root('_bootstrap')
        assert edit.sweep() == (boot,)

    with store.batch() as edit:
        old_leaf = edit.add(P_OLD_LEAF)
        old_root = edit.add(P_OLD_ROOT, [old_leaf])
        new_leaf = edit.add(P_NEW_LEAF)
        new_root = edit.add(P_NEW_ROOT, [new_leaf])
        release_base = edit.add(P_RELEASE_BASE)
        edit.publish('source', old_root)
        edit.publish('release', release_base)

        # A pinned chain of fillers fills every remaining slot.  The newest
        # chain object is the _fillers root; each older object is its child.
        previous = None
        filler_root = None
        index = 0
        while edit.db.execute('SELECT COUNT(*) FROM cobjects').fetchone()[0] < LIMIT:
            payload = ('pinned-filler-%05d' % index).encode()
            kids = [previous] if previous is not None else ()
            filler_root = edit.add(payload, kids)
            previous = filler_root
            index += 1
        edit.publish('_fillers', filler_root)
    assert raw_count(path) == LIMIT, raw_count(path)
    assert index == LIMIT - 5, index
    old_closure = {old_root: P_OLD_ROOT, old_leaf: P_OLD_LEAF}
    new_closure = {new_root: P_NEW_ROOT, new_leaf: P_NEW_LEAF}
    release_closure = {release_base: P_RELEASE_BASE}
    draft_root = _object_digest(P_DRAFT_ROOT, sorted([old_root]))
    draft_closure = {
        draft_root: P_DRAFT_ROOT,
        old_root: P_OLD_ROOT,
        old_leaf: P_OLD_LEAF,
    }
    print('setup full:', raw_count(path), 'old', old_root[:12], 'draft', draft_root[:12])

    store.enable_feed('release')

    # Writer enters the repoint + one-step reclaim transaction and pauses.
    ready = tmp / 'switch-ready'
    go = tmp / 'switch-go'
    done = tmp / 'switch-done'
    switcher = subprocess.Popen(
        [sys.executable, '-B', str(SCRIPT), 'switch', str(path), new_root,
         str(ready), str(go), str(done)],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        wait_file(ready)
        switch_info = json.loads(Path(ready).read_text())
        print('switcher paused after uncommitted step:', switch_info)

        # Another process forks and extends the old committed closure.
        dready = tmp / 'draft-ready'
        dgo = tmp / 'draft-go'
        dout = tmp / 'draft-out'
        draft_worker = subprocess.Popen(
            [sys.executable, '-B', str(SCRIPT), 'worker', str(path), old_root,
             str(dready), str(dgo), str(dout)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            wait_file(dready)
            dinfo = json.loads(Path(dready).read_text())
            print('draft worker:', dinfo)
            assert dinfo['fork_seconds'] < 5 and dinfo['add_seconds'] < 5
            did = dinfo['draft_id']
            assert dinfo['digest'] == draft_root
            assert len(set([did])) == 1 and did.startswith('draft_')

            # Parent is a third process-ish new GraphStore and can read draft.
            store = GraphStore(path)
            assert store.walk_draft(did, draft_root) == draft_closure
            assert store.walk_draft(did, old_root) == old_closure

            # Release the uncommitted source switch.
            go.write_text('go')
            assert wait_file(done, timeout=30)
            switcher.wait(timeout=30)
            assert switcher.returncode == 0, switcher.stderr
            assert store.walk('source') == new_closure
            assert raw_count(path) == LIMIT - 1
            assert not raw_exists(path, switch_info['removed'][0])

            # Fully reclaim the remaining old source dependency.
            with store.batch() as edit:
                removed = edit.sweep()
            assert set(removed) == {old_leaf}, removed
            assert raw_count(path) == LIMIT - 2
            assert not raw_exists(path, old_root)
            assert not raw_exists(path, old_leaf)
            print('old source closure committed and reclaimed; count', raw_count(path))

            # Draft still reads the new draft object plus frozen old closure.
            assert store.walk_draft(did, draft_root) == draft_closure
            # Ordinary add cannot reference a reclaimed object.
            try:
                with store.batch() as edit:
                    edit.add(b'ordinary cannot use dead old root', [old_root])
                raise AssertionError('ordinary add referenced reclaimed root')
            except KeyError:
                pass

            # WAL truncate from another process while draft worker is paused
            # between calls and no main transaction is open.
            cp_out = tmp / 'checkpoint.json'
            r = run_child('checkpoint', str(path), str(cp_out))
            assert r.returncode == 0, r.stderr
            cp = json.loads(cp_out.read_text())
            print('checkpoint:', cp)
            assert cp['result'] == [0, 0, 0], cp
            assert cp['seconds'] < 2, cp
            assert cp['wal_size'] == 0, cp

            # First publish needs all 3 missing objects but only 2 slots free.
            try:
                with store.batch() as edit:
                    edit.publish_draft(did, draft_root, 'release')
                raise AssertionError('capacity-limited publish succeeded')
            except OverflowError as exc:
                print('first publish overflow:', exc)
            assert store.walk('release') == release_closure
            assert store.walk_draft(did, draft_root) == draft_closure
            assert store.peek_feed() is None

            # Free exactly one more slot by removing the pinned filler root and
            # stepping only its newest chain object.
            with store.batch() as edit:
                edit.remove_root('_fillers')
                freed = edit.sweep_step(1)
            assert len(freed) == 1 and freed[0] == filler_root, freed
            assert raw_count(path) == LIMIT - 3
            print('freed exactly one slot; count', raw_count(path))

            # Publish returns in a child, which exits before outer commit.
            crash_out = tmp / 'crash-publish.txt'
            cr = subprocess.run(
                [sys.executable, '-B', str(SCRIPT), 'crash', str(path), did,
                 draft_root, 'release', str(crash_out)],
                capture_output=True, text=True, timeout=60)
            assert cr.returncode == 75, (cr.returncode, cr.stdout, cr.stderr)
            assert crash_out.read_text().strip() == draft_root

            store = GraphStore(path)
            assert store.walk('release') == release_closure
            assert raw_count(path) == LIMIT - 3
            assert store.walk_draft(did, draft_root) == draft_closure
            assert store.peek_feed() is None
            print('crash before outer commit rolled back release and draft completion')

            # Retry with the same durable draft in a committed batch.
            with store.batch() as edit:
                result = edit.publish_draft(did, draft_root, 'release')
            assert result == draft_root
            store = GraphStore(path)
            assert store.walk('release') == draft_closure
            assert raw_count(path) == LIMIT
            head = store.peek_feed()
            assert head is not None and head[0] == 1 and head[1] == draft_root
            assert head[2] == draft_closure
            print('retry committed byte-exact draft build and one feed delivery')

            # Completed draft is unavailable through every draft entry.
            for call in (
                lambda: store.walk_draft(did, draft_root),
                lambda: store.add_draft(did, b'after completion'),
            ):
                try:
                    call()
                    raise AssertionError('completed draft still usable')
                except KeyError as exc:
                    assert exc.args[0] == did
            assert store.drop_draft(did) is False
            try:
                with store.batch() as edit:
                    edit.publish_draft(did, draft_root, 'release2')
                raise AssertionError('republish completed draft succeeded')
            except KeyError as exc:
                assert exc.args[0] == did
            print('completed draft rejected by walk/add/drop/publish')

            # A new draft can now be forked and gets a fresh id.
            did2 = store.fork_draft('source')
            assert did2 != did and did2.startswith('draft_')
            assert store.drop_draft(did2) is True
            assert store.drop_draft(did2) is False
            print('new draft id after completion:', did2)
        finally:
            if draft_worker.poll() is None:
                dgo.write_text('go')
                draft_worker.wait(timeout=10)
                if draft_worker.returncode not in (0,):
                    draft_worker.kill()
    finally:
        if switcher.poll() is None:
            go.write_text('go')
            switcher.kill()

    print('\nDRAFT ACCEPTANCE PASSED')


if __name__ == '__main__':
    if len(sys.argv) > 1 and sys.argv[1] in (
            'switch', 'worker', 'checkpoint', 'crash'):
        mode = sys.argv[1]
        if mode == 'switch':
            mode_switch(*sys.argv[2:7])
        elif mode == 'worker':
            mode_draft_worker(*sys.argv[2:8])
        elif mode == 'checkpoint':
            mode_checkpoint(*sys.argv[2:4])
        elif mode == 'crash':
            mode_publish_crash(*sys.argv[2:8])
    else:
        main()
