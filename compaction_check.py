"""Compact-storage choreography mirroring the task's acceptance load.

The pre-change client is kept verbatim in ``legacy_client.py`` (a copy of the
client shipped before compact storage); it is driven as a child process, just
like an already deployed build agent.
"""
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from objects import GraphStore, LIMIT  # noqa: E402

LEGACY_DIR = HERE / 'legacy_client'
PAYLOAD_SIZE = 65536
IO_BUDGET = 32 * 1024 * 1024


def payload(index):
    prefix = b'cache-object-%05d-' % index
    return prefix.ljust(64, b'-') + b'\x00' * (PAYLOAD_SIZE - 64)


def dir_bytes(directory):
    return sum(entry.stat().st_size for entry in Path(directory).iterdir()
               if entry.is_file())


def wait_file(path, timeout=180):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if Path(path).exists():
            return
        time.sleep(0.02)
    raise TimeoutError('timed out waiting for %s' % path)


def legacy(code, *args, timeout=300):
    prefix = 'import sys; sys.path.insert(0, %r)\nimport legacy_client as L\n' % str(LEGACY_DIR)
    return subprocess.run([sys.executable, '-B', '-c', prefix + code, *map(str, args)],
                          capture_output=True, text=True, timeout=timeout)


def count_objects(path):
    db = sqlite3.connect(path)
    try:
        return db.execute('SELECT COUNT(*) FROM objects').fetchone()[0]
    finally:
        db.close()


BUILD = r'''
path = sys.argv[1]
count = int(sys.argv[2])
s = L.GraphStore(path)
with s.batch() as e:
    for i in range(count):
        prefix = b"cache-object-%05d-" % i
        e.add(prefix.ljust(64, b"-") + b"\x00" * (65536 - 64))
'''

ROOTS = r'''
path, start = sys.argv[1], int(sys.argv[2])
s = L.GraphStore(path)

def payload(i):
    prefix = b"cache-object-%05d-" % i
    return prefix.ljust(64, b"-") + b"\x00" * (65536 - 64)

def chain(name, ids, roots):
    with s.batch() as e:
        leaves = [e.add(payload(i)) for i in ids]
        cur = leaves[0]
        for leaf in leaves[1:]:
            cur = e.add(b"chain-" + name.encode() + b"-" + leaf.encode()[:8], [cur, leaf])
        for root in roots:
            e.publish(root, cur)
        print(name, cur)

chain("hot", range(start, start + 10), ["hot", "release"])
chain("canary", range(start + 10, start + 16), ["canary"])
chain("ancient", range(start + 16, start + 22), ["ancient"])
with s.batch():
    pass
print("view", s.open_view("hot"))
'''


def measure_switch(path):
    code = r'''
import sys
from objects import GraphStore
def io():
    values = {}
    for line in open("/proc/self/io"):
        key, value = line.split(":")
        values[key] = int(value)
    return values
before = io()
GraphStore(sys.argv[1]).finish_compaction()
after = io()
print((after["rchar"] - before["rchar"]) + (after["wchar"] - before["wchar"]))
'''
    result = subprocess.run([sys.executable, '-B', '-c',
                             'import sys; sys.path.insert(0, %r)\n' % str(HERE) + code,
                             str(path)], capture_output=True, text=True, timeout=300)
    assert result.returncode == 0, result.stderr
    return int(result.stdout.strip().splitlines()[-1])


def main():
    tmp = Path(tempfile.mkdtemp(prefix='compact-accept-'))
    cache = tmp / 'cache'
    cache.mkdir()
    path = cache / 'graph.sqlite'
    print('workdir:', tmp)

    # Original library: 3,500 compressible 64 KiB objects plus root chains.
    assert legacy(BUILD, path, 3500).returncode == 0
    built = legacy(ROOTS, path, 3500)
    assert built.returncode == 0, built.stderr
    roots = {}
    view_id = None
    for line in built.stdout.strip().splitlines():
        if line.startswith('view '):
            view_id = line.split()[1]
        elif len(line.split()) == 2:
            roots[line.split()[0]] = line.split()[1]
    assert 3072 <= count_objects(path) <= LIMIT, count_objects(path)
    baseline = dir_bytes(cache)
    print('original objects:', count_objects(path), 'roots:', len(roots),
          'closed dir bytes:', baseline)

    store = GraphStore(path)
    store.prepare_compaction()
    hot_closure = store.walk('hot')
    view_before = store.walk_view(view_id)

    # Pre-change builder: repoint release at hot, drop canary/ancient and
    # reclaim their objects, leave one unpublished object.
    updated = legacy(r'''
path, hot = sys.argv[1], sys.argv[2]
s = L.GraphStore(path)
with s.batch() as e:
    e.publish("release", hot)
with s.batch() as e:
    e.remove_root("canary")
    e.remove_root("ancient")
    removed = e.sweep()
print("removed", len(removed), ",".join(removed))
with s.batch() as e:
    leaked = e.add(b"legacy-unpublished-" + b"Z" * (65536 - 19))
print("leaked", leaked)
''', path, roots['hot'])
    assert updated.returncode == 0, updated.stderr
    lines = updated.stdout.strip().splitlines()
    removed_count = int(lines[0].split()[1])
    removed = set(lines[0].split()[2].split(','))
    leaked = lines[1].split()[1]
    assert removed_count == len(removed)
    print('legacy reclaimed', len(removed), 'objects; unpublished', leaked[:12])

    # A connection opened before the switch stays idle across it.
    idle_ready, idle_go, idle_out = tmp / 'idle_ready', tmp / 'idle_go', tmp / 'idle_out'
    idle = subprocess.Popen(
        [sys.executable, '-B', str(HERE / 'acceptance_check.py'),
         'idlehold', str(path), str(idle_ready), str(idle_go), str(idle_out)],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    wait_file(idle_ready)

    switching_io = measure_switch(path)
    print('finish rchar+wchar: %.2f MiB' % (switching_io / 1048576))
    assert switching_io <= IO_BUDGET, switching_io

    # Reopen the new client immediately after the switch, before reclamation.
    reopened = GraphStore(path)
    assert reopened.walk('release') == hot_closure, 'hot state did not survive'
    with reopened.batch() as edit:
        edit.publish('unpublished', leaked)
    assert leaked in reopened.walk('unpublished')
    dead = sorted(removed)[0]
    try:
        with reopened.batch() as edit:
            edit.publish('dead', dead)
        raise AssertionError('reclaimed digest was publishable')
    except KeyError:
        pass
    print('pre-reclaim: hot visible, unpublished publishable, reclaimed rejected')

    # Both routes a pre-change client could use to write must fail.
    legacy_batch = legacy(r'''
s = L.GraphStore(sys.argv[1])
with s.batch() as e:
    e.add(b"batch write after switch")
''', path)
    assert legacy_batch.returncode != 0
    assert 'write rejected' in legacy_batch.stderr, legacy_batch.stderr
    idle_go.write_text('go')
    idle.wait(180)
    assert idle.returncode == 0, idle.stderr
    outcome = idle_out.read_text()
    assert not outcome.startswith('WROTE'), outcome
    assert 'write rejected' in outcome, outcome
    print('legacy batch and pre-opened idle connection both rejected')

    # Keep a legacy connection open across reclamation.
    holder_ready, holder_go = tmp / 'holder_ready', tmp / 'holder_go'
    holder = subprocess.Popen(
        [sys.executable, '-B', '-c',
         'import sys; sys.path.insert(0, %r)\nimport legacy_client as L\n' % str(LEGACY_DIR)
         + r'''
import os, time
db = L.GraphStore(sys.argv[1]).connect()
db.execute("SELECT COUNT(*) FROM objects").fetchone()
open(sys.argv[2], "w").write("r")
while not os.path.exists(sys.argv[3]):
    time.sleep(0.01)
''', str(path), str(holder_ready), str(holder_go)],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    wait_file(holder_ready)
    reopened.reclaim_compaction()
    total = dir_bytes(cache)
    holder_go.write_text('go')
    holder.wait(120)
    print('post-reclaim dir bytes:', total, '(%.4f of original)' % (total / baseline))
    assert total <= baseline / 4, (total, baseline)

    final = GraphStore(path)
    assert final.walk('release') == hot_closure
    assert final.walk_view(view_id) == view_before
    assert sum(len(p) for p in view_before.values()) <= 1024 * 1024
    with final.batch() as edit:
        new = edit.add(b'object added by compact client')
        edit.publish('post', new)
    assert new in final.walk('post')
    print('post-reclaim: release and pre-switch view readable; new commit works')

    # Repeating the transitions never re-switches or changes the graph.
    before_repeat = final.walk('release')
    final.prepare_compaction()
    final.finish_compaction()
    final.reclaim_compaction()
    assert final.walk('release') == before_repeat
    print('\nCOMPACTION ACCEPTANCE PASSED')
    return 0


if __name__ == '__main__':
    sys.exit(main())
