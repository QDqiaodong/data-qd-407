import os
from pathlib import Path
import subprocess
import sys
import tempfile

from objects import GraphStore


def main():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / 'objects.sqlite'
        store = GraphStore(path)
        with store.batch() as edit:
            shared = edit.add(b'compiler runtime')
            old = edit.add(b'build a', [shared])
            live = edit.add(b'build b', [shared])
            edit.publish('a', old)
            edit.publish('b', live)
        child = subprocess.run([sys.executable, '-B', __file__, 'exit', str(path)], timeout=6)
        assert child.returncode == 75
        store = GraphStore(path)
        assert store.walk('a') == {old: b'build a', shared: b'compiler runtime'}
        with store.batch() as edit:
            edit.remove_root('a')
            assert edit.sweep() == (old,)
        assert store.walk('b') == {live: b'build b', shared: b'compiler runtime'}
        print('Exit 75 restored build a; committed sweep removed only a and preserved shared runtime for b')


if __name__ == '__main__':
    if len(sys.argv) == 3 and sys.argv[1] == 'exit':
        with GraphStore(sys.argv[2]).batch() as edit:
            edit.remove_root('a')
            assert len(edit.sweep()) == 1
            os._exit(75)
    else:
        main()
