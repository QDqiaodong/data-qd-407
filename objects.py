"""Content-addressed build graphs and transactional reachability collection."""

from contextlib import closing, contextmanager
import hashlib
import heapq
import re
import sqlite3
import struct
import uuid

LIMIT = 4096
MAX_OPEN_VIEWS = 4
SWEEP_STEP_MIN = 1
SWEEP_STEP_MAX = 32

CLOSURE_SQL = '''WITH RECURSIVE reachable(digest) AS (
        SELECT ? UNION SELECT child FROM links JOIN reachable ON parent=reachable.digest
    ) SELECT objects.digest,payload FROM reachable JOIN objects USING(digest) ORDER BY objects.digest'''

VIEW_SCHEMA = '''
    CREATE TABLE IF NOT EXISTS views(
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        root_digest TEXT NOT NULL,
        seq INTEGER NOT NULL UNIQUE
    );
    CREATE TABLE IF NOT EXISTS view_objects(
        view_id TEXT NOT NULL REFERENCES views(id) ON DELETE CASCADE,
        digest TEXT NOT NULL,
        payload BLOB NOT NULL,
        PRIMARY KEY(view_id, digest)
    );
    CREATE TABLE IF NOT EXISTS view_meta(key TEXT PRIMARY KEY, value INTEGER NOT NULL);
'''


class GraphStore:
    def __init__(self, path):
        self.path = path
        # Fixed views are materialized in a companion database.  The main
        # library may be held open by an uncommitted builder transaction that
        # only repoints a root; a view capture must still commit independently
        # while that writer keeps the main database write lock.
        self.views_path = str(path) + '.views'
        with closing(self.connect()) as db:
            if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
                raise RuntimeError('requires SQLite WAL mode')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS objects(digest TEXT PRIMARY KEY, payload BLOB NOT NULL);
                CREATE TABLE IF NOT EXISTS links(parent TEXT NOT NULL, child TEXT NOT NULL,
                    PRIMARY KEY(parent,child), FOREIGN KEY(parent) REFERENCES objects ON DELETE CASCADE,
                    FOREIGN KEY(child) REFERENCES objects DEFERRABLE INITIALLY DEFERRED);
                CREATE TABLE IF NOT EXISTS roots(name TEXT PRIMARY KEY, digest TEXT NOT NULL REFERENCES objects);
            ''')
        with closing(self.connect_views()) as vdb:
            vdb.executescript(VIEW_SCHEMA)

    def connect(self):
        db = sqlite3.connect(self.path, timeout=5)
        db.execute('PRAGMA foreign_keys=ON')
        db.execute('PRAGMA synchronous=FULL')
        return db

    def connect_views(self):
        db = sqlite3.connect(self.views_path, timeout=5)
        db.execute('PRAGMA foreign_keys=ON')
        db.execute('PRAGMA synchronous=FULL')
        if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
            raise RuntimeError('requires SQLite WAL mode')
        return db

    @contextmanager
    def batch(self):
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            yield Editor(db)

    def walk(self, name):
        with closing(self.connect()) as db, db:
            db.execute('BEGIN')
            root = db.execute('SELECT digest FROM roots WHERE name=?', (name,)).fetchone()
            if root is None:
                raise KeyError(name)
            return dict(db.execute(CLOSURE_SQL, (root[0],)))

    def open_view(self, name):
        """Pin the committed closure of root ``name`` into a fixed view.

        Returns a fresh, never-reused view id.  The captured digest -> payload
        map is copied into the companion view store, so the view stays readable
        across processes, root replacements/removals and main-graph collection.
        """
        with closing(self.connect()) as db:
            db.execute('BEGIN')
            root = db.execute('SELECT digest FROM roots WHERE name=?', (name,)).fetchone()
            if root is None:
                raise KeyError(name)
            root_digest = root[0]
            snapshot = dict(db.execute(CLOSURE_SQL, (root_digest,)))

        with closing(self.connect_views()) as vdb, vdb:
            vdb.execute('BEGIN IMMEDIATE')
            if vdb.execute('SELECT COUNT(*) FROM views').fetchone()[0] >= MAX_OPEN_VIEWS:
                raise ValueError('at most %d open views are allowed per library' % MAX_OPEN_VIEWS)
            vdb.execute("INSERT OR IGNORE INTO view_meta(key, value) VALUES('seq', 0)")
            seq = vdb.execute("SELECT value FROM view_meta WHERE key='seq'").fetchone()[0] + 1
            vdb.execute("UPDATE view_meta SET value=? WHERE key='seq'", (seq,))
            view_id = 'view_%010d_%s' % (seq, uuid.uuid4().hex)
            vdb.execute(
                'INSERT INTO views(id, name, root_digest, seq) VALUES(?, ?, ?, ?)',
                (view_id, name, root_digest, seq))
            vdb.executemany(
                'INSERT INTO view_objects(view_id, digest, payload) VALUES(?, ?, ?)',
                ((view_id, digest, payload) for digest, payload in snapshot.items()))
        return view_id

    def walk_view(self, view_id):
        with closing(self.connect_views()) as vdb:
            if vdb.execute('SELECT 1 FROM views WHERE id=?', (view_id,)).fetchone() is None:
                raise KeyError(view_id)
            return dict(vdb.execute(
                'SELECT digest, payload FROM view_objects WHERE view_id=? ORDER BY digest',
                (view_id,)))

    def close_view(self, view_id):
        # Idempotent: an unknown or already closed id is a no-op.
        with closing(self.connect_views()) as vdb, vdb:
            vdb.execute('BEGIN IMMEDIATE')
            vdb.execute('DELETE FROM views WHERE id=?', (view_id,))


class Editor:
    def __init__(self, db):
        self.db = db

    def add(self, payload, children=()):
        if not isinstance(payload, bytes) or len(payload) > 65536:
            raise ValueError('expected at most 64 KiB of bytes')
        if not isinstance(children, (tuple, list)) or len(children) > 32 or any(
                not isinstance(key, str) or not re.fullmatch('[0-9a-f]{64}', key) for key in children):
            raise ValueError('expected up to 32 child digests')
        children = sorted(set(children))
        digest = hashlib.sha256(struct.pack('>I', len(payload)) + payload + b''.join(bytes.fromhex(key) for key in children)).hexdigest()
        if self.db.execute('SELECT 1 FROM objects WHERE digest=?', (digest,)).fetchone():
            return digest
        if self.db.execute('SELECT COUNT(*) FROM objects').fetchone()[0] >= LIMIT:
            raise ValueError('object budget exhausted')
        if any(not self.db.execute('SELECT 1 FROM objects WHERE digest=?', (key,)).fetchone() for key in children):
            raise KeyError('missing child object')
        self.db.execute('INSERT INTO objects VALUES(?,?)', (digest, payload))
        self.db.executemany('INSERT INTO links VALUES(?,?)', ((digest, key) for key in children))
        return digest

    def publish(self, name, digest):
        if not isinstance(name, str) or not 1 <= len(name) <= 64:
            raise ValueError('invalid build root name')
        if not self.db.execute('SELECT 1 FROM objects WHERE digest=?', (digest,)).fetchone():
            raise KeyError(digest)
        self.db.execute('REPLACE INTO roots VALUES(?,?)', (name, digest))

    def remove_root(self, name):
        if self.db.execute('DELETE FROM roots WHERE name=?', (name,)).rowcount != 1:
            raise KeyError(name)

    def _live_digests(self):
        return {row[0] for row in self.db.execute('''WITH RECURSIVE live(digest) AS (
                SELECT digest FROM roots UNION SELECT child FROM links JOIN live ON parent=live.digest
            ) SELECT digest FROM live''')}

    def sweep(self):
        removed = self.db.execute('''WITH RECURSIVE live(digest) AS (
                SELECT digest FROM roots UNION SELECT child FROM links JOIN live ON parent=live.digest
            ) DELETE FROM objects WHERE digest NOT IN (SELECT digest FROM live) RETURNING digest''').fetchall()
        return tuple(sorted(key for key, in removed))

    def sweep_step(self, limit):
        """Reclaim at most ``limit`` unreachable main-graph objects in the
        ambient batch transaction, returning their sorted digests.

        The selected objects form a parent-before-child prefix of the
        unreachable DAG, so committing the surrounding batch leaves every
        surviving links row intact even when the step stops mid-chain.
        """
        if isinstance(limit, bool) or not isinstance(limit, int) or not (
                SWEEP_STEP_MIN <= limit <= SWEEP_STEP_MAX):
            raise ValueError('limit must be an integer in [1, 32]')

        db = self.db
        live = self._live_digests()
        unreachable = {row[0] for row in db.execute('SELECT digest FROM objects')} - live
        if not unreachable:
            return ()

        # Order the unreachable subgraph with referrers (parents) before the
        # objects they reference (children).  Every parent of an unreachable
        # object is itself unreachable, otherwise reachability would include it.
        adjacency = {digest: [] for digest in unreachable}
        indegree = {digest: 0 for digest in unreachable}
        for parent, child in db.execute('SELECT parent, child FROM links'):
            if parent in unreachable and child in unreachable:
                adjacency[parent].append(child)
                indegree[child] += 1

        ready = [digest for digest in unreachable if indegree[digest] == 0]
        heapq.heapify(ready)
        order = []
        while ready:
            digest = heapq.heappop(ready)
            order.append(digest)
            for child in adjacency[digest]:
                indegree[child] -= 1
                if indegree[child] == 0:
                    heapq.heappush(ready, child)

        # The graph is built strictly from older existing objects to newer
        # parents, so the unreachable subgraph is a DAG and order is complete.
        chosen = order[:limit]
        placeholders = ','.join('?' for _ in chosen)
        removed = db.execute(
            'DELETE FROM objects WHERE digest IN (%s) RETURNING digest' % placeholders,
            chosen).fetchall()
        return tuple(sorted(digest for (digest,) in removed))
