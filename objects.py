"""Content-addressed build graphs and transactional reachability collection.

The store can be switched, in place, from the original row-per-object layout to
a compact layout whose payloads are deflate-compressed.  The switch is split
into three durable steps so an already running legacy builder can keep using
the library until the switch commits:

``prepare_compaction()``
    Copy every committed object into compressed staging tables and install
    triggers that journal subsequent legacy inserts/deletes.  The original
    tables stay authoritative; legacy readers and writers keep working.

``finish_compaction()``
    One short write transaction that replays the journal, copies the final
    root set, and replaces the legacy write triggers with triggers that reject
    any later mutation of the old layout.  It reads only the handful of
    objects touched since the prepare snapshot.

``reclaim_compaction()``
    Drop the obsolete row tables, leave empty guard tables behind so legacy
    clients still fail cleanly, mark the layout final and vacuum the file.
"""

from contextlib import closing, contextmanager
import hashlib
import heapq
import re
import sqlite3
import struct
import threading
import time
import uuid
import zlib

LIMIT = 4096
MAX_OPEN_VIEWS = 4
SWEEP_STEP_MIN = 1
SWEEP_STEP_MAX = 32

MAX_PAYLOAD = 65536
COMPRESS_LEVEL = 6

BASE_TABLES = {'objects': 'objects', 'links': 'links', 'roots': 'roots'}
COMPACT_TABLES = {'objects': 'cobjects', 'links': 'clinks', 'roots': 'croots'}

BASE_SCHEMA = (
    'CREATE TABLE IF NOT EXISTS objects(digest TEXT PRIMARY KEY, payload BLOB NOT NULL)',
    'CREATE TABLE IF NOT EXISTS links(parent TEXT NOT NULL, child TEXT NOT NULL, '
    'PRIMARY KEY(parent,child), FOREIGN KEY(parent) REFERENCES objects ON DELETE CASCADE, '
    'FOREIGN KEY(child) REFERENCES objects DEFERRABLE INITIALLY DEFERRED)',
    'CREATE TABLE IF NOT EXISTS roots(name TEXT PRIMARY KEY, digest TEXT NOT NULL '
    'REFERENCES objects)',
)

COMPACT_SCHEMA = (
    'CREATE TABLE IF NOT EXISTS cmeta(key TEXT PRIMARY KEY, value TEXT NOT NULL)',
    'CREATE TABLE IF NOT EXISTS cobjects(digest TEXT PRIMARY KEY, payload BLOB NOT NULL)',
    'CREATE TABLE IF NOT EXISTS clinks(parent TEXT NOT NULL, child TEXT NOT NULL, '
    'PRIMARY KEY(parent,child))',
    'CREATE TABLE IF NOT EXISTS croots(name TEXT PRIMARY KEY, digest TEXT NOT NULL)',
    'CREATE TABLE IF NOT EXISTS c_log(seq INTEGER PRIMARY KEY, digest TEXT NOT NULL)',
)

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

REJECT_MESSAGE = 'compact store: write rejected'

LOG_TRIGGERS = ('compact_log_ins', 'compact_log_del')

LOG_TRIGGER_SQL = (
    "CREATE TRIGGER IF NOT EXISTS compact_log_ins AFTER INSERT ON objects "
    "BEGIN INSERT INTO c_log(digest) VALUES(NEW.digest); END",
    "CREATE TRIGGER IF NOT EXISTS compact_log_del AFTER DELETE ON objects "
    "BEGIN INSERT INTO c_log(digest) VALUES(OLD.digest); END",
)

REJECT_TRIGGERS = (
    "CREATE TRIGGER IF NOT EXISTS compact_reject_obj_ins BEFORE INSERT ON objects "
    "BEGIN SELECT RAISE(ABORT,'%s'); END" % REJECT_MESSAGE,
    "CREATE TRIGGER IF NOT EXISTS compact_reject_obj_upd BEFORE UPDATE ON objects "
    "BEGIN SELECT RAISE(ABORT,'%s'); END" % REJECT_MESSAGE,
    "CREATE TRIGGER IF NOT EXISTS compact_reject_obj_del BEFORE DELETE ON objects "
    "BEGIN SELECT RAISE(ABORT,'%s'); END" % REJECT_MESSAGE,
    "CREATE TRIGGER IF NOT EXISTS compact_reject_lnk_ins BEFORE INSERT ON links "
    "BEGIN SELECT RAISE(ABORT,'%s'); END" % REJECT_MESSAGE,
    "CREATE TRIGGER IF NOT EXISTS compact_reject_lnk_upd BEFORE UPDATE ON links "
    "BEGIN SELECT RAISE(ABORT,'%s'); END" % REJECT_MESSAGE,
    "CREATE TRIGGER IF NOT EXISTS compact_reject_lnk_del BEFORE DELETE ON links "
    "BEGIN SELECT RAISE(ABORT,'%s'); END" % REJECT_MESSAGE,
    "CREATE TRIGGER IF NOT EXISTS compact_reject_root_ins BEFORE INSERT ON roots "
    "BEGIN SELECT RAISE(ABORT,'%s'); END" % REJECT_MESSAGE,
    "CREATE TRIGGER IF NOT EXISTS compact_reject_root_upd BEFORE UPDATE ON roots "
    "BEGIN SELECT RAISE(ABORT,'%s'); END" % REJECT_MESSAGE,
    "CREATE TRIGGER IF NOT EXISTS compact_reject_root_del BEFORE DELETE ON roots "
    "BEGIN SELECT RAISE(ABORT,'%s'); END" % REJECT_MESSAGE,
)

# Serializes the three compaction transitions inside one process.  Cross
# process exclusion comes from SQLite's write lock.
_TRANSITION_LOCK = threading.Lock()


@contextmanager
def _locked_transition():
    acquired = _TRANSITION_LOCK.acquire(timeout=60)
    if not acquired:
        raise RuntimeError('timed out waiting for another compaction transition')
    try:
        yield
    finally:
        _TRANSITION_LOCK.release()

_LEGACY_STATES = (None, 'preparing', 'prepared')
_COMPACT_STATES = ('switched', 'reclaimed')


def _tables(state):
    """Return (table mapping, is_compact_payload) for a schema state."""
    if state in _COMPACT_STATES:
        return COMPACT_TABLES, True
    return BASE_TABLES, False


def _closure_sql(tables):
    return '''WITH RECURSIVE reachable(digest) AS (
        SELECT ? UNION SELECT child FROM %(links)s JOIN reachable ON parent=reachable.digest
    ) SELECT %(objects)s.digest,payload FROM reachable JOIN %(objects)s USING(digest)
      ORDER BY %(objects)s.digest''' % tables


def _live_sql(tables):
    return '''WITH RECURSIVE live(digest) AS (
        SELECT digest FROM %(roots)s UNION SELECT child FROM %(links)s JOIN live ON parent=live.digest
    ) SELECT digest FROM live''' % tables


def _decode(payload, compressed):
    return zlib.decompress(payload) if compressed else payload


def _encode(payload, compressed):
    return zlib.compress(payload, COMPRESS_LEVEL) if compressed else payload


def _is_rejection(exc):
    return isinstance(exc, sqlite3.IntegrityError) and REJECT_MESSAGE in str(exc)


def _raise_write_rejected(exc):
    raise RuntimeError('compact store: the graph is read-only after compaction') from exc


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
            # The legacy tables are created up-front.  In a compact layout they
            # already exist (either still authoritative, or as empty guards).
            # Only take the schema write lock when a table is actually missing,
            # so opening a store never waits behind an unrelated writer.
            if self._read_state(db) in _LEGACY_STATES and not self._base_tables_present(db):
                db.execute('BEGIN IMMEDIATE')
                try:
                    if self._read_state(db) in _LEGACY_STATES:
                        for statement in BASE_SCHEMA:
                            db.execute(statement)
                    db.execute('COMMIT')
                except BaseException:
                    db.execute('ROLLBACK')
                    raise
        with closing(self.connect_views()) as vdb:
            vdb.executescript(VIEW_SCHEMA)

    # -- connections -------------------------------------------------------

    def connect(self):
        db = sqlite3.connect(self.path, timeout=60, isolation_level=None)
        db.execute('PRAGMA foreign_keys=ON')
        db.execute('PRAGMA synchronous=FULL')
        db.execute('PRAGMA busy_timeout=60000')
        return db

    def connect_views(self):
        db = sqlite3.connect(self.views_path, timeout=60, isolation_level=None)
        db.execute('PRAGMA foreign_keys=ON')
        db.execute('PRAGMA synchronous=FULL')
        db.execute('PRAGMA busy_timeout=60000')
        if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
            raise RuntimeError('requires SQLite WAL mode')
        return db

    # -- schema state ------------------------------------------------------

    @staticmethod
    def _base_tables_present(db):
        names = {row[0] for row in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        return {'objects', 'links', 'roots'} <= names

    @staticmethod
    def _read_state(db):
        if db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='cmeta'").fetchone() is None:
            return None
        row = db.execute("SELECT value FROM cmeta WHERE key='state'").fetchone()
        return row[0] if row is not None else 'preparing'

    # -- reads -------------------------------------------------------------

    def _read_closure(self, db, name):
        state = self._read_state(db)
        tables, compressed = _tables(state)
        root = db.execute('SELECT digest FROM %s WHERE name=?' % tables['roots'],
                          (name,)).fetchone()
        if root is None:
            raise KeyError(name)
        rows = db.execute(_closure_sql(tables), (root[0],))
        return root[0], {digest: _decode(payload, compressed) for digest, payload in rows}

    def walk(self, name):
        with closing(self.connect()) as db:
            db.execute('BEGIN')
            try:
                return self._read_closure(db, name)[1]
            finally:
                db.execute('ROLLBACK')

    # -- fixed views -------------------------------------------------------

    def open_view(self, name):
        """Pin the committed closure of root ``name`` into a fixed view.

        Returns a fresh, never-reused view id.  The captured digest -> payload
        map is copied into the companion view store, so the view stays readable
        across processes, root replacements/removals and main-graph collection.
        """
        with closing(self.connect()) as db:
            db.execute('BEGIN')
            try:
                digest, snapshot = self._read_closure(db, name)
            finally:
                db.execute('ROLLBACK')

        with closing(self.connect_views()) as vdb:
            vdb.execute('BEGIN IMMEDIATE')
            try:
                if vdb.execute('SELECT COUNT(*) FROM views').fetchone()[0] >= MAX_OPEN_VIEWS:
                    raise ValueError('at most %d open views are allowed per library' % MAX_OPEN_VIEWS)
                vdb.execute("INSERT OR IGNORE INTO view_meta(key, value) VALUES('seq', 0)")
                seq = vdb.execute(
                    "SELECT value FROM view_meta WHERE key='seq'").fetchone()[0] + 1
                vdb.execute("UPDATE view_meta SET value=? WHERE key='seq'", (seq,))
                view_id = 'view_%010d_%s' % (seq, uuid.uuid4().hex)
                vdb.execute(
                    'INSERT INTO views(id, name, root_digest, seq) VALUES(?, ?, ?, ?)',
                    (view_id, name, digest, seq))
                vdb.executemany(
                    'INSERT INTO view_objects(view_id, digest, payload) VALUES(?, ?, ?)',
                    ((view_id, digest, payload) for digest, payload in snapshot.items()))
                vdb.execute('COMMIT')
            except BaseException:
                vdb.execute('ROLLBACK')
                raise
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
        with closing(self.connect_views()) as vdb:
            vdb.execute('BEGIN IMMEDIATE')
            try:
                vdb.execute('DELETE FROM views WHERE id=?', (view_id,))
                vdb.execute('COMMIT')
            except BaseException:
                vdb.execute('ROLLBACK')
                raise

    # -- writes ------------------------------------------------------------

    @contextmanager
    def batch(self):
        with closing(self.connect()) as db:
            try:
                db.execute('BEGIN IMMEDIATE')
                # Re-read inside the write transaction: a concurrent switch
                # either committed before us (so the legacy triggers reject a
                # stale write) or is still waiting for our lock (and will
                # journal this commit).
                state = self._read_state(db)
            except BaseException as exc:
                try:
                    db.execute('ROLLBACK')
                except sqlite3.Error:
                    pass
                if _is_rejection(exc):
                    _raise_write_rejected(exc)
                raise
            compact = state in _COMPACT_STATES
            try:
                yield Editor(db, compact)
                db.execute('COMMIT')
            except BaseException as exc:
                try:
                    db.execute('ROLLBACK')
                except sqlite3.Error:
                    pass
                if _is_rejection(exc):
                    _raise_write_rejected(exc)
                raise

    # -- compaction --------------------------------------------------------

    def prepare_compaction(self):
        """Snapshot the legacy layout into compressed staging tables.

        Legacy clients may keep reading and writing afterwards; their changes
        are journalled for ``finish_compaction()``.  Safe to call again: once
        prepared or switched it does not alter the graph.
        """
        with _locked_transition():
            with closing(self.connect()) as db:
                state = self._read_state(db)
            if state in _COMPACT_STATES or state == 'prepared':
                return
            self._prepare_snapshot()

    def finish_compaction(self):
        """Commit the switch in one short write transaction.

        Raises ``RuntimeError`` when no successful preparation exists.  Calling
        it again after the switch, or after reclamation, is a no-op.
        """
        with _locked_transition():
            with closing(self.connect()) as db:
                state = self._read_state(db)
            if state in _COMPACT_STATES:
                return
            if state != 'prepared':
                raise RuntimeError('compaction was not prepared')
            self._apply_finish()

    def reclaim_compaction(self):
        """Drop the obsolete row tables and vacuum the cache file.

        Raises ``RuntimeError`` unless the switch already succeeded.  Repeating
        it never changes the graph, and a partially completed reclamation can
        be resumed.
        """
        with _locked_transition():
            with closing(self.connect()) as db:
                state = self._read_state(db)
            if state not in _COMPACT_STATES:
                raise RuntimeError('compaction was not switched; call finish_compaction() first')
            if state == 'switched':
                self._finalize_layout()
            self._vacuum()

    # -- compaction internals ---------------------------------------------

    def _prepare_snapshot(self):
        with closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                state = self._read_state(db)
                if state in _COMPACT_STATES or state == 'prepared':
                    db.execute('COMMIT')
                    return
                for statement in COMPACT_SCHEMA + LOG_TRIGGER_SQL:
                    db.execute(statement)
                db.execute("INSERT OR REPLACE INTO cmeta(key, value) VALUES('format', 'compact')")
                db.execute("INSERT OR REPLACE INTO cmeta(key, value) VALUES('state', 'preparing')")
                db.execute('COMMIT')
            except BaseException:
                db.execute('ROLLBACK')
                raise

            # Snapshot every committed object.  Writers that commit after this
            # point are journalled by the triggers installed above.
            db.execute('BEGIN')
            compressed = [(digest, zlib.compress(payload, COMPRESS_LEVEL))
                          for digest, payload in db.execute('SELECT digest, payload FROM objects')]
            links = db.execute('SELECT parent, child FROM links').fetchall()
            roots = db.execute('SELECT name, digest FROM roots').fetchall()
            db.execute('ROLLBACK')

            db.execute('BEGIN IMMEDIATE')
            try:
                # Rebuild the staging copy from this snapshot.  A retried
                # preparation must not leave behind an object that was
                # reclaimed before the retry (no journal entry would exist to
                # remove it during finish).
                db.execute('DELETE FROM cobjects')
                db.execute('DELETE FROM clinks')
                db.execute('DELETE FROM croots')
                db.executemany('INSERT INTO cobjects(digest, payload) VALUES(?, ?)', compressed)
                db.executemany('INSERT OR IGNORE INTO clinks(parent, child) VALUES(?, ?)', links)
                db.executemany('INSERT OR REPLACE INTO croots(name, digest) VALUES(?, ?)', roots)
                db.execute("UPDATE cmeta SET value='prepared' WHERE key='state'")
                db.execute('COMMIT')
            except BaseException:
                db.execute('ROLLBACK')
                raise

    def _apply_finish(self):
        with closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                state = self._read_state(db)
                if state in _COMPACT_STATES:
                    db.execute('COMMIT')
                    return
                if state != 'prepared':
                    db.execute('ROLLBACK')
                    raise RuntimeError('compaction was not prepared')

                # Replay only the digests the legacy layout touched since the
                # snapshot.  The base tables themselves are the source of
                # truth: a journalled insert that is still present is copied,
                # one that is gone is removed from the compact copy.
                for (digest,) in db.execute('SELECT DISTINCT digest FROM c_log').fetchall():
                    base = db.execute('SELECT payload FROM objects WHERE digest=?',
                                      (digest,)).fetchone()
                    staged = db.execute('SELECT 1 FROM cobjects WHERE digest=?',
                                        (digest,)).fetchone() is not None
                    if base is None:
                        if staged:
                            db.execute('DELETE FROM cobjects WHERE digest=?', (digest,))
                            db.execute('DELETE FROM clinks WHERE parent=? OR child=?',
                                       (digest, digest))
                    elif not staged:
                        db.execute('INSERT INTO cobjects(digest, payload) VALUES(?, ?)',
                                   (digest, zlib.compress(base[0], COMPRESS_LEVEL)))
                        db.executemany(
                            'INSERT OR IGNORE INTO clinks(parent, child) VALUES(?, ?)',
                            db.execute('SELECT child FROM links WHERE parent=?', (digest,)))

                # The last committed root set wins in full.
                db.execute('DELETE FROM croots')
                db.executemany('INSERT INTO croots(name, digest) VALUES(?, ?)',
                               db.execute('SELECT name, digest FROM roots'))

                for trigger in LOG_TRIGGERS:
                    db.execute('DROP TRIGGER IF EXISTS %s' % trigger)
                for statement in REJECT_TRIGGERS:
                    db.execute(statement)
                db.execute("UPDATE cmeta SET value='switched' WHERE key='state'")
                db.execute("INSERT OR REPLACE INTO cmeta(key, value) VALUES('finish_complete', '1')")
                db.execute('COMMIT')
            except BaseException:
                try:
                    db.execute('ROLLBACK')
                except sqlite3.Error:
                    pass
                raise

    def _finalize_layout(self):
        with closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                state = self._read_state(db)
                if state == 'reclaimed':
                    db.execute('COMMIT')
                    return
                if state != 'switched':
                    db.execute('COMMIT')
                    return
                for trigger in LOG_TRIGGERS:
                    db.execute('DROP TRIGGER IF EXISTS %s' % trigger)
                # Dropping the tables drops their reject triggers too; recreate
                # empty guard tables so a legacy client cannot recreate or
                # mutate a parallel graph.  Table-by-table DDL keeps the whole
                # rewrite in one transaction, so an interrupted reclamation can
                # simply be run again.
                db.execute('DROP TABLE IF EXISTS links')
                db.execute('DROP TABLE IF EXISTS roots')
                db.execute('DROP TABLE IF EXISTS objects')
                for statement in BASE_SCHEMA:
                    db.execute(statement)
                for statement in REJECT_TRIGGERS:
                    db.execute(statement)
                db.execute('DELETE FROM c_log')
                db.execute("UPDATE cmeta SET value='reclaimed' WHERE key='state'")
                db.execute('COMMIT')
            except BaseException:
                try:
                    db.execute('ROLLBACK')
                except sqlite3.Error:
                    pass
                raise

    def _vacuum(self):
        last = None
        for _ in range(40):
            try:
                with closing(self.connect()) as db:
                    db.execute('VACUUM')
                    busy, _, _ = db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
                    # Reclaim's outcome for space is the truncated WAL: if a
                    # reader pinned an old frame the checkpoint reports busy
                    # and we retry, leaving the operation resumable.
                    if not busy:
                        return
                    last = 'wal checkpoint busy'
            except sqlite3.OperationalError as exc:
                last = exc
                if 'locked' not in str(exc) and 'busy' not in str(exc):
                    raise
            time.sleep(0.05)
        raise RuntimeError('could not reclaim the compact store: %s' % last)


class Editor:
    def __init__(self, db, compact=False):
        self.db = db
        self.compact = compact
        self.t = COMPACT_TABLES if compact else BASE_TABLES

    def add(self, payload, children=()):
        if not isinstance(payload, bytes) or len(payload) > MAX_PAYLOAD:
            raise ValueError('expected at most 64 KiB of bytes')
        if not isinstance(children, (tuple, list)) or len(children) > 32 or any(
                not isinstance(key, str) or not re.fullmatch('[0-9a-f]{64}', key) for key in children):
            raise ValueError('expected up to 32 child digests')
        children = sorted(set(children))
        digest = hashlib.sha256(struct.pack('>I', len(payload)) + payload + b''.join(bytes.fromhex(key) for key in children)).hexdigest()
        objects = self.t['objects']
        links = self.t['links']
        if self.db.execute('SELECT 1 FROM %s WHERE digest=?' % objects, (digest,)).fetchone():
            return digest
        if self.db.execute('SELECT COUNT(*) FROM %s' % objects).fetchone()[0] >= LIMIT:
            raise ValueError('object budget exhausted')
        if any(not self.db.execute('SELECT 1 FROM %s WHERE digest=?' % objects, (key,)).fetchone()
               for key in children):
            raise KeyError('missing child object')
        self.db.execute('INSERT INTO %s VALUES(?,?)' % objects,
                        (digest, _encode(payload, self.compact)))
        self.db.executemany('INSERT INTO %s VALUES(?,?)' % links,
                            ((digest, key) for key in children))
        return digest

    def publish(self, name, digest):
        if not isinstance(name, str) or not 1 <= len(name) <= 64:
            raise ValueError('invalid build root name')
        if not self.db.execute('SELECT 1 FROM %s WHERE digest=?' % self.t['objects'],
                               (digest,)).fetchone():
            raise KeyError(digest)
        self.db.execute('REPLACE INTO %s VALUES(?,?)' % self.t['roots'], (name, digest))

    def remove_root(self, name):
        if self.db.execute('DELETE FROM %s WHERE name=?' % self.t['roots'], (name,)).rowcount != 1:
            raise KeyError(name)

    def _live_digests(self):
        return {row[0] for row in self.db.execute(_live_sql(self.t))}

    def sweep(self):
        objects = self.t['objects']
        removed = self.db.execute(
            '''WITH RECURSIVE live(digest) AS (
                   SELECT digest FROM %(roots)s
                   UNION SELECT child FROM %(links)s JOIN live ON parent=live.digest
               ) DELETE FROM %(objects)s WHERE digest NOT IN (SELECT digest FROM live)
               RETURNING digest''' % self.t).fetchall()
        if self.compact:
            self.db.execute(
                'DELETE FROM %(links)s WHERE parent NOT IN (SELECT digest FROM %(objects)s) '
                'OR child NOT IN (SELECT digest FROM %(objects)s)' % self.t)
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
        objects = self.t['objects']
        links = self.t['links']
        live = self._live_digests()
        unreachable = {row[0] for row in db.execute('SELECT digest FROM %s' % objects)} - live
        if not unreachable:
            return ()

        # Order the unreachable subgraph with referrers (parents) before the
        # objects they reference (children).  Every parent of an unreachable
        # object is itself unreachable, otherwise reachability would include it.
        adjacency = {digest: [] for digest in unreachable}
        indegree = {digest: 0 for digest in unreachable}
        for parent, child in db.execute('SELECT parent, child FROM %s' % links):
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
            'DELETE FROM %s WHERE digest IN (%s) RETURNING digest' % (objects, placeholders),
            chosen).fetchall()
        if self.compact:
            db.execute(
                'DELETE FROM %s WHERE parent IN (%s)' % (links, placeholders), chosen)
        return tuple(sorted(digest for (digest,) in removed))
