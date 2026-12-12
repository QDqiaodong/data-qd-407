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

A reclaimed compact library can additionally be protected with
``enable_protection()``.  Protection material lives in a dedicated companion
directory (never in an object slot): every stored Deflate body gets a length
and SHA-256 record, and one global XOR parity blob lets a single object whose
body suffered an equal-length replacement of at most 4096 contiguous bytes be
recovered byte-for-byte through ``Editor.repair_object()``.

A reclaimed library can also subscribe one root with ``enable_feed(name)``.
Each successful ``batch()`` whose subscribed root digest moves from its
batch-entry value appends one contiguous, materialized closure delivery;
``peek_feed()``/``ack_feed()`` implement an at-most-two unacked ordered
queue whose acknowledgements live in the companion ``<path>.feed`` database,
so a consumer can confirm the committed head while the publisher is paused
inside its write transaction.  Delivery rows live in the main database and
commit atomically with the batch.
"""

from contextlib import closing, contextmanager
import hashlib
import heapq
import os
import re
import shutil
import sqlite3
import struct
import threading
import time
import uuid
import zlib
from pathlib import Path

LIMIT = 4096
MAX_OPEN_VIEWS = 4
SWEEP_STEP_MIN = 1
SWEEP_STEP_MAX = 32

# One unreleased build claim reserves exactly one of the original 4096 object
# slots (for the build's resulting root object) and pins its direct children
# and their transitive dependencies against reclamation until the claim is
# consumed, cancelled or reaped.
MAX_RECIPE = 256
BUILD_CLAIMS = 'build_claims'
BUILD_CLAIM_CHILDREN = 'build_claim_children'

BUILD_SCHEMA = (
    'CREATE TABLE IF NOT EXISTS build_claims('
    'ticket TEXT PRIMARY KEY, recipe BLOB NOT NULL, children TEXT NOT NULL, '
    'owner_pid INTEGER NOT NULL, owner_start TEXT NOT NULL)',
    'CREATE TABLE IF NOT EXISTS build_claim_children('
    'ticket TEXT NOT NULL, child TEXT NOT NULL, PRIMARY KEY(ticket, child))',
    'CREATE INDEX IF NOT EXISTS build_claim_identity ON build_claims(recipe, children)',
)

# A feed keeps at most this many unacknowledged deliveries per subscription;
# the publisher must wait for the deployment side to confirm the head before
# another delivery can be committed.
FEED_MAX_UNACKED = 2
FEED_DB_SUFFIX = '.feed'

# A draft is a durable, process-independent working closure stored in a
# companion database.  Its objects do not consume any of the main graph's
# original 4,096 slots or any fixed-view slot.  A draft contains at most the
# frozen committed closure plus the objects added while working on it.
DRAFT_MAX_OBJECTS = LIMIT
DRAFT_DB_SUFFIX = '.drafts'

DRAFT_SCHEMA = (
    'CREATE TABLE IF NOT EXISTS drafts('
    'id TEXT PRIMARY KEY, root_name TEXT NOT NULL, root_digest TEXT NOT NULL, '
    'seq INTEGER NOT NULL UNIQUE, created_at REAL NOT NULL)',
    'CREATE TABLE IF NOT EXISTS draft_meta(key TEXT PRIMARY KEY, value INTEGER NOT NULL)',
    'CREATE TABLE IF NOT EXISTS draft_objects('
    'draft_id TEXT NOT NULL REFERENCES drafts(id) ON DELETE CASCADE, '
    'digest TEXT NOT NULL, payload BLOB NOT NULL, kind TEXT NOT NULL, '
    'PRIMARY KEY(draft_id, digest))',
    'CREATE TABLE IF NOT EXISTS draft_links('
    'draft_id TEXT NOT NULL REFERENCES drafts(id) ON DELETE CASCADE, '
    'parent TEXT NOT NULL, child TEXT NOT NULL, '
    'PRIMARY KEY(draft_id, parent, child))',
    'CREATE INDEX IF NOT EXISTS draft_object_digest '
    'ON draft_objects(draft_id, digest)',
)

MAX_PAYLOAD = 65536
COMPRESS_LEVEL = 6

# A repair is only guaranteed for an equal-length replacement of a single
# contiguous span of at most this many bytes of one stored Deflate body.
MAX_REPAIR_SPAN = 4096

PROTECT_DIR_NAME = 'protection'
PROTECT_DB_NAME = 'manifest.sqlite'
PROTECT_FLAG_KEY = 'protected'

PROTECT_SCHEMA = (
    'CREATE TABLE IF NOT EXISTS pmeta(key TEXT PRIMARY KEY, value BLOB NOT NULL)',
    'CREATE TABLE IF NOT EXISTS pobjects('
    'digest TEXT PRIMARY KEY, length INTEGER NOT NULL, hash32 BLOB NOT NULL)',
    # XOR of every current Deflate body, little-endian integers padded to the
    # widest body.  Losing one body lets us reconstruct it as parity XOR of
    # all the others; equal-length corruption therefore needs no search.
    'CREATE TABLE IF NOT EXISTS pparity(id INTEGER PRIMARY KEY CHECK(id=1), value BLOB)',
    # Repairs applied inside an ambient batch are staged here before the main
    # transaction commits; a crash between the two databases lets the next
    # open reconcile the parity instead of leaving it silently wrong.
    'CREATE TABLE IF NOT EXISTS ppending(digest TEXT PRIMARY KEY, body BLOB NOT NULL)',
)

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

# Ordered build feed.  The delivery records and their materialized closure
# bytes live in the *main* database tables below, so a delivery is committed
# by the very same single SQLite transaction as the graph repoint/reclamation
# (atomic even if the process dies mid-commit).  Acknowledgements live in the
# companion ``<path>.feed`` database: a deployment process can confirm the
# committed queue head while the publisher holds the main write lock and is
# paused inside a batch, because ack writes never touch the main database.
# The materialized closure rows keep delivered bytes readable even after the
# main graph reclaims every slot the closure occupied in ``cobjects``.
FEED_MAIN_SCHEMA = (
    'CREATE TABLE IF NOT EXISTS feed_deliveries('
    'seq INTEGER PRIMARY KEY, root_digest TEXT NOT NULL)',
    'CREATE TABLE IF NOT EXISTS feed_objects('
    'seq INTEGER NOT NULL REFERENCES feed_deliveries(seq) ON DELETE CASCADE, '
    'digest TEXT NOT NULL, payload BLOB NOT NULL, '
    'PRIMARY KEY(seq, digest))',
)

FEED_ACK_SCHEMA = '''
    CREATE TABLE IF NOT EXISTS feed_meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS feed_acks(seq INTEGER PRIMARY KEY);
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


def _live_sql(tables, claims=False):
    """Return SQL selecting every digest reachable from a root (plus pins)."""
    if claims:
        # Every unreleased build claim pins its direct children and their
        # transitive dependencies, exactly like reachability from a root.
        tables = dict(tables, build=BUILD_CLAIM_CHILDREN)
        seeds = ('SELECT digest FROM %(roots)s UNION '
                 'SELECT child FROM %(build)s' % tables)
    else:
        seeds = 'SELECT digest FROM %(roots)s' % tables
    return ('''WITH RECURSIVE
        seeds(digest) AS (%s),
        live(digest) AS (
            SELECT digest FROM seeds
            UNION SELECT child FROM %%(links)s JOIN live ON parent=live.digest
        ) SELECT digest FROM live''' % seeds) % tables


def _reclaim_sql(tables, claims=False):
    """Return the ``DELETE ... RETURNING`` collecting the unreachable set."""
    if claims:
        tables = dict(tables, build=BUILD_CLAIM_CHILDREN)
        seeds = ('SELECT digest FROM %(roots)s UNION '
                 'SELECT child FROM %(build)s' % tables)
    else:
        seeds = 'SELECT digest FROM %(roots)s' % tables
    return ('''WITH RECURSIVE
        seeds(digest) AS (%s),
        live(digest) AS (
            SELECT digest FROM seeds
            UNION SELECT child FROM %%(links)s JOIN live ON parent=live.digest
        ) DELETE FROM %%(objects)s WHERE digest NOT IN (SELECT digest FROM live)
        RETURNING digest''' % seeds) % tables


def _decode(payload, compressed):
    return zlib.decompress(payload) if compressed else payload


def _encode(payload, compressed):
    return zlib.compress(payload, COMPRESS_LEVEL) if compressed else payload


def _is_rejection(exc):
    return isinstance(exc, sqlite3.IntegrityError) and REJECT_MESSAGE in str(exc)


def _raise_write_rejected(exc):
    raise RuntimeError('compact store: the graph is read-only after compaction') from exc


def _object_digest(payload, children):
    """Recompute the content digest used by ``Editor.add``."""
    return hashlib.sha256(
        struct.pack('>I', len(payload)) + payload
        + b''.join(bytes.fromhex(key) for key in children)).hexdigest()


def _normalize_children(children):
    """Validate and canonicalize a direct-children argument like ``add`` does."""
    if not isinstance(children, (tuple, list)) or len(children) > 32 or any(
            not isinstance(key, str) or not re.fullmatch('[0-9a-f]{64}', key)
            for key in children):
        raise ValueError('expected up to 32 child digests')
    return sorted(set(children))


def _proc_stat(pid):
    """Return ``(state, starttime)`` for a Linux pid, or ``None`` if gone."""
    try:
        with open('/proc/%d/stat' % pid, 'rb') as handle:
            data = handle.read()
    except OSError:
        return None
    # The comm field may contain spaces and parentheses; fields resume after
    # the final ')'.  starttime is overall field 22, i.e. token 19 here.
    try:
        rest = data[data.rfind(b')') + 2:].split()
        return rest[0].decode('ascii', 'replace'), rest[19].decode('ascii', 'replace')
    except (IndexError, ValueError):
        return None


def _current_identity():
    info = _proc_stat(os.getpid())
    return (os.getpid(), info[1] if info is not None else '')


def _owner_alive(pid, starttime):
    """Whether the claiming process is still running (zombies count as gone).

    A ticket is released once its owner exits, even before the parent reaps
    the zombie; a live but paused or slow process keeps its claim.  A reused
    pid is detected by comparing the process start time.
    """
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return False
    info = _proc_stat(pid)
    if info is None:
        try:
            os.kill(pid, 0)
        except OSError:
            return False
        return True
    state, current_start = info
    if state in ('Z', 'X', 'x'):
        return False
    if starttime and current_start != starttime:
        return False
    return True


def _strict_decode(body):
    """Decompress one stored Deflate body with every guard the spec names.

    Raises ``ValueError`` for an incomplete stream, output above 64 KiB or
    trailing bytes after the Deflate end-of-stream marker.  A corrupted body
    that zlib itself rejects surfaces as ``ValueError`` too.
    """
    decoder = zlib.decompressobj()
    try:
        payload = decoder.decompress(body, MAX_PAYLOAD + 1)
        if not decoder.eof:
            payload += decoder.flush(MAX_PAYLOAD + 1 - len(payload))
    except zlib.error as exc:
        raise ValueError('stored Deflate body is corrupt: %s' % exc)
    if not decoder.eof:
        raise ValueError('stored Deflate body is incomplete')
    if decoder.unused_data:
        raise ValueError('stored Deflate body has %d extra trailing bytes'
                         % len(decoder.unused_data))
    if len(payload) > MAX_PAYLOAD:
        raise ValueError('decoded object exceeds the 64 KiB payload limit')
    return payload


def _xor_blobs(blobs, width):
    """XOR equally wide little-endian integers built from the given blobs."""
    acc = 0
    for blob in blobs:
        acc ^= int.from_bytes(blob, 'little')
    return acc.to_bytes(width, 'little')


class GraphStore:
    def __init__(self, path):
        self.path = path
        # Fixed views are materialized in a companion database.  The main
        # library may be held open by an uncommitted builder transaction that
        # only repoints a root; a view capture must still commit independently
        # while that writer keeps the main database write lock.
        self.views_path = str(path) + '.views'
        # The ordered delivery feed has its own companion database for the
        # same lock-isolation reason: consumer peeks/acks must not wait on the
        # publisher's open main-graph write transaction.
        self.feed_path = str(path) + FEED_DB_SUFFIX
        # Durable draft working sets use their own companion database.  This
        # keeps fork/add progress independent of the main graph's write lock
        # while another process is paused inside an uncommitted root switch.
        self.drafts_path = str(path) + DRAFT_DB_SUFFIX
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
            self.protected = self._read_protected(db)
        with closing(self.connect_views()) as vdb:
            vdb.executescript(VIEW_SCHEMA)
        if self.protected:
            # Finish any manifest update whose main-database commit landed but
            # whose companion transaction did not, before any reader observes
            # the library.
            self._reconcile_protection()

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

    def connect_feed(self):
        db = sqlite3.connect(self.feed_path, timeout=60, isolation_level=None)
        db.execute('PRAGMA foreign_keys=ON')
        db.execute('PRAGMA synchronous=FULL')
        db.execute('PRAGMA busy_timeout=60000')
        if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
            raise RuntimeError('requires SQLite WAL mode')
        return db

    def connect_drafts(self):
        db = sqlite3.connect(self.drafts_path, timeout=60, isolation_level=None)
        db.execute('PRAGMA foreign_keys=ON')
        db.execute('PRAGMA synchronous=FULL')
        db.execute('PRAGMA busy_timeout=60000')
        if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
            raise RuntimeError('requires SQLite WAL mode')
        return db

    def connect_protection(self):
        db = sqlite3.connect(self.protection_path, timeout=60, isolation_level=None)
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

    @property
    def protection_path(self):
        return str(Path(self.path).parent / PROTECT_DIR_NAME / PROTECT_DB_NAME)

    @staticmethod
    def _read_protected(db):
        if db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='cmeta'").fetchone() is None:
            return False
        row = db.execute('SELECT value FROM cmeta WHERE key=?',
                         (PROTECT_FLAG_KEY,)).fetchone()
        return row is not None and row[0] == '1'

    # -- reads -------------------------------------------------------------

    def _read_closure(self, db, name):
        state = self._read_state(db)
        tables, compressed = _tables(state)
        root = db.execute('SELECT digest FROM %s WHERE name=?' % tables['roots'],
                          (name,)).fetchone()
        if root is None:
            raise KeyError(name)
        rows = db.execute(_closure_sql(tables), (root[0],))
        bodies = {digest: payload for digest, payload in rows}
        if self._read_protected(db):
            # A single unverifiable member poisons the whole closure: callers
            # never receive a mapping whose bytes disagree with its digests.
            return root[0], self._verify_closure(db, tables, bodies)
        return root[0], {digest: _decode(payload, compressed) for digest, payload in bodies.items()}

    def _verify_closure(self, db, tables, bodies):
        """Decode and authenticate every member of a protected closure."""
        children = {}
        for digest in bodies:
            kids = tuple(row[0] for row in db.execute(
                'SELECT child FROM %s WHERE parent=? ORDER BY child' % tables['links'],
                (digest,)))
            children[digest] = kids
        mapping = {}
        for digest, body in bodies.items():
            payload = _strict_decode(body)
            if _object_digest(payload, children[digest]) != digest:
                raise ValueError('object %s failed digest verification' % digest)
            mapping[digest] = payload
        return mapping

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

    # -- ordered build feed ------------------------------------------------

    def enable_feed(self, name):
        """Subscribe this library to ordered deliveries of build root ``name``.

        The library must have completed ``reclaim_compaction()``.  Subscriptions
        take effect from the next successful batch: builds already committed at
        enable time are intentionally not backfilled.  A library has exactly one
        subscription; calling again with the same ``name`` is a side-effect-free
        no-op, while subscribing to a different root or enabling in any other
        layout state raises ``RuntimeError``.  Subscription config and
        acknowledgements are durable in the companion ``<path>.feed`` database;
        delivery records live in the main library and commit atomically with
        each producing batch, so configuration and progress survive reopening.
        The root name follows the same validation rule as ``Editor.publish``.
        """
        if not isinstance(name, str) or not 1 <= len(name) <= 64:
            raise ValueError('invalid build root name')
        with _locked_transition():
            with closing(self.connect()) as db:
                state = self._read_state(db)
                if state != 'reclaimed':
                    raise RuntimeError(
                        'feed can only be enabled after reclaim_compaction()')
            # Delivery tables live in the main library so each delivery joins
            # the batch transaction that produces the root change.
            with closing(self.connect()) as mdb:
                mdb.execute('BEGIN IMMEDIATE')
                try:
                    for statement in FEED_MAIN_SCHEMA:
                        mdb.execute(statement)
                    mdb.execute('COMMIT')
                except BaseException:
                    mdb.execute('ROLLBACK')
                    raise
            # Subscription config and consumer acknowledgements live in the
            # companion store, which the publisher never writes during batch
            # commit.
            with closing(self.connect_feed()) as fdb:
                fdb.executescript(FEED_ACK_SCHEMA)
                fdb.execute('BEGIN IMMEDIATE')
                try:
                    existing = fdb.execute(
                        "SELECT value FROM feed_meta WHERE key='name'").fetchone()
                    if existing is not None:
                        if existing[0] != name:
                            raise RuntimeError(
                                'feed is already subscribed to root %r; '
                                'cannot change the subscription to %r'
                                % (existing[0], name))
                        # Same subscription: no side effect on sequence,
                        # deliveries or acknowledgement progress.
                        fdb.execute(
                            "INSERT OR IGNORE INTO feed_meta(key, value) "
                            "VALUES('enabled', '1')")
                    else:
                        fdb.execute(
                            "INSERT INTO feed_meta(key, value) "
                            "VALUES('enabled', '1')")
                        fdb.execute(
                            "INSERT INTO feed_meta(key, value) "
                            "VALUES('name', ?)", (name,))
                    fdb.execute('COMMIT')
                except BaseException:
                    fdb.execute('ROLLBACK')
                    raise

    @staticmethod
    def _feed_subscribed_name(fdb):
        row = fdb.execute(
            "SELECT value FROM feed_meta WHERE key='name'").fetchone()
        return row[0] if row is not None else None

    def _feed_batch_start(self, db, state):
        """Read the subscribed root digest as of the opening batch transaction.

        The feed configuration is read through a short-lived connection to the
        companion store, so this never waits on or participates in the main
        write lock.  Returns ``(name, digest)`` where ``digest`` is ``None``
        when the root does not exist yet, or ``(None, None)`` when no feed is
        enabled for this library.
        """
        if not Path(self.feed_path).exists():
            return None, None
        with closing(self.connect_feed()) as fdb:
            name = self._feed_subscribed_name(fdb)
        if name is None:
            return None, None
        tables, _compressed = _tables(state)
        root = db.execute(
            'SELECT digest FROM %s WHERE name=?' % tables['roots'],
            (name,)).fetchone()
        return name, (root[0] if root is not None else None)

    def _feed_deliver(self, db, name, start_digest):
        """Append the at-most-one delivery owed by a batch about to commit.

        The delivery rows are written into the batch's own main-database
        transaction, so they commit atomically with the root repoint and the
        batch's reclamations.  The unacked cap is derived from the companion
        acknowledgement store: acknowledgements committed by other processes
        before the batch body ended are already visible.  A full queue raises
        :class:`OverflowError` before any delivery row is written; the caller's
        rollback then undoes every batch change.
        """
        tables, _compressed = _tables(self._read_state(db))
        end_row = db.execute(
            'SELECT digest FROM %s WHERE name=?' % tables['roots'],
            (name,)).fetchone()
        end_digest = end_row[0] if end_row is not None else None
        # No delivery when the root is absent at commit, when its digest is
        # unchanged from batch entry (a no-op repoint, delete-and-recreate or
        # a ping-pong back to the original digest), or when only other roots
        # were touched.
        if end_digest is None or end_digest == start_digest:
            return

        # Acknowledgements are a strict prefix 1..last_acked because
        # ack_feed only ever confirms the current queue head.
        with closing(self.connect_feed()) as adb:
            last_acked = adb.execute(
                'SELECT COALESCE(MAX(seq), 0) FROM feed_acks').fetchone()[0]
        unacked = db.execute(
            'SELECT COUNT(*) FROM feed_deliveries WHERE seq > ?',
            (last_acked,)).fetchone()[0]
        if unacked >= FEED_MAX_UNACKED:
            raise OverflowError(
                'feed for root %r already has %d unacknowledged deliveries '
                '(limit %d); acknowledge the queue head before committing '
                'this build' % (name, unacked, FEED_MAX_UNACKED))

        seq = db.execute(
            'SELECT COALESCE(MAX(seq), 0) + 1 FROM feed_deliveries'
        ).fetchone()[0]
        # Capture the final root's complete closure inside this transaction;
        # the copied (decoded) bytes outlive main-graph reclamation.
        root_digest, objects = self._read_closure(db, name)
        db.execute(
            'INSERT INTO feed_deliveries(seq, root_digest) VALUES(?, ?)',
            (seq, root_digest))
        db.executemany(
            'INSERT INTO feed_objects(seq, digest, payload) '
            'VALUES(?, ?, ?)',
            ((seq, digest, payload) for digest, payload in objects.items()))

    def _feed_last_acked(self, fdb):
        return fdb.execute(
            'SELECT COALESCE(MAX(seq), 0) FROM feed_acks').fetchone()[0]

    def peek_feed(self):
        """Return the earliest unacknowledged delivery without consuming it.

        Returns ``(seq, root_digest, objects)`` where ``seq`` is the
        one-based continuous delivery number and ``objects`` is the same
        ``{digest: payload}`` mapping produced by :meth:`walk`.  Returns
        ``None`` when the queue has no unacknowledged delivery.  Raises
        ``RuntimeError`` when feed is not enabled.
        """
        if not Path(self.feed_path).exists():
            raise RuntimeError('feed is not enabled for this library')
        with closing(self.connect_feed()) as adb:
            if self._feed_subscribed_name(adb) is None:
                raise RuntimeError('feed is not enabled for this library')
            last_acked = self._feed_last_acked(adb)
        # Delivery records are in the main library; a WAL read never waits on
        # a publisher that holds the main write transaction.
        with closing(self.connect()) as mdb:
            mdb.execute('BEGIN')
            try:
                head = mdb.execute(
                    'SELECT seq, root_digest FROM feed_deliveries '
                    'WHERE seq > ? ORDER BY seq LIMIT 1',
                    (last_acked,)).fetchone()
                if head is None:
                    return None
                seq, root_digest = head
                objects = dict(mdb.execute(
                    'SELECT digest, payload FROM feed_objects '
                    'WHERE seq=? ORDER BY digest', (seq,)))
                return seq, root_digest, objects
            finally:
                mdb.execute('ROLLBACK')

    def ack_feed(self, seq):
        """Acknowledge the earliest unacknowledged delivery.

        Confirming the current queue head returns ``True``.  Replaying a seq
        number that was already confirmed returns ``False``.  Any other
        number (a later unacknowledged entry, a never-delivered or invalid
        number) raises ``ValueError``.  Acknowledgements are committed in the
        companion store independently of the publisher's batch and survive its
        rollback or process exit.  Raises ``RuntimeError`` when feed is not
        enabled.
        """
        if not Path(self.feed_path).exists():
            raise RuntimeError('feed is not enabled for this library')
        with closing(self.connect_feed()) as fdb:
            if self._feed_subscribed_name(fdb) is None:
                raise RuntimeError('feed is not enabled for this library')
            if isinstance(seq, bool) or not isinstance(seq, int):
                raise ValueError('invalid feed sequence number: %r' % (seq,))
            fdb.execute('BEGIN IMMEDIATE')
            try:
                last_acked = self._feed_last_acked(fdb)
                # The head is the first delivery beyond the acknowledged
                # prefix; read it from the main library (WAL snapshot).
                with closing(self.connect()) as mdb:
                    mdb.execute('BEGIN')
                    try:
                        head_seq = mdb.execute(
                            'SELECT MIN(seq) FROM feed_deliveries '
                            'WHERE seq > ?', (last_acked,)).fetchone()[0]
                    finally:
                        mdb.execute('ROLLBACK')
                if head_seq is not None and seq == head_seq:
                    fdb.execute('INSERT INTO feed_acks(seq) VALUES(?)', (seq,))
                    fdb.execute('COMMIT')
                    return True
                if 1 <= seq <= last_acked:
                    # A replay of a number this deployment already confirmed.
                    fdb.execute('COMMIT')
                    return False
                raise ValueError(
                    'feed seq %r is not the earliest unacknowledged delivery'
                    % (seq,))
            except BaseException:
                fdb.execute('ROLLBACK')
                raise

    # -- durable drafts ----------------------------------------------------

    def _require_draft_layout(self):
        with closing(self.connect()) as db:
            state = self._read_state(db)
        if state != 'reclaimed':
            raise RuntimeError(
                'draft workflows require a library after reclaim_compaction()')

    @staticmethod
    def _draft_schema_present(db):
        return db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='drafts'"
        ).fetchone() is not None

    @staticmethod
    def _draft_closure_sql(prefix=''):
        """Return the recursive closure query for a draft database.

        ``prefix`` is empty when the connection is itself the draft database,
        or ``'draft_store.'`` when the draft database is ATTACHed to an
        ambient main-graph transaction.
        """
        return (
            'WITH RECURSIVE reachable(digest) AS (\n'
            '    SELECT ?\n'
            '    UNION\n'
            '    SELECT l.child FROM {prefix}draft_links l\n'
            '    JOIN reachable r ON l.parent = r.digest\n'
            '    WHERE l.draft_id = ?\n'
            ')\n'
            'SELECT o.digest, o.payload FROM {prefix}draft_objects o\n'
            'JOIN reachable r ON o.digest = r.digest\n'
            'WHERE o.draft_id = ?\n'
            'ORDER BY o.digest'
        ).format(prefix=prefix)

    def fork_draft(self, name):
        """Freeze the committed closure of root ``name`` into a new draft.

        The snapshot is stored in the durable companion ``<path>.drafts``
        database and is independent of the main graph's 4,096 object slots,
        the four fixed-view slots and later main-graph reclamation.  The
        returned id is unique and never reused.  At most one unfinished draft
        may exist for a library.

        A read transaction sees only committed main-graph state, so a writer
        paused inside an uncommitted repoint/reclamation cannot change the
        frozen closure.
        """
        self._require_draft_layout()
        with closing(self.connect()) as mdb:
            mdb.execute('BEGIN')
            try:
                root_digest, snapshot = self._read_closure(mdb, name)
                placeholders = ','.join('?' for _ in snapshot)
                link_rows = mdb.execute(
                    'SELECT parent, child FROM %s WHERE parent IN (%s)'
                    % (COMPACT_TABLES['links'], placeholders),
                    tuple(snapshot)).fetchall()
            finally:
                mdb.execute('ROLLBACK')

        with closing(self.connect_drafts()) as ddb:
            for statement in DRAFT_SCHEMA:
                ddb.execute(statement)
            ddb.execute('BEGIN IMMEDIATE')
            try:
                if ddb.execute('SELECT COUNT(*) FROM drafts').fetchone()[0]:
                    raise ValueError('this library already has an unfinished draft')
                ddb.execute(
                    "INSERT OR IGNORE INTO draft_meta(key, value) VALUES('seq', 0)")
                seq = ddb.execute(
                    "SELECT value FROM draft_meta WHERE key='seq'").fetchone()[0] + 1
                ddb.execute(
                    "UPDATE draft_meta SET value=? WHERE key='seq'", (seq,))
                draft_id = 'draft_%012d_%s' % (seq, uuid.uuid4().hex)
                ddb.execute(
                    'INSERT INTO drafts(id, root_name, root_digest, seq, created_at) '
                    'VALUES(?, ?, ?, ?, ?)',
                    (draft_id, name, root_digest, seq, time.time()))
                ddb.executemany(
                    'INSERT INTO draft_objects(draft_id, digest, payload, kind) '
                    'VALUES(?, ?, ?, ?)',
                    [(draft_id, digest, payload, 'frozen')
                     for digest, payload in sorted(snapshot.items())])
                ddb.executemany(
                    'INSERT INTO draft_links(draft_id, parent, child) '
                    'VALUES(?, ?, ?)',
                    [(draft_id, parent, child) for parent, child in link_rows])
                ddb.execute('COMMIT')
            except BaseException:
                ddb.execute('ROLLBACK')
                raise
        return draft_id

    def add_draft(self, draft_id, payload, children=()):
        """Add one content-addressed object to a draft using ``Editor.add`` rules.

        The object may reference only the draft's frozen closure and objects
        already saved in this draft.  Adding the same digest again is a
        deduplicated no-op and returns that digest.  Frozen plus saved objects
        may not exceed :data:`LIMIT` distinct objects.  Every successful add is
        committed immediately and remains usable from another process.
        """
        self._require_draft_layout()
        if not isinstance(payload, bytes) or len(payload) > MAX_PAYLOAD:
            raise ValueError('expected at most 64 KiB of bytes')
        kids = _normalize_children(children)
        digest = _object_digest(payload, kids)

        with closing(self.connect_drafts()) as ddb:
            if not self._draft_schema_present(ddb):
                raise KeyError(draft_id)
            ddb.execute('BEGIN IMMEDIATE')
            try:
                if ddb.execute('SELECT 1 FROM drafts WHERE id=?',
                                (draft_id,)).fetchone() is None:
                    raise KeyError(draft_id)
                if ddb.execute(
                        'SELECT 1 FROM draft_objects WHERE draft_id=? AND digest=?',
                        (draft_id, digest)).fetchone() is not None:
                    ddb.execute('COMMIT')
                    return digest

                count = ddb.execute(
                    'SELECT COUNT(*) FROM draft_objects WHERE draft_id=?',
                    (draft_id,)).fetchone()[0]
                if count >= DRAFT_MAX_OBJECTS:
                    raise ValueError(
                        'draft contains at most %d distinct objects'
                        % DRAFT_MAX_OBJECTS)
                for key in kids:
                    if ddb.execute(
                            'SELECT 1 FROM draft_objects WHERE draft_id=? AND digest=?',
                            (draft_id, key)).fetchone() is None:
                        raise KeyError(key)

                ddb.execute(
                    'INSERT INTO draft_objects(draft_id, digest, payload, kind) '
                    'VALUES(?, ?, ?, ?)',
                    (draft_id, digest, payload, 'added'))
                ddb.executemany(
                    'INSERT INTO draft_links(draft_id, parent, child) VALUES(?, ?, ?)',
                    ((draft_id, digest, key) for key in kids))
                ddb.execute('COMMIT')
                return digest
            except BaseException:
                ddb.execute('ROLLBACK')
                raise

    def walk_draft(self, draft_id, digest):
        """Return ``digest``'s complete draft closure as ``{digest: payload}``."""
        self._require_draft_layout()
        with closing(self.connect_drafts()) as ddb:
            if not self._draft_schema_present(ddb):
                raise KeyError(draft_id)
            if ddb.execute('SELECT 1 FROM drafts WHERE id=?',
                           (draft_id,)).fetchone() is None:
                raise KeyError(draft_id)
            if ddb.execute(
                    'SELECT 1 FROM draft_objects WHERE draft_id=? AND digest=?',
                    (draft_id, digest)).fetchone() is None:
                raise KeyError(digest)
            rows = ddb.execute(
                self._draft_closure_sql(), (digest, draft_id, draft_id)).fetchall()
            return {member: payload for member, payload in rows}

    def drop_draft(self, draft_id):
        """End and remove an unfinished draft.

        The first successful drop returns ``True``.  An unknown, already ended
        or repeated id returns ``False``.
        """
        self._require_draft_layout()
        if not isinstance(draft_id, str):
            return False
        with closing(self.connect_drafts()) as ddb:
            if not self._draft_schema_present(ddb):
                return False
            ddb.execute('BEGIN IMMEDIATE')
            try:
                if ddb.execute('SELECT 1 FROM drafts WHERE id=?',
                               (draft_id,)).fetchone() is None:
                    ddb.execute('COMMIT')
                    return False
                ddb.execute('DELETE FROM draft_links WHERE draft_id=?', (draft_id,))
                ddb.execute('DELETE FROM draft_objects WHERE draft_id=?', (draft_id,))
                ddb.execute('DELETE FROM drafts WHERE id=?', (draft_id,))
                ddb.execute('COMMIT')
                return True
            except BaseException:
                ddb.execute('ROLLBACK')
                raise

    # -- build reservations ------------------------------------------------

    def _ensure_build_schema(self, db):
        for statement in BUILD_SCHEMA:
            db.execute(statement)

    def _build_schema_present(self, db):
        return db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
            (BUILD_CLAIMS,)).fetchone() is not None

    def _release_dead_claims(self, db):
        """Delete claims whose owning process has exited; return their tickets."""
        rows = db.execute(
            'SELECT ticket, owner_pid, owner_start FROM %s ORDER BY ticket'
            % BUILD_CLAIMS).fetchall()
        dead = [ticket for ticket, pid, start in rows
                if not _owner_alive(pid, start)]
        for ticket in dead:
            db.execute('DELETE FROM %s WHERE ticket=?' % BUILD_CLAIM_CHILDREN,
                       (ticket,))
            db.execute('DELETE FROM %s WHERE ticket=?' % BUILD_CLAIMS, (ticket,))
        return tuple(dead)

    def _build_identity(self, recipe, children):
        return (bytes(recipe), '\x00'.join(children))

    def _stored_identity(self, row):
        return (bytes(row[1]), row[2])

    def _live_object_count(self, db):
        tables, _compressed = _tables(self._read_state(db))
        return db.execute('SELECT COUNT(*) FROM %s' % tables['objects']).fetchone()[0]

    @staticmethod
    def _require_reclaimed(db):
        state = GraphStore._read_state(db)
        if state != 'reclaimed':
            raise RuntimeError(
                'build reservations require a reclaimed compact library')

    def claim_build(self, recipe, children=()):
        """Reserve compile rights for one build identity on this compact library.

        ``recipe`` is 1..256 bytes of ``bytes``; the identity is the recipe
        together with the canonicalized direct-children set (same child rules
        as :meth:`Editor.add`).  The library must be a reclaimed compact one;
        any other layout state raises ``RuntimeError``.  A claim takes one of
        the original 4096 object slots for the build's future root and pins
        the claimed children and their transitive dependencies against
        ``sweep``/``sweep_step``.

        Returns a fresh, never-reused ticket string when the identity is free
        and at least one slot is available.  Returns ``None`` when this exact
        identity already has an unreleased claim (even if no slot remains).
        Raises ``ValueError`` for an invalid recipe or a missing dependency on
        the first claim, and ``OverflowError`` when no slot is available.
        A claim left behind by an exited process is released before deciding.
        """
        if not isinstance(recipe, bytes) or not 1 <= len(recipe) <= MAX_RECIPE:
            raise ValueError('recipe must be 1..%d bytes' % MAX_RECIPE)
        kids = _normalize_children(children)
        identity = self._build_identity(recipe, kids)
        pid, start = _current_identity()

        with closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                self._require_reclaimed(db)
                self._ensure_build_schema(db)
                self._release_dead_claims(db)
                tables, _compressed = _tables(self._read_state(db))
                for row in db.execute(
                        'SELECT ticket, recipe, children FROM %s' % BUILD_CLAIMS):
                    if self._stored_identity(row) == identity:
                        db.execute('COMMIT')
                        return None
                # First claim of this identity: every direct child must already
                # be a stored main-graph object.
                for key in kids:
                    if db.execute('SELECT 1 FROM %s WHERE digest=?'
                                  % tables['objects'], (key,)).fetchone() is None:
                        raise KeyError(key)
                # One unreleased claim already reserves one slot each; a new
                # claim needs one more beyond the stored objects.
                reserved = db.execute(
                    'SELECT COUNT(*) FROM %s' % BUILD_CLAIMS).fetchone()[0]
                if self._live_object_count(db) + reserved >= LIMIT:
                    raise OverflowError(
                        'no object slot available to claim a build reservation')
                ticket = uuid.uuid4().hex
                db.execute(
                    'INSERT INTO %s(ticket, recipe, children, owner_pid, owner_start) '
                    'VALUES(?, ?, ?, ?, ?)' % BUILD_CLAIMS,
                    (ticket, recipe, '\x00'.join(kids), pid, start))
                db.executemany(
                    'INSERT INTO %s(ticket, child) VALUES(?, ?)' % BUILD_CLAIM_CHILDREN,
                    ((ticket, key) for key in kids))
                db.execute('COMMIT')
                return ticket
            except BaseException:
                db.execute('ROLLBACK')
                raise

    def cancel_build(self, ticket):
        """Release the caller's own build claim.

        Returns ``True`` the first time the claiming process cancels its own
        claim, and ``False`` for a repeated, unknown or foreign ticket.
        """
        if not isinstance(ticket, str):
            return False
        pid, start = _current_identity()
        with closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                if not self._build_schema_present(db):
                    db.execute('COMMIT')
                    return False
                row = db.execute(
                    'SELECT owner_pid, owner_start FROM %s WHERE ticket=?'
                    % BUILD_CLAIMS, (ticket,)).fetchone()
                if row is None or row[0] != pid or row[1] != start:
                    db.execute('COMMIT')
                    return False
                db.execute('DELETE FROM %s WHERE ticket=?' % BUILD_CLAIM_CHILDREN,
                           (ticket,))
                db.execute('DELETE FROM %s WHERE ticket=?' % BUILD_CLAIMS, (ticket,))
                db.execute('COMMIT')
                return True
            except BaseException:
                db.execute('ROLLBACK')
                raise

    def reap_builds(self):
        """Release claims whose owning process has exited.

        Returns the affected tickets in lexical order.  A live (even paused or
        slow) owner keeps its claim; a zombie or otherwise exited process does
        not.  Repeated calls are harmless and never touch a newer claim of the
        same recipe.
        """
        with closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                if not self._build_schema_present(db):
                    db.execute('COMMIT')
                    return ()
                reaped = self._release_dead_claims(db)
                db.execute('COMMIT')
                return reaped
            except BaseException:
                db.execute('ROLLBACK')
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
            protected = self._read_protected(db)
            claims = compact and self._build_schema_present(db)
            editor = Editor(db, compact, store=self if protected else None,
                            claims=claims, drafts_path=self.drafts_path)
            # Capture the subscribed root's digest as of batch entry so the
            # commit-time decision can tell a real repoint from a no-op
            # (delete+recreate, ping-pong or another root's batch).
            feed_name, feed_start_digest = self._feed_batch_start(db, state)
            try:
                yield editor
                if feed_name is not None:
                    # Raises OverflowError when the two-slot queue is full;
                    # the except branch below rolls back the whole batch.
                    self._feed_deliver(db, feed_name, feed_start_digest)
                db.execute('COMMIT')
            except BaseException as exc:
                try:
                    db.execute('ROLLBACK')
                except sqlite3.Error:
                    pass
                if protected:
                    # Staged repairs must not survive an outer rollback.
                    self._discard_pending(editor)
                if _is_rejection(exc):
                    _raise_write_rejected(exc)
                raise
            if protected:
                self._sync_protection(editor)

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
            if self.protected:
                self._vacuum_protection()

    def _vacuum_protection(self):
        if not Path(self.protection_path).exists():
            return
        for _ in range(40):
            try:
                with closing(self.connect_protection()) as pdb:
                    pdb.execute('VACUUM')
                    busy, _, _ = pdb.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
                    if not busy:
                        return
            except sqlite3.OperationalError as exc:
                if 'locked' not in str(exc) and 'busy' not in str(exc):
                    raise
            time.sleep(0.05)

    # -- protection --------------------------------------------------------

    def enable_protection(self):
        """Enable integrity protection on a fully reclaimed compact library.

        Existing objects and every object committed afterwards are covered.
        Protection state survives reopening; repeating the call is a no-op.
        A library whose current objects cannot all be authenticated raises
        ``ValueError`` and is left completely unprotected.  Any other layout
        state raises ``RuntimeError``.
        """
        with _locked_transition():
            with closing(self.connect()) as db:
                state = self._read_state(db)
                if self._read_protected(db):
                    return
                if state != 'reclaimed':
                    raise RuntimeError(
                        'protection can only be enabled after reclaim_compaction()')
                # First prove every existing object has a verifiable identity;
                # a failure here must not leave a half-enabled library behind.
                self._check_all_objects(db, COMPACT_TABLES)

            self._build_protection()
            with closing(self.connect()) as db:
                db.execute('BEGIN IMMEDIATE')
                try:
                    db.execute("INSERT OR REPLACE INTO cmeta(key, value) VALUES(?, '1')",
                               (PROTECT_FLAG_KEY,))
                    db.execute('COMMIT')
                except BaseException:
                    db.execute('ROLLBACK')
                    raise
            self.protected = True

    def fixture_body(self, digest, replacement=None):
        """Test-only access to the stored Deflate body of a compact object.

        With no replacement, returns the raw stored bytes.  With an equal
        length ``bytes`` argument the body is replaced in place (keys, links,
        roots and protection material stay untouched) and the previous bytes
        are returned.  Unknown digests raise ``KeyError``; non-compact
        libraries raise ``RuntimeError``.
        """
        with closing(self.connect()) as db:
            state = self._read_state(db)
            if state not in _COMPACT_STATES:
                raise RuntimeError('fixture_body requires a compact library')
            row = db.execute('SELECT payload FROM cobjects WHERE digest=?',
                             (digest,)).fetchone()
            if row is None:
                raise KeyError(digest)
            original = row[0]
            if replacement is None:
                return original
            if not isinstance(replacement, bytes) or len(replacement) != len(original):
                raise ValueError('replacement must be bytes of the same length')
            db.execute('BEGIN IMMEDIATE')
            try:
                db.execute('UPDATE cobjects SET payload=? WHERE digest=?',
                           (replacement, digest))
                db.execute('COMMIT')
            except BaseException:
                db.execute('ROLLBACK')
                raise
            return original

    def _check_all_objects(self, db, tables):
        """Authenticate every stored object; raise ``ValueError`` on first bad."""
        rows = db.execute(
            'SELECT digest, payload FROM %s ORDER BY digest' % tables['objects']).fetchall()
        link_rows = db.execute(
            'SELECT parent, child FROM %s ORDER BY parent, child' % tables['links']).fetchall()
        children = {}
        for parent, child in link_rows:
            children.setdefault(parent, []).append(child)
        known = {digest for digest, _ in rows}
        for digest, body in rows:
            payload = _strict_decode(body)
            kids = tuple(children.get(digest, ()))
            if any(kid not in known for kid in kids):
                raise ValueError('object %s references a missing child' % digest)
            if _object_digest(payload, kids) != digest:
                raise ValueError('object %s failed digest verification' % digest)

    def _build_protection(self):
        directory = Path(self.protection_path).parent
        if directory.exists():
            shutil.rmtree(directory)
        directory.mkdir(parents=True, exist_ok=False)
        with closing(self.connect()) as db:
            rows = db.execute('SELECT digest, payload FROM cobjects').fetchall()
        bodies = {digest: body for digest, body in rows}
        width = max((len(body) for body in bodies.values()), default=0)
        with closing(self.connect_protection()) as pdb:
            for statement in PROTECT_SCHEMA:
                pdb.execute(statement)
            pdb.execute('BEGIN IMMEDIATE')
            try:
                pdb.execute('DELETE FROM pobjects')
                pdb.execute('DELETE FROM pparity')
                pdb.execute('DELETE FROM ppending')
                pdb.executemany(
                    'INSERT INTO pobjects(digest, length, hash32) VALUES(?, ?, ?)',
                    ((digest, len(body), hashlib.sha256(body).digest())
                     for digest, body in bodies.items()))
                if width:
                    parity = _xor_blobs(list(bodies.values()), width)
                    pdb.execute('INSERT INTO pparity(id, value) VALUES(1, ?)', (parity,))
                pdb.execute('COMMIT')
            except BaseException:
                pdb.execute('ROLLBACK')
                raise
            pdb.execute('PRAGMA wal_checkpoint(TRUNCATE)')

    def _connect_protection_ready(self):
        pdb = self.connect_protection()
        for statement in PROTECT_SCHEMA:
            pdb.execute(statement)
        return pdb

    def _sync_protection(self, editor):
        """Mirror one committed main-database batch into the protection store.

        The parity invariant is maintained by folding, never by rebuilding:
        every new body is XORed in and every reclaimed body's captured
        pre-deletion bytes are XORed out, so the parity stays over the
        *original* bodies and a single damaged member remains recoverable as
        ``parity XOR (every other current body)``.
        """
        added = set(editor.protected_added)
        removed = list(editor.protected_removed)
        repairs = dict(editor.protected_repairs)
        if not added and not removed and not repairs:
            return
        with closing(self.connect()) as db:
            new_bodies = dict(db.execute(
                'SELECT digest, payload FROM cobjects WHERE digest IN (%s)'
                % ','.join('?' for _ in added), tuple(added))) if added else {}
        with closing(self._connect_protection_ready()) as pdb:
            pdb.execute('BEGIN IMMEDIATE')
            try:
                # Identity records: add new objects, drop reclaimed ones, and
                # update repaired objects.  Records of untouched objects
                # (including a damaged one) are preserved verbatim.
                for digest, _ in removed:
                    pdb.execute('DELETE FROM pobjects WHERE digest=?', (digest,))
                for digest in added:
                    body = new_bodies.get(digest)
                    if body is not None:
                        pdb.execute(
                            'INSERT OR REPLACE INTO pobjects(digest, length, hash32) '
                            'VALUES(?, ?, ?)',
                            (digest, len(body), hashlib.sha256(body).digest()))
                for digest, body in repairs.items():
                    pdb.execute(
                        'UPDATE pobjects SET length=?, hash32=? WHERE digest=?',
                        (len(body), hashlib.sha256(body).digest(), digest))

                # Fold the parity at its current width.  Widening for a new
                # wide object happens before its fold.  Shrink to the widest
                # surviving body only after the folds, by which point every
                # reclaimed wide body has cancelled its high bytes.
                target_width = pdb.execute(
                    'SELECT MAX(length) FROM pobjects').fetchone()[0]
                parity_row = pdb.execute('SELECT value FROM pparity WHERE id=1').fetchone()
                parity = parity_row[0] if parity_row is not None else b''
                for digest in added:
                    body = new_bodies.get(digest)
                    if body is not None:
                        if len(body) > len(parity):
                            parity = int.from_bytes(parity, 'little').to_bytes(
                                len(body), 'little')
                        parity = self._fold_parity(parity, body)
                for _digest, old_body in removed:
                    parity = self._fold_parity(parity, old_body)
                # Repairs need no net parity change: the parity already holds
                # the original contribution and the recovered body equals it.

                if target_width is None:
                    pdb.execute('DELETE FROM pparity')
                else:
                    value = int.from_bytes(parity, 'little')
                    if target_width < len(parity):
                        # The reclaimed wide bodies cancelled each other's
                        # high bytes; keep only the low bytes still in use.
                        value &= (1 << (8 * target_width)) - 1
                    parity = value.to_bytes(target_width, 'little')
                    pdb.execute('DELETE FROM pparity')
                    pdb.execute('INSERT INTO pparity(id, value) VALUES(1, ?)', (parity,))

                for digest in repairs:
                    pdb.execute('DELETE FROM ppending WHERE digest=?', (digest,))
                pdb.execute('COMMIT')
            except BaseException:
                pdb.execute('ROLLBACK')
                raise
            pdb.execute('PRAGMA wal_checkpoint(TRUNCATE)')

    @staticmethod
    def _fold_parity(parity, body):
        # XOR at the current parity width; a narrower body contributes only
        # low bytes, exactly as it did when the parity was first constructed.
        # An empty parity (first ever object) simply adopts the body.
        if not parity:
            return bytes(body)
        value = int.from_bytes(parity, 'little') ^ int.from_bytes(body, 'little')
        return value.to_bytes(len(parity), 'little')

    def _discard_pending(self, editor):
        if not editor.protected_repairs:
            return
        digests = [digest for digest, _ in editor.protected_repairs]
        with closing(self._connect_protection_ready()) as pdb:
            pdb.execute('BEGIN IMMEDIATE')
            try:
                pdb.execute('DELETE FROM ppending WHERE digest IN (%s)'
                           % ','.join('?' for _ in digests), digests)
                pdb.execute('COMMIT')
            except BaseException:
                pdb.execute('ROLLBACK')
                raise

    def _reconcile_protection(self):
        """Recover the manifest after a crash between the two databases."""
        path = Path(self.protection_path)
        if not path.exists():
            # The companion directory is missing while the main library claims
            # protection: rebuild it from the authoritative stored bodies.
            self._build_protection()
            return
        with closing(self.connect()) as db:
            current_rows = db.execute('SELECT digest, payload FROM cobjects').fetchall()
        current = {digest: body for digest, body in current_rows}
        with closing(self._connect_protection_ready()) as pdb:
            tracked = {row[0] for row in pdb.execute('SELECT digest FROM pobjects')}
            pending = dict(pdb.execute('SELECT digest, body FROM ppending'))
            missing = set(current) - tracked
            extra = tracked - set(current)
            if not missing and not extra and not pending:
                pdb.execute('PRAGMA wal_checkpoint(TRUNCATE)')
                return
            # Manifest tables commit in one atomic transaction, so a digest
            # absent from pobjects was never folded into the parity either.
            # Folding exactly the membership diff therefore cannot double
            # count, and records of already tracked (possibly damaged) objects
            # stay untouched and remain repairable.
            pdb.execute('BEGIN IMMEDIATE')
            try:
                row = pdb.execute('SELECT value FROM pparity WHERE id=1').fetchone()
                parity = row[0] if row is not None else b''
                for digest in missing:
                    body = current[digest]
                    pdb.execute(
                        'INSERT OR REPLACE INTO pobjects(digest, length, hash32) '
                        'VALUES(?, ?, ?)',
                        (digest, len(body), hashlib.sha256(body).digest()))
                    if len(body) > len(parity):
                        parity = int.from_bytes(parity, 'little').to_bytes(
                            len(body), 'little')
                    parity = self._fold_parity(parity, body)
                for digest in extra:
                    pdb.execute('DELETE FROM pobjects WHERE digest=?', (digest,))
                if missing:
                    target_width = max(len(parity), max(
                        (len(current[d]) for d in missing), default=0))
                    if len(parity) > target_width:
                        parity = (int.from_bytes(parity, 'little')
                                  & ((1 << (8 * target_width)) - 1)
                                  ).to_bytes(target_width, 'little')
                    pdb.execute('DELETE FROM pparity')
                    pdb.execute('INSERT INTO pparity(id, value) VALUES(1, ?)', (parity,))
                # A staged repair whose companion commit landed but whose outer
                # flow died: the main body already holds the recovered bytes.
                for digest in pending:
                    pdb.execute('DELETE FROM ppending WHERE digest=?', (digest,))
                pdb.execute('COMMIT')
            except BaseException:
                pdb.execute('ROLLBACK')
                raise
            pdb.execute('PRAGMA wal_checkpoint(TRUNCATE)')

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
    def __init__(self, db, compact=False, store=None, claims=False, drafts_path=None):
        self.db = db
        self.compact = compact
        self.t = COMPACT_TABLES if compact else BASE_TABLES
        # When ``store`` is set this batch runs against a protected library;
        # the editor journals what the post-commit manifest sync must mirror.
        self.store = store
        # Companion database containing durable drafts; publish_draft ATTACHes
        # it to this batch connection so draft completion commits atomically.
        self.drafts_path = drafts_path
        # When ``claims`` is set the library may hold unreleased build
        # reservations; ``sweep``/``sweep_step`` must honor their pins and
        # ``add`` must respect the surviving reserved slots.
        self.claims = claims
        self.protected_added = set()
        self.protected_removed = []
        self.protected_repairs = []
        self.protected_damaged = {}

    def add(self, payload, children=()):
        if not isinstance(payload, bytes) or len(payload) > MAX_PAYLOAD:
            raise ValueError('expected at most 64 KiB of bytes')
        children = _normalize_children(children)
        digest = hashlib.sha256(struct.pack('>I', len(payload)) + payload + b''.join(bytes.fromhex(key) for key in children)).hexdigest()
        objects = self.t['objects']
        links = self.t['links']
        if self.db.execute('SELECT 1 FROM %s WHERE digest=?' % objects, (digest,)).fetchone():
            return digest
        if self.db.execute('SELECT COUNT(*) FROM %s' % objects).fetchone()[0] + self._reserved_slots() >= LIMIT:
            raise ValueError('object budget exhausted')
        if any(not self.db.execute('SELECT 1 FROM %s WHERE digest=?' % objects, (key,)).fetchone()
               for key in children):
            raise KeyError('missing child object')
        self.db.execute('INSERT INTO %s VALUES(?,?)' % objects,
                        (digest, _encode(payload, self.compact)))
        self.db.executemany('INSERT INTO %s VALUES(?,?)' % links,
                            ((digest, key) for key in children))
        if self.store is not None:
            self.protected_added.add(digest)
        return digest

    def _reserved_slots(self):
        """Object slots held for unreleased build claims in this transaction."""
        if not self.claims:
            return 0
        return self.db.execute(
            'SELECT COUNT(*) FROM %s' % BUILD_CLAIMS).fetchone()[0]

    def finish_build(self, ticket, name, payload):
        """Commit one claimed build inside the ambient ``batch()`` transaction.

        The payload is stored with the claimed direct children using
        :meth:`add`'s object identity, then the resulting digest is published
        under ``name`` with :meth:`publish`'s rules.  Only a successful outer
        commit consumes the ticket and releases the reservation; a rollback
        (including one caused by feed admission) leaves both the old root and
        the claim intact so the same process can retry.  A ticket belonging to
        another process, or an already consumed/cancelled/unreleased-elsewhere
        ticket, raises ``KeyError``.
        """
        if not self.compact or GraphStore._read_state(self.db) != 'reclaimed':
            raise RuntimeError(
                'build reservations require a reclaimed compact library')
        if not self.claims or not isinstance(ticket, str):
            raise KeyError(ticket)
        row = self.db.execute(
            'SELECT children, owner_pid, owner_start FROM %s WHERE ticket=?'
            % BUILD_CLAIMS, (ticket,)).fetchone()
        if row is None:
            raise KeyError(ticket)
        pid, start = _current_identity()
        if (row[1], row[2]) != (pid, start):
            raise KeyError(ticket)
        children = tuple(row[0].split('\x00')) if row[0] else ()
        # Consume the reservation *inside* this transaction: an outer rollback
        # restores the claim row and its pins, while a commit drops them.  The
        # reservation also stops counting as a reserved slot for the root add
        # below, which is exactly the slot this claim was holding.
        self.db.execute('DELETE FROM %s WHERE ticket=?' % BUILD_CLAIM_CHILDREN,
                        (ticket,))
        self.db.execute('DELETE FROM %s WHERE ticket=?' % BUILD_CLAIMS, (ticket,))
        digest = self.add(payload, children)
        self.publish(name, digest)
        return digest

    def publish(self, name, digest):
        if not isinstance(name, str) or not 1 <= len(name) <= 64:
            raise ValueError('invalid build root name')
        if not self.db.execute('SELECT 1 FROM %s WHERE digest=?' % self.t['objects'],
                               (digest,)).fetchone():
            raise KeyError(digest)
        if self.store is not None:
            # The whole closure must authenticate before the root moves; the
            # ambient write transaction rolls back on failure, so the target
            # root keeps its previous value even for an indirect bad member.
            self._verify_publish_closure(digest)
        self.db.execute('REPLACE INTO %s VALUES(?,?)' % self.t['roots'], (name, digest))

    def publish_draft(self, draft_id, digest, name):
        """Install a draft's selected closure and publish it in this batch.

        Missing closure objects are copied from the durable draft store into
        the main compact graph using the ordinary :meth:`add` identity and
        budget rules.  Objects still present in the main graph are reused; no
        other object is reclaimed.  Capacity is checked against the current
        main object count plus unreleased build reservations.

        The draft row is deleted through an ATTACHed draft database inside
        the same ambient transaction.  Thus an outer commit publishes the
        build and ends the draft atomically; an exception or process exit
        before the outer commit rolls the main graph and draft completion
        back, leaving the draft fully usable for another retry.
        """
        if not self.compact or GraphStore._read_state(self.db) != 'reclaimed':
            raise RuntimeError(
                'draft publication requires a library after reclaim_compaction()')
        if not isinstance(name, str) or not 1 <= len(name) <= 64:
            raise ValueError('invalid build root name')
        if not isinstance(draft_id, str):
            raise KeyError(draft_id)
        if not isinstance(digest, str) or not re.fullmatch('[0-9a-f]{64}', digest):
            raise KeyError(digest)
        if not self.drafts_path or not Path(self.drafts_path).exists():
            raise KeyError(draft_id)

        attached = any(row[1] == 'draft_store'
                       for row in self.db.execute('PRAGMA database_list'))
        if not attached:
            self.db.execute('ATTACH DATABASE ? AS draft_store', (self.drafts_path,))

        draft_row = self.db.execute(
            'SELECT 1 FROM draft_store.drafts WHERE id=?', (draft_id,)).fetchone()
        if draft_row is None:
            raise KeyError(draft_id)
        if self.db.execute(
                'SELECT 1 FROM draft_store.draft_objects '
                'WHERE draft_id=? AND digest=?', (draft_id, digest)).fetchone() is None:
            raise KeyError(digest)

        closure_rows = self.db.execute(
            GraphStore._draft_closure_sql('draft_store.'),
            (digest, draft_id, draft_id)).fetchall()
        closure = {member: payload for member, payload in closure_rows}

        children_map = {member: set() for member in closure}
        for parent, child in self.db.execute(
                'SELECT parent, child FROM draft_store.draft_links WHERE draft_id=?',
                (draft_id,)):
            if parent in closure and child in closure:
                children_map.setdefault(parent, set()).add(child)

        objects_table = self.t['objects']
        missing = {
            member for member in closure
            if self.db.execute(
                'SELECT 1 FROM %s WHERE digest=?' % objects_table,
                (member,)).fetchone() is None
        }
        current_count = self.db.execute(
            'SELECT COUNT(*) FROM %s' % objects_table).fetchone()[0]
        reserved_slots = self._reserved_slots()
        available_slots = LIMIT - current_count - reserved_slots
        if len(missing) > available_slots:
            raise OverflowError(
                'draft publication of %s needs %d new object slot(s); '
                '%d main objects and %d reserved slot(s) leave %d available'
                % (digest[:12], len(missing), current_count, reserved_slots,
                   max(available_slots, 0)))

        # Insert dependencies before their parents.  The draft DAG is acyclic;
        # Kahn ordering also keeps the traversal safe for a 4,096-object chain.
        missing_set = set(missing)
        dependents = {member: [] for member in missing_set}
        remaining_dependencies = {}
        for member in missing_set:
            deps = [child for child in children_map.get(member, ())
                    if child in missing_set]
            remaining_dependencies[member] = len(deps)
            for child in deps:
                dependents[child].append(member)
        ready = [member for member, count in remaining_dependencies.items()
                 if count == 0]
        heapq.heapify(ready)
        insert_order = []
        while ready:
            member = heapq.heappop(ready)
            insert_order.append(member)
            for parent in dependents[member]:
                remaining_dependencies[parent] -= 1
                if remaining_dependencies[parent] == 0:
                    heapq.heappush(ready, parent)
        if len(insert_order) != len(missing_set):
            raise RuntimeError('draft dependency graph contains a cycle')

        for member in insert_order:
            kids = tuple(sorted(children_map.get(member, ())))
            produced = self.add(closure[member], kids)
            if produced != member:
                raise RuntimeError(
                    'draft object digest mismatch for %s' % member)

        # Ordinary publish validation, including protected-closure verification
        # and the root-name/digest identity rules.  The enclosing batch's feed
        # hook then applies the durable subscription/delivery rules at commit.
        self.publish(name, digest)

        # Complete the draft as part of the same outer transaction.  If the
        # caller's batch rolls back or the process dies before COMMIT, these
        # deletions are rolled back together with the installed main objects.
        self.db.execute(
            'DELETE FROM draft_store.draft_links WHERE draft_id=?', (draft_id,))
        self.db.execute(
            'DELETE FROM draft_store.draft_objects WHERE draft_id=?', (draft_id,))
        self.db.execute(
            'DELETE FROM draft_store.drafts WHERE id=?', (draft_id,))
        return digest

    def _verify_publish_closure(self, root_digest):
        objects = self.t['objects']
        links = self.t['links']
        rows = self.db.execute(_closure_sql(self.t), (root_digest,)).fetchall()
        bodies = {member: body for member, body in rows}
        children = {}
        for member in bodies:
            children[member] = tuple(row[0] for row in self.db.execute(
                'SELECT child FROM %s WHERE parent=? ORDER BY child' % links, (member,)))
        for member, body in bodies.items():
            payload = _strict_decode(body)
            if _object_digest(payload, children[member]) != member:
                raise ValueError(
                    'cannot publish %s: closure member %s failed verification'
                    % (root_digest, member))

    def remove_root(self, name):
        if self.db.execute('DELETE FROM %s WHERE name=?' % self.t['roots'], (name,)).rowcount != 1:
            raise KeyError(name)

    def _live_digests(self):
        return {row[0] for row in self.db.execute(
            _live_sql(self.t, claims=self.claims))}

    def _capture_removed(self, digests):
        """Remember pre-deletion Deflate bodies for the protection parity."""
        if self.store is None or not digests:
            return
        placeholders = ','.join('?' for _ in digests)
        for digest, body in self.db.execute(
                'SELECT digest, payload FROM %s WHERE digest IN (%s)'
                % (self.t['objects'], placeholders), tuple(digests)):
            self.protected_removed.append((digest, body))
            self.protected_added.discard(digest)

    def sweep(self):
        objects = self.t['objects']
        if self.store is not None:
            live = self._live_digests()
            doomed = [row[0] for row in self.db.execute(
                'SELECT digest FROM %s' % objects) if row[0] not in live]
            self._capture_removed(doomed)
        removed = self.db.execute(
            _reclaim_sql(self.t, claims=self.claims)).fetchall()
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
        self._capture_removed(chosen)
        placeholders = ','.join('?' for _ in chosen)
        removed = db.execute(
            'DELETE FROM %s WHERE digest IN (%s) RETURNING digest' % (objects, placeholders),
            chosen).fetchall()
        if self.compact:
            db.execute(
                'DELETE FROM %s WHERE parent IN (%s)' % (links, placeholders), chosen)
        return tuple(sorted(digest for (digest,) in removed))

    # -- protection --------------------------------------------------------

    def repair_object(self, digest):
        """Recover one locally damaged object inside the ambient batch.

        Only a single object may be damaged, its stored Deflate body must have
        kept its length and the equal-length replacement must span at most
        ``MAX_REPAIR_SPAN`` contiguous bytes.  Returns ``True`` after a repair,
        ``False`` when the object is already healthy.  Unknown digests raise
        ``KeyError``; anything that cannot be repaired safely raises
        ``ValueError`` and leaves the library untouched.  The repair commits or
        rolls back with the surrounding ``batch()``.
        """
        if self.store is None:
            raise RuntimeError('repair_object requires an enabled protection library')
        if not isinstance(digest, str) or not re.fullmatch('[0-9a-f]{64}', digest):
            raise KeyError(digest)
        row = self.db.execute(
            'SELECT payload FROM cobjects WHERE digest=?', (digest,)).fetchone()
        if row is None:
            raise KeyError(digest)
        damaged_body = row[0]

        with closing(self.store._connect_protection_ready()) as pdb:
            meta = pdb.execute(
                'SELECT length, hash32 FROM pobjects WHERE digest=?',
                (digest,)).fetchone()
            if meta is None:
                raise ValueError('protection material is missing for %s' % digest)
            expected_length, expected_hash = meta
            parity_row = pdb.execute('SELECT value FROM pparity WHERE id=1').fetchone()
            if parity_row is None:
                raise ValueError('protection parity is unavailable')
            parity = parity_row[0]

        healthy = (len(damaged_body) == expected_length
                   and hashlib.sha256(damaged_body).digest() == expected_hash)
        if healthy:
            # The requested object is sound; the contract only allows a repair
            # when it is the single damaged member of the whole library.
            self._assert_library_otherwise_healthy(except_digest=digest)
            return False

        # Reconstruct the original body as parity XOR of every other body.
        other_blobs = [body for (body,) in self.db.execute(
            'SELECT payload FROM cobjects WHERE digest != ?', (digest,))]
        if len(damaged_body) != expected_length:
            raise ValueError(
                'object %s changed length; an equal-length repair is impossible' % digest)
        if len(parity) < expected_length:
            raise ValueError('protection parity is too narrow to recover %s' % digest)
        recovered = int.from_bytes(parity, 'little')
        for body in other_blobs:
            recovered ^= int.from_bytes(body, 'little')
        recovered = recovered.to_bytes(len(parity), 'little')[:expected_length]

        # The damage model is one contiguous equal-length replacement of at
        # most MAX_REPAIR_SPAN bytes; check it before trusting the recovery.
        diffs = [i for i in range(expected_length)
                 if recovered[i] != damaged_body[i]]
        if (not diffs or len(diffs) > MAX_REPAIR_SPAN
                or diffs != list(range(diffs[0], diffs[-1] + 1))):
            raise ValueError(
                'damage to %s is outside the repairable contiguous %d-byte span'
                % (digest, MAX_REPAIR_SPAN))

        # The recovered bytes must match the recorded identity exactly.
        if hashlib.sha256(recovered).digest() != expected_hash \
                or len(recovered) != expected_length:
            raise ValueError('could not reconstruct a verifiable body for %s' % digest)

        # The reconstructed body must decode and reproduce the digest and the
        # direct child references already stored for the object.
        kids = tuple(kid[0] for kid in self.db.execute(
            'SELECT child FROM clinks WHERE parent=? ORDER BY child', (digest,)))
        payload = _strict_decode(recovered)
        if _object_digest(payload, kids) != digest:
            raise ValueError('recovered body for %s failed digest verification' % digest)
        self._assert_library_otherwise_healthy(except_digest=digest)

        self.db.execute('UPDATE cobjects SET payload=? WHERE digest=?',
                        (recovered, digest))
        with closing(self.store._connect_protection_ready()) as pdb:
            pdb.execute('BEGIN IMMEDIATE')
            try:
                pdb.execute('INSERT OR REPLACE INTO ppending(digest, body) VALUES(?, ?)',
                            (digest, recovered))
                pdb.execute('COMMIT')
            except BaseException:
                pdb.execute('ROLLBACK')
                raise
        self.protected_repairs.append((digest, recovered))
        self.protected_damaged[digest] = damaged_body
        return True

    def _assert_library_otherwise_healthy(self, except_digest):
        rows = self.db.execute('SELECT digest, payload FROM cobjects').fetchall()
        link_rows = self.db.execute('SELECT parent, child FROM clinks').fetchall()
        children = {}
        for parent, child in link_rows:
            children.setdefault(parent, []).append(child)
        for digest, body in rows:
            if digest == except_digest:
                continue
            try:
                payload = _strict_decode(body)
            except ValueError as exc:
                raise ValueError(
                    'more than one object is damaged (%s): %s' % (digest, exc))
            if _object_digest(payload, tuple(children.get(digest, ()))) != digest:
                raise ValueError('more than one object is damaged (%s)' % digest)
