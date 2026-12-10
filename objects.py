"""Content-addressed build graphs and transactional reachability collection."""

from contextlib import closing, contextmanager
import hashlib
import re
import sqlite3
import struct

LIMIT = 4096


class GraphStore:
    def __init__(self, path):
        self.path = path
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

    def connect(self):
        db = sqlite3.connect(self.path, timeout=5)
        db.execute('PRAGMA foreign_keys=ON')
        db.execute('PRAGMA synchronous=FULL')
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
            return dict(db.execute('''WITH RECURSIVE reachable(digest) AS (
                    SELECT ? UNION SELECT child FROM links JOIN reachable ON parent=reachable.digest
                ) SELECT objects.digest,payload FROM reachable JOIN objects USING(digest) ORDER BY objects.digest''', root))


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

    def sweep(self):
        removed = self.db.execute('''WITH RECURSIVE live(digest) AS (
                SELECT digest FROM roots UNION SELECT child FROM links JOIN live ON parent=live.digest
            ) DELETE FROM objects WHERE digest NOT IN (SELECT digest FROM live) RETURNING digest''').fetchall()
        return tuple(sorted(key for key, in removed))
