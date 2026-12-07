"""Persistence layer: abstract Repo interface with SQLite and Postgres adapters.

State snapshots, append-only audit log, and processed event ids are written in one
transaction per mutation. Optimistic locking on `junctions.version` raises
ConcurrencyError on concurrent modification.
"""
import abc
import json
import sqlite3
import time


class ConcurrencyError(Exception):
    pass


class DuplicateError(Exception):
    pass


class Repo(abc.ABC):
    """Abstract persistence interface. JunctionRuntime depends on this, not a concrete driver."""

    @abc.abstractmethod
    def list_junctions(self):
        ...

    @abc.abstractmethod
    def insert_junction(self, jid, name, state_json, now):
        ...

    @abc.abstractmethod
    def event_seen(self, jid, eid):
        ...

    @abc.abstractmethod
    def get_version(self, jid):
        ...

    @abc.abstractmethod
    def save_state(self, jid, state_json, expected_version, audit, event_ids=()):
        ...

    @abc.abstractmethod
    def history(self, jid, types=None, direction=None, mode=None, since=None, until=None, limit=200, offset=0):
        ...

    @abc.abstractmethod
    def close(self):
        ...


# ---------------------------------------------------------------------------
# SQLite adapter
# ---------------------------------------------------------------------------

_SCHEMA = """
CREATE TABLE IF NOT EXISTS junctions (
  id TEXT PRIMARY KEY, name TEXT NOT NULL, state TEXT NOT NULL,
  version INTEGER NOT NULL DEFAULT 1, updated_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS audit_log (
  id INTEGER PRIMARY KEY AUTOINCREMENT, junction_id TEXT NOT NULL, ts REAL NOT NULL,
  type TEXT NOT NULL, direction TEXT, mode TEXT, payload TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS ix_audit_j ON audit_log(junction_id, id);
CREATE TABLE IF NOT EXISTS processed_events (
  junction_id TEXT NOT NULL, event_id TEXT NOT NULL, PRIMARY KEY (junction_id, event_id));
CREATE TRIGGER IF NOT EXISTS audit_no_update BEFORE UPDATE ON audit_log
  BEGIN SELECT RAISE(ABORT, 'audit_log is append-only'); END;
CREATE TRIGGER IF NOT EXISTS audit_no_delete BEFORE DELETE ON audit_log
  BEGIN SELECT RAISE(ABORT, 'audit_log is append-only'); END;
"""


class SqliteRepo(Repo):
    def __init__(self, path):
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")
        self.conn.executescript(_SCHEMA)

    def close(self):
        self.conn.close()

    def list_junctions(self):
        return [dict(r) for r in self.conn.execute("SELECT id, name, state, version FROM junctions ORDER BY id")]

    def insert_junction(self, jid, name, state_json, now):
        try:
            with self.conn:
                self.conn.execute("INSERT INTO junctions(id,name,state,version,updated_at) VALUES(?,?,?,1,?)",
                                  (jid, name, state_json, now))
        except sqlite3.IntegrityError as e:
            raise DuplicateError(str(e))

    def event_seen(self, jid, eid):
        return self.conn.execute("SELECT 1 FROM processed_events WHERE junction_id=? AND event_id=?",
                                 (jid, eid)).fetchone() is not None

    def get_version(self, jid):
        row = self.conn.execute("SELECT version FROM junctions WHERE id=?", (jid,)).fetchone()
        return row["version"] if row else None

    def save_state(self, jid, state_json, expected_version, audit, event_ids=()):
        """State, audit rows and processed ids are written in ONE transaction (optimistic lock on version)."""
        with self.conn:
            cur = self.conn.execute(
                "UPDATE junctions SET state=?, version=version+1, updated_at=? WHERE id=? AND version=?",
                (state_json, time.time(), jid, expected_version))
            if cur.rowcount != 1:
                raise ConcurrencyError(f"junction {jid} was modified concurrently")
            self.conn.executemany(
                "INSERT INTO audit_log(junction_id,ts,type,direction,mode,payload) VALUES(?,?,?,?,?,?)",
                [(jid, a["ts"], a["type"], a["direction"], a["mode"], json.dumps(a["payload"])) for a in audit])
            self.conn.executemany("INSERT OR IGNORE INTO processed_events(junction_id,event_id) VALUES(?,?)",
                                  [(jid, e) for e in event_ids])
        return expected_version + 1

    def history(self, jid, types=None, direction=None, mode=None, since=None, until=None, limit=200, offset=0):
        sql, args = "SELECT * FROM audit_log WHERE junction_id=?", [jid]
        if types:
            sql += f" AND type IN ({','.join('?' * len(types))})"
            args += types
        if direction:
            sql += " AND direction=?"
            args.append(direction)
        if mode:
            sql += " AND mode=?"
            args.append(mode)
        if since is not None:
            sql += " AND ts>=?"
            args.append(since)
        if until is not None:
            sql += " AND ts<=?"
            args.append(until)
        sql += " ORDER BY id DESC LIMIT ? OFFSET ?"
        args += [max(1, min(limit, 1000)), max(0, offset)]
        return [{"id": r["id"], "ts": r["ts"], "type": r["type"], "direction": r["direction"],
                 "mode": r["mode"], "payload": json.loads(r["payload"])} for r in self.conn.execute(sql, args)]


# ---------------------------------------------------------------------------
# Postgres adapter (requires psycopg2-binary: pip install psycopg2-binary)
# ---------------------------------------------------------------------------

class PostgresRepo(Repo):
    """PostgreSQL adapter with the same interface as SqliteRepo.

    Expected env: POSTGRES_DSN (e.g. "host=localhost dbname=factory user=app password=app").
    Schema must be created beforehand (see docs/REQUIREMENTS_TRACE.md or the _SCHEMA DDL above).
    """

    def __init__(self, dsn):
        import psycopg2
        from psycopg2.extras import RealDictCursor
        self._psycopg2 = psycopg2
        self._RealDictCursor = RealDictCursor
        self.conn = psycopg2.connect(dsn)
        self.conn.autocommit = False

    def close(self):
        self.conn.close()

    def list_junctions(self):
        with self.conn.cursor(cursor_factory=self._RealDictCursor) as cur:
            cur.execute("SELECT id, name, state, version FROM junctions ORDER BY id")
            return [dict(r) for r in cur.fetchall()]

    def insert_junction(self, jid, name, state_json, now):
        try:
            with self.conn:
                with self.conn.cursor() as cur:
                    cur.execute("INSERT INTO junctions(id,name,state,version,updated_at) VALUES(%s,%s,%s,1,%s)",
                                (jid, name, state_json, now))
        except self._psycopg2.errors.UniqueViolation as e:
            raise DuplicateError(str(e))

    def event_seen(self, jid, eid):
        with self.conn.cursor() as cur:
            cur.execute("SELECT 1 FROM processed_events WHERE junction_id=%s AND event_id=%s", (jid, eid))
            return cur.fetchone() is not None

    def get_version(self, jid):
        with self.conn.cursor() as cur:
            cur.execute("SELECT version FROM junctions WHERE id=%s", (jid,))
            row = cur.fetchone()
            return row[0] if row else None

    def save_state(self, jid, state_json, expected_version, audit, event_ids=()):
        with self.conn:
            with self.conn.cursor() as cur:
                cur.execute(
                    "UPDATE junctions SET state=%s, version=version+1, updated_at=%s WHERE id=%s AND version=%s",
                    (state_json, time.time(), jid, expected_version))
                if cur.rowcount != 1:
                    raise ConcurrencyError(f"junction {jid} was modified concurrently")
                for a in audit:
                    cur.execute(
                        "INSERT INTO audit_log(junction_id,ts,type,direction,mode,payload) VALUES(%s,%s,%s,%s,%s,%s)",
                        (jid, a["ts"], a["type"], a["direction"], a["mode"], json.dumps(a["payload"])))
                for e in event_ids:
                    cur.execute(
                        "INSERT INTO processed_events(junction_id,event_id) VALUES(%s,%s) ON CONFLICT DO NOTHING",
                        (jid, e))
        return expected_version + 1

    def history(self, jid, types=None, direction=None, mode=None, since=None, until=None, limit=200, offset=0):
        sql = "SELECT * FROM audit_log WHERE junction_id=%s"
        args = [jid]
        if types:
            placeholders = ",".join(["%s"] * len(types))
            sql += f" AND type IN ({placeholders})"
            args += types
        if direction:
            sql += " AND direction=%s"
            args.append(direction)
        if mode:
            sql += " AND mode=%s"
            args.append(mode)
        if since is not None:
            sql += " AND ts>=%s"
            args.append(since)
        if until is not None:
            sql += " AND ts<=%s"
            args.append(until)
        sql += " ORDER BY id DESC LIMIT %s OFFSET %s"
        args += [max(1, min(limit, 1000)), max(0, offset)]
        with self.conn.cursor(cursor_factory=self._RealDictCursor) as cur:
            cur.execute(sql, args)
            rows = cur.fetchall()
        return [{"id": r["id"], "ts": float(r["ts"]), "type": r["type"], "direction": r["direction"],
                 "mode": r["mode"], "payload": r["payload"] if isinstance(r["payload"], dict) else json.loads(r["payload"])} for r in rows]
