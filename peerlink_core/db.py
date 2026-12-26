"""Zero-bottleneck SQLite Bus with WAL, expand-only migrations, triggers,
SQL pushdown, edge_stats aggregation, and bounded SSE delta pub/sub."""
from __future__ import annotations

import contextlib
import json
import secrets
import sqlite3
import threading
import time
from datetime import datetime
from queue import Full, Queue

from . import bare_peer, now_iso
from .protocol import KINDS


class Bus:
    def __init__(self, db_path):
        self.db_path = str(db_path)
        self.lock = threading.Lock()
        self.cond = threading.Condition()
        self._subs_lock = threading.Lock()
        self._subscribers: dict[int, Queue] = {}
        self._sub_seq = 0
        # Configure WAL + synchronous=NORMAL once on init so per-connection
        # setup stays minimal and close-on-exit leaves zero open handles.
        c = sqlite3.connect(self.db_path, timeout=30)
        c.row_factory = sqlite3.Row
        try:
            c.execute("PRAGMA journal_mode=WAL")
            c.execute("PRAGMA synchronous=NORMAL")
            c.execute("PRAGMA busy_timeout=30000")
            c.executescript("""
            CREATE TABLE IF NOT EXISTS messages(
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              ts TEXT NOT NULL, sender TEXT NOT NULL, recipient TEXT NOT NULL,
              kind TEXT NOT NULL, body TEXT NOT NULL,
              reply_to INTEGER, status TEXT NOT NULL DEFAULT 'open',
              read INTEGER NOT NULL DEFAULT 0, meta TEXT NOT NULL DEFAULT '{}');
            CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS tasks(
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              message_id INTEGER NOT NULL UNIQUE,
              assigner TEXT NOT NULL, assignee TEXT NOT NULL,
              original_assignee TEXT NOT NULL,
              kind TEXT NOT NULL,
              state TEXT NOT NULL DEFAULT 'assigned',
              created_at REAL NOT NULL, updated_at REAL NOT NULL,
              ack_deadline_at REAL NOT NULL,
              ack_at REAL, claimed_at REAL, heartbeat_at REAL,
              lease_expires_at REAL, lease_token TEXT,
              completed_at REAL, result_message_id INTEGER,
              attempts INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS peers(
              name TEXT PRIMARY KEY, kind TEXT NOT NULL DEFAULT 'http',
              token_hash TEXT NOT NULL, enabled INTEGER NOT NULL DEFAULT 1,
              created TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS edge_stats(
              group_id INTEGER NOT NULL,
              sender TEXT NOT NULL,
              recipient TEXT NOT NULL,
              n INTEGER NOT NULL DEFAULT 0,
              last_msg_id INTEGER NOT NULL DEFAULT 0,
              PRIMARY KEY(group_id, sender, recipient));
            CREATE INDEX IF NOT EXISTS tasks_assignee_state
              ON tasks(assignee, state);
            CREATE INDEX IF NOT EXISTS messages_recipient_read
              ON messages(recipient, read, id);
            """)
            self._migrate_pl2(c)
            self._migrate_v030_expand(c)
            self._migrate_tasks(c)
            c.commit()
        finally:
            c.close()
        # Non-blocking chunked backfill outside the schema init lock so
        # concurrent blue/green peers are never stalled during cutover.
        self.backfill_normalized_peers()
        self.ensure_edge_stats_seeded()

    def _migrate_pl2(self, c):
        """PL2: messages.re/prio/protocol, tasks.prio (idempotent)."""
        cols = {r[1] for r in c.execute("PRAGMA table_info(messages)")}
        if "re" not in cols:
            c.execute("ALTER TABLE messages ADD COLUMN re INTEGER")
        if "prio" not in cols:
            c.execute("ALTER TABLE messages ADD COLUMN prio INTEGER"
                      " NOT NULL DEFAULT 2")
        if "protocol" not in cols:
            c.execute("ALTER TABLE messages ADD COLUMN protocol TEXT")
        if "group_id" not in cols:
            c.execute("ALTER TABLE messages ADD COLUMN group_id INTEGER")
        if "link_id" not in cols:
            c.execute("ALTER TABLE messages ADD COLUMN link_id INTEGER")
        tcols = {r[1] for r in c.execute("PRAGMA table_info(tasks)")}
        if "prio" not in tcols:
            c.execute("ALTER TABLE tasks ADD COLUMN prio INTEGER"
                      " NOT NULL DEFAULT 2")

    def _migrate_v030_expand(self, c):
        """v0.3.0 expand-only schema + triggers + covering indexes.

        Safe while v0.2.6 blue/green slot is running concurrently: every new
        column is nullable or has a safe DEFAULT, and triggers populate
        recipient_peer / sender_peer / edge_stats even on old-slot INSERTs.
        """
        mcols = {r[1] for r in c.execute("PRAGMA table_info(messages)")}
        for col, ddl in (
            ("recipient_peer", "TEXT"),
            ("sender_peer", "TEXT"),
            ("workflow_run_id", "INTEGER"),
            ("sender_node", "TEXT"),
            ("recipient_node", "TEXT"),
            ("edge_key", "TEXT"),
            ("artifact_id", "INTEGER"),
        ):
            if col not in mcols:
                c.execute(f"ALTER TABLE messages ADD COLUMN {col} {ddl}")

        tcols = {r[1] for r in c.execute("PRAGMA table_info(tasks)")}
        for col, ddl in (
            ("workflow_run_id", "INTEGER"),
            ("node_key", "TEXT"),
            ("group_id", "INTEGER DEFAULT 1"),
        ):
            if col not in tcols:
                c.execute(f"ALTER TABLE tasks ADD COLUMN {col} {ddl}")

        c.executescript("""
        CREATE INDEX IF NOT EXISTS idx_msg_recip_peer_read_id
          ON messages(recipient_peer, read, id);
        CREATE INDEX IF NOT EXISTS idx_msg_recip_peer_id
          ON messages(recipient_peer, id);
        CREATE INDEX IF NOT EXISTS idx_msg_group_id
          ON messages(group_id, id);
        CREATE INDEX IF NOT EXISTS idx_msg_link_id
          ON messages(link_id, id);
        CREATE INDEX IF NOT EXISTS idx_msg_reply_to
          ON messages(reply_to, id);
        CREATE INDEX IF NOT EXISTS idx_msg_wf_run_id
          ON messages(workflow_run_id, id);
        CREATE INDEX IF NOT EXISTS idx_tasks_assignee_lower_state
          ON tasks(LOWER(assignee), state, prio, created_at);
        CREATE INDEX IF NOT EXISTS idx_tasks_state_prio
          ON tasks(state, prio, created_at);
        CREATE INDEX IF NOT EXISTS idx_tasks_wf_run_id
          ON tasks(workflow_run_id, state);

        CREATE TRIGGER IF NOT EXISTS trg_messages_norm_ins
        AFTER INSERT ON messages
        WHEN NEW.recipient_peer IS NULL OR NEW.sender_peer IS NULL
        BEGIN
          UPDATE messages
          SET recipient_peer = LOWER(CASE WHEN instr(NEW.recipient, '@') > 0
                                     THEN substr(NEW.recipient, 1, instr(NEW.recipient, '@') - 1)
                                     ELSE NEW.recipient END),
              sender_peer = LOWER(CASE WHEN instr(NEW.sender, '@') > 0
                                  THEN substr(NEW.sender, 1, instr(NEW.sender, '@') - 1)
                                  ELSE NEW.sender END)
          WHERE id = NEW.id;
        END;

        CREATE TRIGGER IF NOT EXISTS trg_messages_norm_upd
        AFTER UPDATE OF sender, recipient ON messages
        BEGIN
          UPDATE messages
          SET recipient_peer = LOWER(CASE WHEN instr(NEW.recipient, '@') > 0
                                     THEN substr(NEW.recipient, 1, instr(NEW.recipient, '@') - 1)
                                     ELSE NEW.recipient END),
              sender_peer = LOWER(CASE WHEN instr(NEW.sender, '@') > 0
                                  THEN substr(NEW.sender, 1, instr(NEW.sender, '@') - 1)
                                  ELSE NEW.sender END)
          WHERE id = NEW.id;
        END;

        CREATE TRIGGER IF NOT EXISTS trg_messages_edge_stats_ins
        AFTER INSERT ON messages
        BEGIN
          INSERT INTO edge_stats(group_id, sender, recipient, n, last_msg_id)
          VALUES(COALESCE(NEW.group_id, 1), NEW.sender, NEW.recipient, 1, NEW.id)
          ON CONFLICT(group_id, sender, recipient) DO UPDATE SET
            n = n + 1,
            last_msg_id = MAX(last_msg_id, excluded.last_msg_id);
        END;
        """)

    def backfill_normalized_peers(self, chunk_size=2000):
        """Chunked non-blocking backfill for recipient_peer / sender_peer."""
        total = 0
        while True:
            with self.lock, self._conn() as c:
                rows = c.execute(
                    "SELECT id, sender, recipient FROM messages"
                    " WHERE recipient_peer IS NULL OR sender_peer IS NULL"
                    " LIMIT ?", (int(chunk_size),)).fetchall()
                if not rows:
                    break
                c.executemany(
                    "UPDATE messages SET recipient_peer=?, sender_peer=? WHERE id=?",
                    [(bare_peer(r["recipient"]).lower(),
                      bare_peer(r["sender"]).lower(),
                      r["id"]) for r in rows])
                total += len(rows)
        return total

    def ensure_edge_stats_seeded(self):
        """Populate edge_stats once if migrating from pre-v0.3.0 DB."""
        if self.kv_get("edge_stats_seeded") == "1":
            return
        self.rebuild_edge_stats()

    def rebuild_edge_stats(self):
        """Atomically rebuild edge_stats from messages (run once on migration
        or after group address normalization)."""
        with self.lock, self._conn() as c:
            c.execute("DELETE FROM edge_stats")
            c.execute(
                "INSERT INTO edge_stats(group_id, sender, recipient, n, last_msg_id)"
                " SELECT COALESCE(group_id, 1), sender, recipient, COUNT(*), MAX(id)"
                " FROM messages GROUP BY COALESCE(group_id, 1), sender, recipient")
            c.execute("INSERT INTO kv(k,v) VALUES('edge_stats_seeded','1')"
                      " ON CONFLICT(k) DO UPDATE SET v='1'")

    @contextlib.contextmanager
    def _conn(self):
        """Always closes sqlite3.Connection on exit (prevents RSS/fd leaks)."""
        c = sqlite3.connect(self.db_path, timeout=30)
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA busy_timeout=30000")
        c.execute("PRAGMA cache_size=-512")
        c.execute("PRAGMA temp_store=MEMORY")
        try:
            yield c
            c.commit()
        except BaseException:
            c.rollback()
            raise
        finally:
            c.close()

    # ---------------------------------------------------------- event pub/sub
    def subscribe(self, maxsize=256) -> tuple[int, Queue]:
        q: Queue = Queue(maxsize=maxsize)
        with self._subs_lock:
            self._sub_seq += 1
            sid = self._sub_seq
            self._subscribers[sid] = q
        return sid, q

    def unsubscribe(self, sid: int) -> None:
        with self._subs_lock:
            self._subscribers.pop(sid, None)

    def publish_event(self, event_type: str, data: dict,
                      group_id: int | None = None) -> None:
        ev = {"type": event_type, "group_id": group_id, "data": data,
              "ts": now_iso()}
        with self._subs_lock:
            subs = list(self._subscribers.values())
        for q in subs:
            try:
                q.put_nowait(ev)
            except Full:
                # Drop oldest unread event to avoid blocking writers
                try:
                    q.get_nowait()
                except Exception:
                    pass
                try:
                    q.put_nowait(ev)
                except Full:
                    pass

    # ---------------------------------------------------------- messages
    def post(self, sender, recipient, kind, body, reply_to=None, status="open",
             meta=None, group_id=1, link_id=None, re=None, prio=2,
             protocol=None, workflow_run_id=None, sender_node=None,
             recipient_node=None, edge_key=None, artifact_id=None):
        if kind not in KINDS:
            raise ValueError(f"unknown kind {kind}")
        if re is None:
            re = reply_to
        ts = now_iso()
        rpeer = bare_peer(recipient).lower()
        speer = bare_peer(sender).lower()
        with self.lock, self._conn() as c:
            cur = c.execute(
                "INSERT INTO messages(ts,sender,recipient,kind,body,reply_to,status,meta,"
                "group_id,link_id,re,prio,protocol,recipient_peer,sender_peer,"
                "workflow_run_id,sender_node,recipient_node,edge_key,artifact_id)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (ts, sender, recipient, kind, body, reply_to, status,
                 json.dumps(meta or {}, ensure_ascii=False), group_id, link_id,
                 re, prio, protocol, rpeer, speer,
                 workflow_run_id, sender_node, recipient_node, edge_key, artifact_id))
            mid = cur.lastrowid
        with self.cond:
            self.cond.notify_all()
        self.publish_event("message", {
            "id": mid, "ts": ts, "sender": sender, "recipient": recipient,
            "kind": kind, "reply_to": reply_to, "re": re, "prio": prio,
            "protocol": protocol, "status": status, "group_id": group_id,
            "link_id": link_id, "workflow_run_id": workflow_run_id,
            "sender_node": sender_node, "recipient_node": recipient_node,
            "edge_key": edge_key, "artifact_id": artifact_id,
        }, group_id=group_id)
        return mid

    def wait_for(self, peer, after=None, timeout=25):
        """Wait for messages strictly after `after` (SQL index pushdown).

        If after is None or <= 0, starts from current max_message_id() so
        idle polling never deserializes historical read messages.
        """
        if after is None or int(after) <= 0:
            after = self.max_message_id()
        after = int(after)
        deadline = time.time() + float(timeout)
        while True:
            msgs = self.inbox(peer, limit=200, after_id=after)
            if msgs or time.time() >= deadline:
                return msgs
            with self.cond:
                self.cond.wait(min(2.0, max(0.05, deadline - time.time())))

    def max_message_id(self, conn=None):
        if conn is not None:
            r = conn.execute("SELECT MAX(id) AS m FROM messages").fetchone()
            return r["m"] or 0
        with self._conn() as c:
            r = c.execute("SELECT MAX(id) AS m FROM messages").fetchone()
            return r["m"] or 0

    def get(self, mid, conn=None):
        if conn is not None:
            r = conn.execute("SELECT * FROM messages WHERE id=?", (mid,)).fetchone()
            return dict(r) if r else None
        with self._conn() as c:
            r = c.execute("SELECT * FROM messages WHERE id=?", (mid,)).fetchone()
            return dict(r) if r else None

    @staticmethod
    def _recipient_match(peer):
        """Backward-compatible helper using indexed recipient_peer column."""
        return ("recipient_peer=LOWER(?)", (bare_peer(peer),))

    def inbox(self, peer, unread_only=False, limit=50, after_id=None,
              before_id=None):
        p = bare_peer(peer).lower()
        q = "SELECT * FROM messages WHERE recipient_peer=?"
        params = [p]
        if unread_only:
            q += " AND read=0"
        if after_id is not None:
            q += " AND id>?"
            params.append(int(after_id))
            q += " ORDER BY id ASC LIMIT ?"
            params.append(int(limit))
            with self._conn() as c:
                return [dict(r) for r in c.execute(q, tuple(params))]
        if before_id is not None:
            q += " AND id<?"
            params.append(int(before_id))
        q += " ORDER BY id DESC LIMIT ?"
        params.append(int(limit))
        with self._conn() as c:
            return [dict(r) for r in c.execute(q, tuple(params))][::-1]

    def unread_stats(self, peer, conn=None):
        p = bare_peer(peer).lower()
        sql = ("SELECT COUNT(*) AS n, MAX(id) AS latest FROM messages"
               " WHERE recipient_peer=? AND read=0")
        if conn is not None:
            r = conn.execute(sql, (p,)).fetchone()
            return {"count": r["n"] or 0, "latest_id": r["latest"] or 0}
        with self._conn() as c:
            r = c.execute(sql, (p,)).fetchone()
            return {"count": r["n"] or 0, "latest_id": r["latest"] or 0}

    def all_unread_stats(self, conn=None) -> dict[str, dict]:
        """Single GROUP BY query for all peers' unread counts."""
        sql = ("SELECT recipient_peer AS p, COUNT(*) AS n, MAX(id) AS latest"
               " FROM messages WHERE read=0 AND recipient_peer IS NOT NULL"
               " GROUP BY recipient_peer")
        if conn is not None:
            rows = conn.execute(sql).fetchall()
        else:
            with self._conn() as c:
                rows = c.execute(sql).fetchall()
        return {r["p"]: {"count": r["n"], "latest_id": r["latest"] or 0}
                for r in rows}

    def recent(self, limit=50):
        with self._conn() as c:
            rows = [dict(r) for r in
                    c.execute("SELECT * FROM messages ORDER BY id DESC LIMIT ?",
                              (int(limit),))]
            return rows[::-1]

    def replies_to(self, mid):
        with self._conn() as c:
            return [dict(r) for r in c.execute(
                "SELECT * FROM messages WHERE reply_to=? ORDER BY id", (mid,))]

    def pending_for_pickle(self, conn=None):
        sql = ("SELECT * FROM messages WHERE recipient_peer='pickle'"
               " AND status='queued' ORDER BY id")
        if conn is not None:
            return [dict(r) for r in conn.execute(sql)]
        with self._conn() as c:
            return [dict(r) for r in c.execute(sql)]

    def set_status(self, mid, status):
        with self.lock, self._conn() as c:
            c.execute("UPDATE messages SET status=? WHERE id=?", (status, mid))

    def mark_read(self, mid):
        with self.lock, self._conn() as c:
            c.execute("UPDATE messages SET read=1 WHERE id=?", (mid,))

    # ---------------------------------------------------------- kv
    def kv_get(self, k, default=None, conn=None):
        if conn is not None:
            r = conn.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
            return r["v"] if r else default
        with self._conn() as c:
            r = c.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
            return r["v"] if r else default

    def kv_all(self, conn=None) -> dict[str, str]:
        if conn is not None:
            return {r["k"]: r["v"] for r in conn.execute("SELECT k, v FROM kv")}
        with self._conn() as c:
            return {r["k"]: r["v"] for r in c.execute("SELECT k, v FROM kv")}

    def kv_set(self, k, v):
        with self.lock, self._conn() as c:
            c.execute("INSERT INTO kv(k,v) VALUES(?,?)"
                      " ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, str(v)))

    # ---------------------------------------------------------- task queue
    ACK_TTL = {"qwen": 1800}
    DEFAULT_ACK_TTL = 900

    @classmethod
    def _ack_ttl(cls, peer):
        return cls.ACK_TTL.get(bare_peer(peer), cls.DEFAULT_ACK_TTL)

    @staticmethod
    def _epoch(iso, fallback):
        try:
            return datetime.fromisoformat(iso).timestamp()
        except (TypeError, ValueError):
            return fallback

    def _migrate_tasks(self, c):
        """Adopt legacy open ask/task messages into tasks table."""
        now = time.time()
        rows = c.execute(
            "SELECT m.* FROM messages m LEFT JOIN tasks t ON t.message_id=m.id"
            " WHERE t.id IS NULL AND m.kind IN ('task','ask')").fetchall()
        for m in rows:
            replies = c.execute(
                "SELECT kind FROM messages WHERE reply_to=?", (m["id"],)).fetchall()
            kinds = {r["kind"] for r in replies}
            created = self._epoch(m["ts"], now)
            if "result" in kinds or m["status"] in ("cancelled", "failed"):
                state = "done" if "result" in kinds else m["status"]
            elif m["status"] in ("open", "queued", "sent"):
                state = "assigned" if now - created <= 86400 else "expired"
            elif "ack" in kinds:
                state = "assigned" if now - created <= 86400 else "expired"
                if state == "assigned":
                    c.execute("UPDATE messages SET status='open' WHERE id=?",
                              (m["id"],))
            else:
                state = "done"
            assignee = bare_peer(m["recipient"])
            gid = m["group_id"] if "group_id" in m.keys() and m["group_id"] else 1
            c.execute(
                "INSERT OR IGNORE INTO tasks(message_id,assigner,assignee,"
                "original_assignee,kind,state,created_at,updated_at,"
                "ack_deadline_at,completed_at,group_id) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (m["id"], m["sender"], assignee, assignee, m["kind"], state,
                 created, now, created + self._ack_ttl(assignee),
                 now if state == "done" else None, gid))

    @staticmethod
    def _public_task(row, now=None):
        if row is None:
            return None
        now = time.time() if now is None else now
        t = dict(row)
        t.pop("lease_token", None)
        t["age_seconds"] = max(0, int(now - t["created_at"]))
        t["stale"] = bool(
            (t["state"] == "assigned" and now > t["ack_deadline_at"]) or
            (t["state"] == "working" and t["lease_expires_at"]
             and now > t["lease_expires_at"]))
        t["open"] = t["state"] in ("assigned", "working")
        return t

    def create_task(self, message_id, assigner, assignee, kind, prio=2,
                    group_id=1, workflow_run_id=None, node_key=None):
        now = time.time()
        assignee = bare_peer(assignee)
        with self.lock, self._conn() as c:
            cur = c.execute(
                "INSERT OR IGNORE INTO tasks(message_id,assigner,assignee,"
                "original_assignee,kind,state,created_at,updated_at,"
                "ack_deadline_at,prio,group_id,workflow_run_id,node_key)"
                " VALUES(?,?,?,?,?,'assigned',?,?,?,?,?,?,?)",
                (message_id, assigner, assignee, assignee, kind, now, now,
                 now + self._ack_ttl(assignee), prio, group_id,
                 workflow_run_id, node_key))
            tid = cur.lastrowid
        self.publish_event("task", {
            "id": tid, "message_id": message_id, "assignee": assignee,
            "state": "assigned", "workflow_run_id": workflow_run_id,
            "node_key": node_key,
        }, group_id=group_id)
        return tid

    def handoff_task(self, message_id, peer, new_assignee, prio=None, force=False):
        now = time.time()
        new_assignee = bare_peer(new_assignee)
        with self.lock, self._conn() as c:
            t = self._task_row(c, message_id)
            if not t:
                raise KeyError("task not found")
            if t["state"] in ("done", "cancelled"):
                raise ValueError(f"task already {t['state']}")
            if not force and peer not in (t["assigner"], t["assignee"], "muse"):
                raise PermissionError("only assigner/assignee can handoff")
            c.execute(
                "UPDATE tasks SET assignee=?, state='assigned', ack_at=NULL,"
                " claimed_at=NULL, heartbeat_at=NULL, lease_expires_at=NULL,"
                " lease_token=NULL, ack_deadline_at=?, attempts=attempts+1,"
                " prio=?, updated_at=? WHERE id=?",
                (new_assignee, now + self._ack_ttl(new_assignee),
                 t["prio"] if prio is None else prio, now, t["id"]))
            c.execute("UPDATE messages SET status='open' WHERE id=?",
                      (t["message_id"],))
            r = c.execute("SELECT * FROM tasks WHERE id=?", (t["id"],)).fetchone()
            out = self._public_task(r, now)
        self.publish_event("task", out, group_id=out.get("group_id") or 1)
        return out

    def task_for_message(self, message_id, conn=None):
        if conn is not None:
            r = conn.execute("SELECT * FROM tasks WHERE message_id=?",
                             (message_id,)).fetchone()
            return self._public_task(r)
        with self._conn() as c:
            r = c.execute("SELECT * FROM tasks WHERE message_id=?",
                          (message_id,)).fetchone()
            return self._public_task(r)

    def _task_row(self, c, ref):
        r = c.execute("SELECT * FROM tasks WHERE message_id=?", (ref,)).fetchone()
        return r or c.execute("SELECT * FROM tasks WHERE id=?", (ref,)).fetchone()

    def claim_task(self, peer, ref, lease_seconds=None):
        now = time.time()
        ttl = max(60, min(int(lease_seconds or self._ack_ttl(peer)), 86400))
        with self.lock, self._conn() as c:
            c.execute("BEGIN IMMEDIATE")
            t = self._task_row(c, ref)
            if not t:
                raise KeyError("task not found")
            if t["state"] in ("done", "cancelled"):
                raise ValueError(f"task already {t['state']}")
            stale = ((t["state"] == "assigned" and now > t["ack_deadline_at"]) or
                     (t["state"] == "working" and t["lease_expires_at"]
                      and now > t["lease_expires_at"]) or
                     t["state"] == "expired")
            if peer.lower() != t["assignee"].lower() and not stale:
                raise PermissionError(
                    f"task #{t['message_id']} is assigned to {t['assignee']}"
                    " and its lease has not expired")
            token = secrets.token_hex(16)
            c.execute(
                "UPDATE tasks SET assignee=?, state='working', ack_at=?,"
                " claimed_at=?, heartbeat_at=?, lease_expires_at=?,"
                " lease_token=?, updated_at=?, attempts=attempts+1 WHERE id=?",
                (peer, t["ack_at"] or now, now, now, now + ttl, token, now,
                 t["id"]))
            row = c.execute("SELECT * FROM tasks WHERE id=?", (t["id"],)).fetchone()
            out = self._public_task(row, now)
            out["lease_token"] = token
        self.publish_event("task", {k: v for k, v in out.items() if k != "lease_token"},
                           group_id=out.get("group_id") or 1)
        return out

    def heartbeat_task(self, peer, ref, lease_seconds=None, lease_token=None):
        now = time.time()
        ttl = max(60, min(int(lease_seconds or self._ack_ttl(peer)), 86400))
        with self.lock, self._conn() as c:
            c.execute("BEGIN IMMEDIATE")
            t = self._task_row(c, ref)
            if not t:
                raise KeyError("task not found")
            if t["state"] in ("done", "cancelled"):
                raise ValueError(f"task already {t['state']}")
            if peer.lower() != t["assignee"].lower():
                raise PermissionError("only the assignee can heartbeat")
            if lease_token and t["lease_token"] and lease_token != t["lease_token"]:
                raise PermissionError("lease token mismatch")
            token = t["lease_token"] or secrets.token_hex(16)
            c.execute(
                "UPDATE tasks SET state='working', ack_at=?, claimed_at=?,"
                " heartbeat_at=?, lease_expires_at=?, lease_token=?,"
                " updated_at=? WHERE id=?",
                (t["ack_at"] or now, t["claimed_at"] or now, now, now + ttl,
                 token, now, t["id"]))
            row = c.execute("SELECT * FROM tasks WHERE id=?", (t["id"],)).fetchone()
            out = self._public_task(row, now)
            out["lease_token"] = token
        return out

    def ack_task(self, message_id, peer):
        t = self.task_for_message(message_id)
        if not t or t["state"] in ("done", "cancelled"):
            return t
        try:
            return self.claim_task(peer, message_id)
        except PermissionError:
            return t

    def complete_task(self, message_id, peer, result_message_id):
        now = time.time()
        with self.lock, self._conn() as c:
            c.execute(
                "UPDATE tasks SET state='done', completed_at=?,"
                " result_message_id=?, heartbeat_at=?, updated_at=?"
                " WHERE message_id=? AND state NOT IN ('done','cancelled')",
                (now, result_message_id, now, now, message_id))
            r = c.execute("SELECT * FROM tasks WHERE message_id=?",
                          (message_id,)).fetchone()
            out = self._public_task(r, now)
        if out:
            self.publish_event("task", out, group_id=out.get("group_id") or 1)
        return out

    def cancel_task(self, ref, peer, force=False):
        now = time.time()
        with self.lock, self._conn() as c:
            t = self._task_row(c, ref)
            if not t:
                raise KeyError("task not found")
            if not force and peer not in (t["assigner"], t["assignee"], "muse"):
                raise PermissionError("only assigner/assignee can cancel")
            c.execute("UPDATE tasks SET state='cancelled', updated_at=?"
                      " WHERE id=?", (now, t["id"]))
            c.execute("UPDATE messages SET status='cancelled' WHERE id=?",
                      (t["message_id"],))
            r = c.execute("SELECT * FROM tasks WHERE id=?", (t["id"],)).fetchone()
            out = self._public_task(r, now)
        self.publish_event("task", out, group_id=out.get("group_id") or 1)
        return out

    def list_tasks(self, assignee=None, open_only=True, limit=100,
                   group_id=None, workflow_run_id=None):
        q = "SELECT * FROM tasks"
        cond, args = [], []
        if assignee:
            cond.append("LOWER(assignee)=LOWER(?)")
            args.append(bare_peer(assignee))
        if open_only:
            cond.append("state IN ('assigned','working')")
        if group_id is not None:
            cond.append("COALESCE(group_id,1)=?")
            args.append(int(group_id))
        if workflow_run_id is not None:
            cond.append("workflow_run_id=?")
            args.append(int(workflow_run_id))
        if cond:
            q += " WHERE " + " AND ".join(cond)
        q += " ORDER BY prio, created_at LIMIT ?"
        args.append(int(limit))
        now = time.time()
        with self._conn() as c:
            return [self._public_task(r, now) for r in c.execute(q, args)]

    def open_task_count(self, peer: str, conn=None) -> int:
        sql = ("SELECT COUNT(*) AS n FROM tasks"
               " WHERE LOWER(assignee)=LOWER(?) AND state IN ('assigned','working')")
        if conn is not None:
            return conn.execute(sql, (bare_peer(peer),)).fetchone()["n"]
        with self._conn() as c:
            return c.execute(sql, (bare_peer(peer),)).fetchone()["n"]

    def task_stats(self, peers, conn=None):
        """Batched open task stats in 1 single SQL query."""
        now = time.time()
        sql = ("SELECT * FROM tasks WHERE state IN ('assigned','working')"
               " ORDER BY prio, created_at")
        if conn is not None:
            all_open = [self._public_task(r, now) for r in conn.execute(sql)]
        else:
            with self._conn() as c:
                all_open = [self._public_task(r, now) for r in c.execute(sql)]
        by_peer: dict[str, list[dict]] = {}
        for t in all_open:
            by_peer.setdefault(t["assignee"].lower(), []).append(t)
        out = {}
        for peer in peers:
            rows = by_peer.get(peer.lower(), [])
            out[peer] = {
                "open_count": len(rows),
                "assigned_count": sum(t["state"] == "assigned" for t in rows),
                "working_count": sum(t["state"] == "working" for t in rows),
                "stale_count": sum(t["stale"] for t in rows),
                "oldest_open_age_seconds": rows[0]["age_seconds"] if rows else None,
                "oldest_message_id": rows[0]["message_id"] if rows else None,
                "tasks": [{"id": t["id"], "message_id": t["message_id"],
                           "kind": t["kind"], "state": t["state"],
                           "prio": t.get("prio", 2),
                           "age_seconds": t["age_seconds"],
                           "stale": t["stale"],
                           "workflow_run_id": t.get("workflow_run_id"),
                           "node_key": t.get("node_key"),
                           "ack_deadline_at": t["ack_deadline_at"],
                           "lease_expires_at": t["lease_expires_at"],
                           "heartbeat_at": t["heartbeat_at"]}
                          for t in rows],
            }
        return out
