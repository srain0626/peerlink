"""Multi-user Platform: Auth, Recovery Keys, Admin Reset, Rate Limiter,
Sessions, Groups (Delete/Export/Transfer), Members, Invites, Agents, Links."""
from __future__ import annotations

import hashlib as _hl
import json
import re
import secrets
import sqlite3
import threading
import time
from collections import deque

from . import DEFAULT_PEERS, bare_peer, log, now_iso


class RateLimitError(Exception):
    """Raised when an auth endpoint exceeds sliding-window limits (HTTP 429)."""


def _pw_hash(password, salt=None):
    salt = salt or secrets.token_hex(16)
    digest = _hl.pbkdf2_hmac("sha256", password.encode(),
                              bytes.fromhex(salt), 200_000).hex()
    return f"{salt}${digest}"


def _pw_check(password, stored):
    try:
        salt, _ = stored.split("$", 1)
    except ValueError:
        return False
    return secrets.compare_digest(_pw_hash(password, salt), stored)


class _SlidingWindowLimiter:
    def __init__(self, max_events=12, window_sec=300):
        self.max_events = max_events
        self.window_sec = window_sec
        self._lock = threading.Lock()
        self._buckets: dict[str, deque[float]] = {}

    def _prune(self, dq: deque[float], now: float) -> None:
        cutoff = now - self.window_sec
        while dq and dq[0] < cutoff:
            dq.popleft()

    def check(self, key: str) -> None:
        now = time.time()
        with self._lock:
            dq = self._buckets.get(key)
            if not dq:
                return
            self._prune(dq, now)
            if len(dq) >= self.max_events:
                raise RateLimitError("요청이 너무 많아요. 잠시 후 다시 시도해줘.")

    def record(self, key: str) -> None:
        now = time.time()
        with self._lock:
            dq = self._buckets.setdefault(key, deque())
            self._prune(dq, now)
            dq.append(now)

    def clear(self, key: str) -> None:
        with self._lock:
            self._buckets.pop(key, None)


class Platform:
    def __init__(self, bus, tokens):
        self.bus = bus
        self._login_limiter = _SlidingWindowLimiter(max_events=12, window_sec=300)
        with bus.lock, bus._conn() as c:
            c.executescript("""
            CREATE TABLE IF NOT EXISTS users(
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              username TEXT UNIQUE NOT NULL, name TEXT NOT NULL,
              pw_hash TEXT NOT NULL, created TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS sessions(
              token_hash TEXT PRIMARY KEY, user_id INTEGER NOT NULL,
              expires REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS groups(
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              name TEXT NOT NULL, owner_id INTEGER,
              topology TEXT NOT NULL DEFAULT 'mesh',
              lead_agent_id INTEGER,
              visibility TEXT NOT NULL DEFAULT 'private',
              created TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS memberships(
              group_id INTEGER NOT NULL, user_id INTEGER NOT NULL,
              role TEXT NOT NULL DEFAULT 'member',
              PRIMARY KEY(group_id, user_id));
            CREATE TABLE IF NOT EXISTS agents(
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              group_id INTEGER NOT NULL, owner_id INTEGER,
              name TEXT NOT NULL, kind TEXT NOT NULL DEFAULT 'external',
              token_hash TEXT NOT NULL, created TEXT NOT NULL,
              UNIQUE(group_id, name));
            CREATE TABLE IF NOT EXISTS invites(
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              group_id INTEGER NOT NULL, code_hash TEXT NOT NULL,
              role TEXT NOT NULL DEFAULT 'member',
              expires REAL NOT NULL, used_by INTEGER);
            CREATE TABLE IF NOT EXISTS group_links(
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              group_a INTEGER NOT NULL, group_b INTEGER NOT NULL,
              state TEXT NOT NULL DEFAULT 'pending',
              requested_by INTEGER, created TEXT NOT NULL,
              UNIQUE(group_a, group_b));
            CREATE TABLE IF NOT EXISTS password_resets(
              code_hash TEXT PRIMARY KEY, user_id INTEGER NOT NULL,
              expires REAL NOT NULL, attempts INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS recovery_keys(
              user_id INTEGER PRIMARY KEY, key_hash TEXT NOT NULL,
              created TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0);
            """)
            self._migrate_expand(c)
            c.execute("UPDATE messages SET group_id=1 WHERE group_id IS NULL")
            row = c.execute("SELECT id FROM groups WHERE id=1").fetchone()
            if not row:
                c.execute("INSERT INTO groups(id,name,topology,visibility,created)"
                          " VALUES(1,'peerlink','mesh','private',?)", (now_iso(),))
            for token, peer in tokens.items():
                c.execute(
                    "INSERT OR IGNORE INTO agents(group_id,name,kind,token_hash,created)"
                    " VALUES(1,?, 'peer', ?, ?)",
                    (peer, _hl.sha256(token.encode()).hexdigest(), now_iso()))

    def _migrate_expand(self, c):
        """Expand-only v0.3.0 columns (100% safe with concurrent v0.2.6)."""
        gcols = {r["name"] for r in c.execute("PRAGMA table_info(groups)")}
        if "description" not in gcols:
            c.execute("ALTER TABLE groups ADD COLUMN description TEXT DEFAULT ''")
        if "active_workflow_id" not in gcols:
            c.execute("ALTER TABLE groups ADD COLUMN active_workflow_id INTEGER")

        acols = {r["name"] for r in c.execute("PRAGMA table_info(agents)")}
        if "enabled" not in acols:
            c.execute("ALTER TABLE agents ADD COLUMN enabled INTEGER DEFAULT 1")
        if "role_hint" not in acols:
            c.execute("ALTER TABLE agents ADD COLUMN role_hint TEXT DEFAULT ''")

        icols = {r["name"] for r in c.execute("PRAGMA table_info(invites)")}
        if "max_uses" not in icols:
            c.execute("ALTER TABLE invites ADD COLUMN max_uses INTEGER DEFAULT 1")
        if "uses" not in icols:
            c.execute("ALTER TABLE invites ADD COLUMN uses INTEGER DEFAULT 0")
        if "revoked" not in icols:
            c.execute("ALTER TABLE invites ADD COLUMN revoked INTEGER DEFAULT 0")
        if "created" not in icols:
            c.execute("ALTER TABLE invites ADD COLUMN created TEXT")
        if "label" not in icols:
            c.execute("ALTER TABLE invites ADD COLUMN label TEXT DEFAULT ''")

        scols = {r["name"] for r in c.execute("PRAGMA table_info(sessions)")}
        if "created" not in scols:
            c.execute("ALTER TABLE sessions ADD COLUMN created TEXT")
        if "user_agent" not in scols:
            c.execute("ALTER TABLE sessions ADD COLUMN user_agent TEXT DEFAULT ''")
        if "last_seen" not in scols:
            c.execute("ALTER TABLE sessions ADD COLUMN last_seen TEXT")

    # ---------------------------------------------------------- auth
    def _gen_recovery_key(self) -> tuple[str, str]:
        alphabet = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"
        raw = "".join(secrets.choice(alphabet) for _ in range(16))
        formatted = "-".join(raw[i:i + 4] for i in range(0, 16, 4))
        return formatted, _hl.sha256(raw.encode()).hexdigest()

    def register_with_recovery(self, username, password, name=None) -> tuple[int, str]:
        if not re.fullmatch(r"[A-Za-z0-9_.-]{3,32}", username or ""):
            raise ValueError("아이디는 영문/숫자/._- 3~32자")
        if len(password or "") < 8:
            raise ValueError("비밀번호는 8자 이상")
        recovery_key, key_hash = self._gen_recovery_key()
        with self.bus.lock, self.bus._conn() as c:
            if c.execute("SELECT id FROM users WHERE username=?",
                         (username,)).fetchone():
                raise ValueError("이미 있는 아이디")
            cur = c.execute(
                "INSERT INTO users(username,name,pw_hash,created) VALUES(?,?,?,?)",
                (username, (name or username)[:64], _pw_hash(password), now_iso()))
            uid = cur.lastrowid
            c.execute("INSERT OR REPLACE INTO recovery_keys(user_id,key_hash,created,attempts)"
                      " VALUES(?,?,?,0)", (uid, key_hash, now_iso()))
            # First registered user owns default group #1
            g = c.execute("SELECT owner_id FROM groups WHERE id=1").fetchone()
            if g and g["owner_id"] is None:
                c.execute("UPDATE groups SET owner_id=? WHERE id=1", (uid,))
                c.execute("INSERT OR IGNORE INTO memberships VALUES(1,?,'owner')",
                          (uid,))
                c.execute("UPDATE agents SET owner_id=? WHERE group_id=1", (uid,))
        return uid, recovery_key

    def register(self, username, password, name=None):
        uid, _ = self.register_with_recovery(username, password, name)
        return uid

    def regenerate_recovery_key(self, user_id: int) -> str:
        recovery_key, key_hash = self._gen_recovery_key()
        with self.bus.lock, self.bus._conn() as c:
            c.execute("INSERT OR REPLACE INTO recovery_keys(user_id,key_hash,created,attempts)"
                      " VALUES(?,?,?,0)", (user_id, key_hash, now_iso()))
        return recovery_key

    def login(self, username, password, ip="local", user_agent=""):
        key = f"login:{ip}:{(username or '').lower()}"
        self._login_limiter.check(key)
        with self.bus._conn() as c:
            u = c.execute("SELECT * FROM users WHERE username=?",
                          (username,)).fetchone()
        if not u or not _pw_check(password or "", u["pw_hash"]):
            self._login_limiter.record(key)
            return None
        self._login_limiter.clear(key)
        token = secrets.token_urlsafe(32)
        ts = now_iso()
        with self.bus.lock, self.bus._conn() as c:
            c.execute(
                "INSERT INTO sessions(token_hash,user_id,expires,created,user_agent,last_seen)"
                " VALUES(?,?,?,?,?,?)",
                (_hl.sha256(token.encode()).hexdigest(), u["id"],
                 time.time() + 30 * 86400, ts, (user_agent or "")[:120], ts))
        return token

    def user_for_session(self, token):
        if not token:
            return None
        h = _hl.sha256(token.encode()).hexdigest()
        with self.bus._conn() as c:
            r = c.execute(
                "SELECT u.* FROM sessions s JOIN users u ON u.id=s.user_id"
                " WHERE s.token_hash=? AND s.expires>=?",
                (h, time.time())).fetchone()
            return dict(r) if r else None

    def is_system_admin(self, user) -> bool:
        return bool(user and self.role(1, user["id"]) == "owner")

    def update_profile(self, user_id: int, name: str):
        clean = (name or "").strip()[:64]
        if not clean:
            raise ValueError("표시 이름을 입력해줘")
        with self.bus.lock, self.bus._conn() as c:
            c.execute("UPDATE users SET name=? WHERE id=?", (clean, user_id))
            r = c.execute("SELECT id, username, name, created FROM users WHERE id=?",
                          (user_id,)).fetchone()
            return dict(r)

    def list_sessions(self, user_id: int, current_token: str | None = None):
        cur_hash = _hl.sha256(current_token.encode()).hexdigest() if current_token else None
        now = time.time()
        with self.bus._conn() as c:
            rows = c.execute(
                "SELECT token_hash, expires, created, user_agent, last_seen"
                " FROM sessions WHERE user_id=? AND expires>=? ORDER BY expires DESC",
                (user_id, now)).fetchall()
        return [{
            "id": r["token_hash"][:12],
            "current": r["token_hash"] == cur_hash,
            "expires": r["expires"],
            "created": r["created"],
            "user_agent": r["user_agent"] or "",
            "last_seen": r["last_seen"],
        } for r in rows]

    def revoke_session(self, user_id: int, token_prefix: str) -> bool:
        if not token_prefix or len(token_prefix) < 8:
            raise ValueError("잘못된 세션 ID")
        with self.bus.lock, self.bus._conn() as c:
            cur = c.execute(
                "DELETE FROM sessions WHERE user_id=? AND token_hash LIKE ?",
                (user_id, token_prefix + "%"))
            return cur.rowcount > 0

    def logout(self, token):
        with self.bus.lock, self.bus._conn() as c:
            c.execute("DELETE FROM sessions WHERE token_hash=?",
                      (_hl.sha256((token or "").encode()).hexdigest(),))

    def change_password(self, user_id, current, new, keep_token=None):
        if len(new or "") < 8:
            raise ValueError("비밀번호는 8자 이상")
        with self.bus.lock, self.bus._conn() as c:
            u = c.execute("SELECT * FROM users WHERE id=?",
                          (user_id,)).fetchone()
            if not u or not _pw_check(current or "", u["pw_hash"]):
                raise PermissionError("현재 비밀번호가 틀렸어")
            c.execute("UPDATE users SET pw_hash=? WHERE id=?",
                      (_pw_hash(new), user_id))
            c.execute("DELETE FROM password_resets WHERE user_id=?",
                      (user_id,))
            if keep_token:
                c.execute("DELETE FROM sessions WHERE user_id=?"
                          " AND token_hash<>?",
                          (user_id,
                           _hl.sha256(keep_token.encode()).hexdigest()))
            else:
                c.execute("DELETE FROM sessions WHERE user_id=?", (user_id,))

    def create_password_reset(self, username, ttl=1800):
        alphabet = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"
        raw = "".join(secrets.choice(alphabet) for _ in range(12))
        code = "-".join(raw[i:i + 4] for i in range(0, 12, 4))
        with self.bus.lock, self.bus._conn() as c:
            u = c.execute("SELECT id FROM users WHERE username=?",
                          (username or "",)).fetchone()
            if not u:
                raise ValueError("없는 아이디")
            c.execute("DELETE FROM password_resets WHERE user_id=?",
                      (u["id"],))
            c.execute("INSERT INTO password_resets VALUES(?,?,?,0)",
                      (_hl.sha256(raw.encode()).hexdigest(), u["id"],
                       time.time() + ttl))
        return code, ttl

    def admin_list_users(self, actor):
        if not self.is_system_admin(actor):
            raise PermissionError("시스템 관리자(기본 그룹 소유자)만 가능")
        with self.bus._conn() as c:
            return [dict(r) for r in c.execute(
                "SELECT u.id, u.username, u.name, u.created,"
                " (SELECT COUNT(*) FROM memberships m WHERE m.user_id=u.id) AS group_count,"
                " (SELECT COUNT(*) FROM sessions s WHERE s.user_id=u.id AND s.expires>=?) AS session_count,"
                " (SELECT 1 FROM recovery_keys rk WHERE rk.user_id=u.id) AS has_recovery_key"
                " FROM users u ORDER BY u.id", (time.time(),))]

    def admin_create_password_reset(self, actor, username, ttl=1800):
        if not self.is_system_admin(actor):
            raise PermissionError("시스템 관리자(기본 그룹 소유자)만 가능")
        return self.create_password_reset(username, ttl=ttl)

    def reset_password(self, username, code, new):
        """Reset password using EITHER a 12-char admin code OR a 16-char
        self-service recovery key. Invalidates all active sessions."""
        if len(new or "") < 8:
            raise ValueError("비밀번호는 8자 이상")
        raw = re.sub(r"[^A-Za-z0-9]", "", code or "").upper()
        digest = _hl.sha256(raw.encode()).hexdigest()
        ok = False
        with self.bus.lock, self.bus._conn() as c:
            u = c.execute("SELECT id FROM users WHERE username=?",
                          (username or "",)).fetchone()
            if u:
                uid = u["id"]
                # 1) Check admin 1-time reset code
                r = c.execute("SELECT * FROM password_resets WHERE user_id=?",
                              (uid,)).fetchone()
                if r and r["expires"] < time.time():
                    c.execute("DELETE FROM password_resets WHERE user_id=?",
                              (uid,))
                    r = None
                if r:
                    if secrets.compare_digest(digest, r["code_hash"]):
                        ok = True
                    else:
                        if r["attempts"] + 1 >= 5:
                            c.execute("DELETE FROM password_resets WHERE user_id=?",
                                      (uid,))
                        else:
                            c.execute("UPDATE password_resets SET attempts=attempts+1"
                                      " WHERE user_id=?", (uid,))
                # 2) If not matched by reset code, check self-service recovery key
                if not ok and len(raw) >= 14:
                    rk = c.execute("SELECT * FROM recovery_keys WHERE user_id=?",
                                   (uid,)).fetchone()
                    if rk:
                        if secrets.compare_digest(digest, rk["key_hash"]):
                            c.execute("DELETE FROM recovery_keys WHERE user_id=?",
                                      (uid,))
                            ok = True
                        else:
                            if rk["attempts"] + 1 >= 5:
                                c.execute("DELETE FROM recovery_keys WHERE user_id=?",
                                          (uid,))
                            else:
                                c.execute("UPDATE recovery_keys SET attempts=attempts+1"
                                          " WHERE user_id=?", (uid,))
                if ok:
                    c.execute("UPDATE users SET pw_hash=? WHERE id=?",
                              (_pw_hash(new), uid))
                    c.execute("DELETE FROM password_resets WHERE user_id=?",
                              (uid,))
                    c.execute("DELETE FROM sessions WHERE user_id=?", (uid,))
        if not ok:
            raise ValueError("아이디/재설정 코드가 틀렸거나 만료됐어")

    # ---------------------------------------------------------- groups
    def role(self, group_id, user_id):
        with self.bus._conn() as c:
            r = c.execute("SELECT role FROM memberships"
                          " WHERE group_id=? AND user_id=?",
                          (group_id, user_id)).fetchone()
            return r["role"] if r else None

    def group(self, group_id):
        with self.bus._conn() as c:
            r = c.execute("SELECT * FROM groups WHERE id=?",
                          (group_id,)).fetchone()
            return dict(r) if r else None

    def can_view(self, group, user):
        if not group:
            return False
        if group["visibility"] == "public":
            return True
        if not user:
            return False
        if self.role(group["id"], user["id"]):
            return True
        if group["visibility"] == "members":
            with self.bus._conn() as c:
                r = c.execute(
                    "SELECT 1 FROM group_links l JOIN memberships m"
                    " ON m.user_id=? AND (m.group_id=l.group_a OR m.group_id=l.group_b)"
                    " WHERE l.state='open' AND (l.group_a=? OR l.group_b=?)",
                    (user["id"], group["id"], group["id"])).fetchone()
                return bool(r)
        return False

    def list_groups(self, user):
        with self.bus._conn() as c:
            rows = [dict(r) for r in c.execute(
                "SELECT g.*, m.role AS my_role,"
                " (SELECT COUNT(*) FROM agents a WHERE a.group_id=g.id) AS agent_count,"
                " (SELECT COUNT(*) FROM memberships mb WHERE mb.group_id=g.id) AS member_count"
                " FROM groups g"
                " LEFT JOIN memberships m ON m.group_id=g.id AND m.user_id=?"
                " ORDER BY g.id", (user["id"] if user else -1,))]
        return [g for g in rows if g["my_role"] or self.can_view(g, user)]

    def create_group(self, user, name, topology="mesh", visibility="private",
                     description=""):
        clean_name = (name or "").strip()[:64] or "새 그룹"
        if topology not in ("mesh", "lead", "workflow"):
            raise ValueError("topology는 mesh|lead|workflow")
        if visibility not in ("private", "members", "public"):
            raise ValueError("visibility는 private|members|public")
        with self.bus.lock, self.bus._conn() as c:
            cur = c.execute(
                "INSERT INTO groups(name,owner_id,topology,visibility,description,created)"
                " VALUES(?,?,?,?,?,?)",
                (clean_name, user["id"], topology, visibility,
                 (description or "")[:300], now_iso()))
            gid = cur.lastrowid
            c.execute("INSERT INTO memberships VALUES(?,?,'owner')",
                      (gid, user["id"]))
        g = self.group(gid)
        self.bus.publish_event("group", {"action": "created", "group": g}, group_id=gid)
        return g

    def update_group(self, user, group_id, patch):
        if self.role(group_id, user["id"]) not in ("owner", "admin"):
            raise PermissionError("그룹 관리자만 변경 가능")
        allowed = {}
        if "name" in patch:
            nm = str(patch["name"] or "").strip()[:64]
            if not nm:
                raise ValueError("그룹 이름은 비워둘 수 없음")
            allowed["name"] = nm
        if "description" in patch:
            allowed["description"] = str(patch["description"] or "")[:300]
        if "topology" in patch:
            if patch["topology"] not in ("mesh", "lead", "workflow"):
                raise ValueError("topology는 mesh|lead|workflow")
            allowed["topology"] = patch["topology"]
        if "visibility" in patch:
            if patch["visibility"] not in ("private", "members", "public"):
                raise ValueError("visibility는 private|members|public")
            allowed["visibility"] = patch["visibility"]
        if "lead_agent_id" in patch:
            allowed["lead_agent_id"] = patch["lead_agent_id"]
        if "active_workflow_id" in patch:
            allowed["active_workflow_id"] = patch["active_workflow_id"]
        if allowed:
            sets = ", ".join(f"{k}=?" for k in allowed)
            with self.bus.lock, self.bus._conn() as c:
                c.execute(f"UPDATE groups SET {sets} WHERE id=?",
                          (*allowed.values(), group_id))
        g = self.group(group_id)
        self.bus.publish_event("group", {"action": "updated", "group": g}, group_id=group_id)
        return g

    def transfer_ownership(self, user, group_id: int, target_user_id: int):
        if self.role(group_id, user["id"]) != "owner":
            raise PermissionError("소유자만 소유권을 이전할 수 있어")
        if target_user_id == user["id"]:
            raise ValueError("이미 소유자야")
        with self.bus.lock, self.bus._conn() as c:
            mem = c.execute("SELECT role FROM memberships WHERE group_id=? AND user_id=?",
                            (group_id, target_user_id)).fetchone()
            if not mem:
                raise ValueError("그룹 멤버에게만 소유권을 이전할 수 있어")
            c.execute("UPDATE groups SET owner_id=? WHERE id=?", (target_user_id, group_id))
            c.execute("UPDATE memberships SET role='owner' WHERE group_id=? AND user_id=?",
                      (group_id, target_user_id))
            c.execute("UPDATE memberships SET role='admin' WHERE group_id=? AND user_id=?",
                      (group_id, user["id"]))
        g = self.group(group_id)
        self.bus.publish_event("group", {"action": "ownership_transferred", "group": g},
                               group_id=group_id)
        return g

    def delete_group(self, user, group_id: int, confirm_name: str | None = None):
        if int(group_id) == 1:
            raise ValueError("기본 그룹(#1)은 삭제할 수 없음")
        if self.role(group_id, user["id"]) != "owner":
            raise PermissionError("그룹 소유자만 그룹을 삭제할 수 있어")
        group = self.group(group_id)
        if not group:
            raise ValueError("없는 그룹")
        if confirm_name is not None and confirm_name.strip() != group["name"]:
            raise ValueError("확인용 그룹 이름이 일치하지 않아")
        with self.bus.lock, self.bus._conn() as c:
            # Capture agent names for orphan OAuth cleanup
            agent_names = [r["name"] for r in c.execute(
                "SELECT name FROM agents WHERE group_id=?", (group_id,))]
            # Clean workflow tables if initialized
            tables = {r[0] for r in c.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            if "workflows" in tables:
                wf_ids = [r["id"] for r in c.execute(
                    "SELECT id FROM workflows WHERE group_id=?", (group_id,))]
                run_ids = []
                if "workflow_runs" in tables:
                    run_ids = [r["id"] for r in c.execute(
                        "SELECT id FROM workflow_runs WHERE group_id=?", (group_id,))]
                for rid in run_ids:
                    for tbl in ("workflow_node_runs", "workflow_ready_queue",
                                "workflow_artifacts", "workflow_audit_log"):
                        if tbl in tables:
                            c.execute(f"DELETE FROM {tbl} WHERE run_id=?", (rid,))
                    c.execute("DELETE FROM workflow_runs WHERE id=?", (rid,))
                for wid in wf_ids:
                    for tbl in ("workflow_nodes", "workflow_edges",
                                "workflow_audit_log"):
                        if tbl in tables:
                            c.execute(f"DELETE FROM {tbl} WHERE workflow_id=?", (wid,))
                    c.execute("DELETE FROM workflows WHERE id=?", (wid,))
            c.execute("DELETE FROM invites WHERE group_id=?", (group_id,))
            c.execute("DELETE FROM group_links WHERE group_a=? OR group_b=?",
                      (group_id, group_id))
            c.execute("DELETE FROM memberships WHERE group_id=?", (group_id,))
            c.execute("DELETE FROM agents WHERE group_id=?", (group_id,))
            # Delete orphaned OAuth tokens / pairing codes for removed agents
            for name in agent_names:
                still = c.execute(
                    "SELECT (SELECT COUNT(*) FROM agents WHERE name=?) +"
                    " (SELECT COUNT(*) FROM peers WHERE name=?) AS n",
                    (name, name)).fetchone()["n"]
                if not still:
                    for tbl in ("oauth_tokens", "pairing_codes"):
                        if tbl in tables:
                            c.execute(f"DELETE FROM {tbl} WHERE peer=?", (name,))
            c.execute("DELETE FROM tasks WHERE COALESCE(group_id,1)=?", (group_id,))
            c.execute("DELETE FROM edge_stats WHERE group_id=?", (group_id,))
            c.execute("DELETE FROM messages WHERE group_id=?", (group_id,))
            c.execute("DELETE FROM groups WHERE id=?", (group_id,))
        self.bus.publish_event("group", {"action": "deleted", "group_id": group_id},
                               group_id=group_id)
        return {"id": group_id, "name": group["name"], "deleted": True}

    def export_group(self, user, group_id: int) -> dict:
        group = self.group(group_id)
        if not group:
            raise ValueError("없는 그룹")
        if self.role(group_id, user["id"]) not in ("owner", "admin"):
            raise PermissionError("그룹 관리자만 내보내기 가능")
        with self.bus._conn() as c:
            tables = {r[0] for r in c.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            workflows = []
            if "workflows" in tables:
                for wf in c.execute("SELECT * FROM workflows WHERE group_id=? ORDER BY id",
                                    (group_id,)):
                    wfd = dict(wf)
                    wfd["nodes"] = [dict(r) for r in c.execute(
                        "SELECT * FROM workflow_nodes WHERE workflow_id=?", (wf["id"],))]
                    wfd["edges"] = [dict(r) for r in c.execute(
                        "SELECT * FROM workflow_edges WHERE workflow_id=?", (wf["id"],))]
                    wfd["runs"] = [dict(r) for r in c.execute(
                        "SELECT * FROM workflow_runs WHERE workflow_id=? ORDER BY id", (wf["id"],))]
                    wfd["artifacts"] = [dict(r) for r in c.execute(
                        "SELECT * FROM workflow_artifacts WHERE workflow_id=? ORDER BY id", (wf["id"],))]
                    wfd["audit_log"] = [dict(r) for r in c.execute(
                        "SELECT * FROM workflow_audit_log WHERE workflow_id=? ORDER BY id", (wf["id"],))]
                    workflows.append(wfd)
            messages = [dict(r) for r in c.execute(
                "SELECT * FROM messages WHERE group_id=? ORDER BY id", (group_id,))]
            tasks = [dict(r) for r in c.execute(
                "SELECT id,message_id,assigner,assignee,original_assignee,kind,state,"
                "created_at,updated_at,completed_at,result_message_id,attempts,prio,"
                "workflow_run_id,node_key FROM tasks WHERE COALESCE(group_id,1)=? ORDER BY id",
                (group_id,))]
        return {
            "exported_at": now_iso(),
            "group": group,
            "members": self.members(group_id),
            "agents": self.agents(group_id),
            "links": self.links(group_id),
            "workflows": workflows,
            "tasks": tasks,
            "messages": messages,
        }

    # ---------------------------------------------------------- members
    def members(self, group_id):
        with self.bus._conn() as c:
            return [dict(r) for r in c.execute(
                "SELECT u.id, u.username, u.name, m.role FROM memberships m"
                " JOIN users u ON u.id=m.user_id WHERE m.group_id=?"
                " ORDER BY CASE m.role WHEN 'owner' THEN 0 WHEN 'admin' THEN 1"
                " WHEN 'member' THEN 2 ELSE 3 END, u.id", (group_id,))]

    def update_member_role(self, actor, group_id: int, target_uid: int, new_role: str):
        actor_role = self.role(group_id, actor["id"])
        if actor_role not in ("owner", "admin"):
            raise PermissionError("그룹 관리자만 멤버 역할을 변경할 수 있어")
        if new_role not in ("admin", "member", "viewer"):
            raise ValueError("role은 admin|member|viewer")
        target_role = self.role(group_id, target_uid)
        if not target_role:
            raise ValueError("없는 멤버")
        if target_role == "owner":
            raise ValueError("소유자 역할은 소유권 이전으로만 변경 가능해")
        if actor_role != "owner" and (target_role == "admin" or new_role == "admin"):
            raise PermissionError("관리자 권한 변경은 소유자만 가능해")
        with self.bus.lock, self.bus._conn() as c:
            c.execute("UPDATE memberships SET role=? WHERE group_id=? AND user_id=?",
                      (new_role, group_id, target_uid))
        return {"group_id": group_id, "user_id": target_uid, "role": new_role}

    def remove_member(self, actor, group_id: int, target_uid: int):
        actor_role = self.role(group_id, actor["id"])
        target_role = self.role(group_id, target_uid)
        if not target_role:
            raise ValueError("없는 멤버")
        if target_role == "owner":
            raise ValueError("소유자는 탈퇴/추방 불가. 소유권 이전 또는 그룹 삭제를 먼저 진행해줘.")
        is_self = actor["id"] == target_uid
        if not is_self:
            if actor_role not in ("owner", "admin"):
                raise PermissionError("그룹 관리자만 멤버를 추방할 수 있어")
            if actor_role == "admin" and target_role == "admin":
                raise PermissionError("다른 관리자는 소유자만 추방할 수 있어")
        with self.bus.lock, self.bus._conn() as c:
            c.execute("DELETE FROM memberships WHERE group_id=? AND user_id=?",
                      (group_id, target_uid))
        return {"group_id": group_id, "user_id": target_uid, "removed": True}

    # ---------------------------------------------------------- agents
    def agents(self, group_id):
        with self.bus._conn() as c:
            return [dict(r) for r in c.execute(
                "SELECT id, group_id, owner_id, name, kind, created,"
                " COALESCE(enabled,1) AS enabled, COALESCE(role_hint,'') AS role_hint"
                " FROM agents WHERE group_id=? ORDER BY id", (group_id,))]

    def all_agents(self, conn=None):
        sql = ("SELECT a.id, a.group_id, a.owner_id, a.name, a.kind,"
               " a.created, COALESCE(a.enabled,1) AS enabled,"
               " COALESCE(a.role_hint,'') AS role_hint,"
               " g.name AS group_name, g.topology, g.lead_agent_id"
               " FROM agents a JOIN groups g ON g.id=a.group_id"
               " ORDER BY a.group_id, a.id")
        if conn is not None:
            return [dict(r) for r in conn.execute(sql)]
        with self.bus._conn() as c:
            return [dict(r) for r in c.execute(sql)]

    def canonical_names(self):
        return {a["name"].lower(): a["name"] for a in self.all_agents()}

    def normalize_addresses(self):
        """Normalize legacy sender/recipient casing and redundant @group_id."""
        canon = self.canonical_names()
        if not canon:
            return {"messages": 0, "tasks": 0, "marked_read": 0}

        def fix(addr, own_group=None):
            if not addr:
                return addr
            name, at, gid = str(addr).partition("@")
            reg = canon.get(name.lower())
            if not reg:
                return addr
            if at and gid.isdigit() and int(gid) != own_group:
                return f"{reg}@{gid}"
            return reg

        changed_m = changed_t = 0
        with self.bus.lock, self.bus._conn() as c:
            for r in c.execute("SELECT id, sender, recipient, group_id FROM messages"):
                s2 = fix(r["sender"], r["group_id"])
                r2 = fix(r["recipient"], r["group_id"])
                if (s2, r2) != (r["sender"], r["recipient"]):
                    c.execute("UPDATE messages SET sender=?, recipient=? WHERE id=?",
                              (s2, r2, r["id"]))
                    changed_m += 1
            for r in c.execute(
                    "SELECT id, assigner, assignee, original_assignee FROM tasks"):
                vals = tuple(bare_peer(fix(r[k])) for k in
                             ("assigner", "assignee", "original_assignee"))
                if vals != (r["assigner"], r["assignee"], r["original_assignee"]):
                    c.execute("UPDATE tasks SET assigner=?, assignee=?,"
                              " original_assignee=? WHERE id=?",
                              (*vals, r["id"]))
                    changed_t += 1
            cur = c.execute(
                "UPDATE messages SET read=1 WHERE read=0 AND ("
                " status IN ('answered','cancelled','delivered','failed')"
                " OR id IN (SELECT message_id FROM tasks"
                "           WHERE state IN ('done','cancelled','expired')))")
            marked = cur.rowcount
        if changed_m:
            self.bus.rebuild_edge_stats()
        if changed_m or changed_t or marked:
            log(f"address normalize: messages={changed_m} tasks={changed_t}"
                f" marked_read={marked}")
        return {"messages": changed_m, "tasks": changed_t,
                "marked_read": marked}

    def agent_by_name(self, group_id, name):
        with self.bus._conn() as c:
            r = c.execute(
                "SELECT id, group_id, owner_id, name, kind, created,"
                " COALESCE(enabled,1) AS enabled, COALESCE(role_hint,'') AS role_hint"
                " FROM agents WHERE group_id=? AND LOWER(name)=LOWER(?)",
                (group_id, bare_peer(name))).fetchone()
            return dict(r) if r else None

    def create_agent(self, user, group_id, name, kind="external", role_hint=""):
        if self.role(group_id, user["id"]) not in ("owner", "admin", "member"):
            raise PermissionError("그룹 멤버만 에이전트 초대 가능")
        if not re.fullmatch(r"[A-Za-z0-9_.-]{2,32}", name or ""):
            raise ValueError("에이전트 이름 형식 오류")
        token = secrets.token_urlsafe(32)
        th = _hl.sha256(token.encode()).hexdigest()
        with self.bus.lock, self.bus._conn() as c:
            try:
                cur = c.execute(
                    "INSERT INTO agents(group_id,owner_id,name,kind,token_hash,created,enabled,role_hint)"
                    " VALUES(?,?,?,?,?,?,1,?)",
                    (group_id, user["id"], name, kind, th, now_iso(),
                     (role_hint or "")[:120]))
            except sqlite3.IntegrityError:
                raise ValueError("이미 있는 에이전트 이름")
            aid = cur.lastrowid
        return {"id": aid, "name": name, "kind": kind, "token": token,
                "group_id": group_id, "enabled": 1, "role_hint": role_hint or ""}

    def update_agent(self, user, group_id: int, agent_id: int, patch: dict):
        if self.role(group_id, user["id"]) not in ("owner", "admin"):
            raise PermissionError("그룹 관리자만 에이전트 설정 변경 가능")
        allowed = {}
        if "enabled" in patch:
            allowed["enabled"] = 1 if patch["enabled"] else 0
        if "kind" in patch:
            allowed["kind"] = str(patch["kind"])[:32]
        if "role_hint" in patch:
            allowed["role_hint"] = str(patch["role_hint"] or "")[:120]
        if allowed:
            sets = ", ".join(f"{k}=?" for k in allowed)
            with self.bus.lock, self.bus._conn() as c:
                r = c.execute("SELECT name FROM agents WHERE id=? AND group_id=?",
                              (agent_id, group_id)).fetchone()
                if not r:
                    raise ValueError("없는 에이전트")
                c.execute(f"UPDATE agents SET {sets} WHERE id=? AND group_id=?",
                          (*allowed.values(), agent_id, group_id))
                if "enabled" in allowed and group_id == 1:
                    c.execute("UPDATE peers SET enabled=? WHERE name=?",
                              (allowed["enabled"], r["name"]))
        with self.bus._conn() as c:
            r = c.execute(
                "SELECT id, group_id, owner_id, name, kind, created,"
                " COALESCE(enabled,1) AS enabled, COALESCE(role_hint,'') AS role_hint"
                " FROM agents WHERE id=? AND group_id=?",
                (agent_id, group_id)).fetchone()
            return dict(r) if r else None

    def rotate_agent_token(self, user, group_id: int, agent_id: int):
        """Rotate token in-place, preserving agent.id, lead & workflow bindings."""
        if self.role(group_id, user["id"]) not in ("owner", "admin"):
            raise PermissionError("그룹 관리자만 토큰 재발급 가능")
        with self.bus.lock, self.bus._conn() as c:
            r = c.execute("SELECT id, name, kind FROM agents WHERE id=? AND group_id=?",
                          (agent_id, group_id)).fetchone()
            if not r:
                raise ValueError("없는 에이전트")
            name = r["name"]
            if group_id == 1 and name in DEFAULT_PEERS:
                raise ValueError("기본 피어 토큰은 서버 파일(token-*.txt)로 관리돼")
            token = secrets.token_urlsafe(32)
            th = _hl.sha256(token.encode()).hexdigest()
            c.execute("UPDATE agents SET token_hash=? WHERE id=? AND group_id=?",
                      (th, agent_id, group_id))
            if group_id == 1:
                c.execute("UPDATE peers SET token_hash=? WHERE name=?", (th, name))
        return {"id": agent_id, "name": name, "kind": r["kind"],
                "token": token, "group_id": group_id, "rotated": True}

    def delete_agent(self, user, group_id, agent_id):
        if self.role(group_id, user["id"]) not in ("owner", "admin"):
            raise PermissionError("그룹 관리자만 에이전트 제거 가능")
        with self.bus.lock, self.bus._conn() as c:
            r = c.execute("SELECT name FROM agents WHERE id=? AND group_id=?",
                          (agent_id, group_id)).fetchone()
            if not r:
                raise ValueError("없는 에이전트")
            name = r["name"]
            if name in DEFAULT_PEERS and group_id == 1:
                raise ValueError("기본 피어는 제거할 수 없음")
            c.execute("DELETE FROM agents WHERE id=? AND group_id=?",
                      (agent_id, group_id))
            if group_id == 1:
                c.execute("DELETE FROM peers WHERE name=?", (name,))
            still = c.execute(
                "SELECT (SELECT COUNT(*) FROM agents WHERE name=?) +"
                " (SELECT COUNT(*) FROM peers WHERE name=?) AS n",
                (name, name)).fetchone()["n"]
            if not still:
                for tbl in ("oauth_tokens", "pairing_codes"):
                    try:
                        c.execute(f"DELETE FROM {tbl} WHERE peer=?", (name,))
                    except Exception:
                        pass
            c.execute("UPDATE groups SET lead_agent_id=NULL"
                      " WHERE id=? AND lead_agent_id=?", (group_id, agent_id))
        return {"id": agent_id, "name": name, "removed": True}

    # ---------------------------------------------------------- invites
    def create_invite(self, user, group_id, role="member", ttl_days=7,
                      max_uses=1, label=""):
        if self.role(group_id, user["id"]) not in ("owner", "admin"):
            raise PermissionError("그룹 관리자만 초대 가능")
        if role not in ("admin", "member", "viewer"):
            raise ValueError("role 오류")
        ttl_days = max(1, min(int(ttl_days or 7), 90))
        max_uses = max(1, min(int(max_uses or 1), 100))
        code = secrets.token_urlsafe(18)
        with self.bus.lock, self.bus._conn() as c:
            c.execute(
                "INSERT INTO invites(group_id,code_hash,role,expires,max_uses,uses,revoked,created,label)"
                " VALUES(?,?,?,?,?,0,0,?,?)",
                (group_id, _hl.sha256(code.encode()).hexdigest(), role,
                 time.time() + ttl_days * 86400, max_uses, now_iso(),
                 (label or "")[:80]))
        return code

    def list_invites(self, user, group_id: int):
        if self.role(group_id, user["id"]) not in ("owner", "admin"):
            raise PermissionError("그룹 관리자만 초대 목록 확인 가능")
        now = time.time()
        with self.bus._conn() as c:
            rows = c.execute(
                "SELECT id, group_id, role, expires, used_by,"
                " COALESCE(max_uses,1) AS max_uses, COALESCE(uses,0) AS uses,"
                " COALESCE(revoked,0) AS revoked, created, COALESCE(label,'') AS label"
                " FROM invites WHERE group_id=? ORDER BY id DESC", (group_id,)).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            used_count = max(d["uses"], 1 if d["used_by"] else 0)
            d["uses"] = used_count
            d["active"] = (not d["revoked"] and d["expires"] >= now
                           and used_count < d["max_uses"])
            out.append(d)
        return out

    def revoke_invite(self, user, group_id: int, invite_id: int):
        if self.role(group_id, user["id"]) not in ("owner", "admin"):
            raise PermissionError("그룹 관리자만 초대 폐기 가능")
        with self.bus.lock, self.bus._conn() as c:
            cur = c.execute("UPDATE invites SET revoked=1 WHERE id=? AND group_id=?",
                            (invite_id, group_id))
            if not cur.rowcount:
                raise ValueError("없는 초대 코드")
        return {"id": invite_id, "revoked": True}

    def accept_invite(self, user, code):
        h = _hl.sha256((code or "").encode()).hexdigest()
        with self.bus.lock, self.bus._conn() as c:
            r = c.execute("SELECT * FROM invites WHERE code_hash=?",
                          (h,)).fetchone()
            if not r:
                raise ValueError("초대 코드가 유효하지 않음")
            keys = r.keys()
            revoked = bool(r["revoked"]) if "revoked" in keys else False
            max_uses = int(r["max_uses"] or 1) if "max_uses" in keys else 1
            uses = max(int(r["uses"] or 0) if "uses" in keys else 0,
                       1 if r["used_by"] else 0)
            if revoked or uses >= max_uses or r["expires"] < time.time():
                raise ValueError("초대 코드가 유효하지 않음")
            c.execute("UPDATE invites SET used_by=?, uses=? WHERE id=?",
                      (user["id"], uses + 1, r["id"]))
            c.execute("INSERT OR IGNORE INTO memberships VALUES(?,?,?)",
                      (r["group_id"], user["id"], r["role"]))
            return r["group_id"]

    # ---------------------------------------------------------- group links
    def request_link(self, user, group_id, other_id):
        if self.role(group_id, user["id"]) not in ("owner", "admin"):
            raise PermissionError("그룹 관리자만 링크 요청 가능")
        if group_id == other_id or not self.group(other_id):
            raise ValueError("상대 그룹 오류")
        a, b = sorted((group_id, other_id))
        with self.bus.lock, self.bus._conn() as c:
            c.execute("INSERT OR IGNORE INTO group_links"
                      "(group_a,group_b,state,requested_by,created)"
                      " VALUES(?,?,'pending',?,?)",
                      (a, b, user["id"], now_iso()))
            r = c.execute("SELECT * FROM group_links WHERE group_a=? AND group_b=?",
                          (a, b)).fetchone()
            return dict(r)

    def set_link_state(self, user, link_id, state):
        with self.bus._conn() as c:
            r = c.execute("SELECT * FROM group_links WHERE id=?",
                          (link_id,)).fetchone()
        if not r:
            raise ValueError("링크 없음")
        roles = {self.role(r["group_a"], user["id"]),
                 self.role(r["group_b"], user["id"])}
        if not roles & {"owner", "admin"}:
            raise PermissionError("양쪽 그룹 관리자만 승인/종료 가능")
        with self.bus.lock, self.bus._conn() as c:
            c.execute("UPDATE group_links SET state=? WHERE id=?",
                      (state, link_id))
        return {**dict(r), "state": state}

    def links(self, group_id):
        with self.bus._conn() as c:
            return [dict(r) for r in c.execute(
                "SELECT * FROM group_links WHERE group_a=? OR group_b=?"
                " ORDER BY id", (group_id, group_id))]

    def open_link(self, group_a, group_b):
        a, b = sorted((group_a, group_b))
        with self.bus._conn() as c:
            r = c.execute("SELECT * FROM group_links WHERE group_a=? AND group_b=?"
                          " AND state='open'", (a, b)).fetchone()
            return dict(r) if r else None

    # ---------------------------------------------------------- messages/graph
    def group_messages(self, group_id, limit=100, before_id=None,
                       thread_id=None, workflow_run_id=None, q=None):
        sql = "SELECT * FROM messages WHERE group_id=?"
        args = [int(group_id)]
        if before_id is not None:
            sql += " AND id<?"
            args.append(int(before_id))
        if thread_id is not None:
            sql += " AND (id=? OR reply_to=? OR re=?)"
            tid = int(thread_id)
            args.extend([tid, tid, tid])
        if workflow_run_id is not None:
            sql += " AND workflow_run_id=?"
            args.append(int(workflow_run_id))
        if q:
            like = f"%{q.lower()}%"
            sql += (" AND (LOWER(body) LIKE ? OR LOWER(sender) LIKE ?"
                    " OR LOWER(recipient) LIKE ? OR LOWER(kind) LIKE ?)")
            args.extend([like, like, like, like])
        sql += " ORDER BY id DESC LIMIT ?"
        args.append(max(1, min(int(limit), 500)))
        with self.bus._conn() as c:
            rows = [dict(r) for r in c.execute(sql, args)]
            return rows[::-1]

    def group_message_count(self, group_id) -> int:
        with self.bus._conn() as c:
            r = c.execute("SELECT COALESCE(SUM(n),0) AS cnt FROM edge_stats WHERE group_id=?",
                          (int(group_id),)).fetchone()
            return int(r["cnt"] or 0)

    def link_messages(self, link_id, limit=100):
        with self.bus._conn() as c:
            rows = [dict(r) for r in c.execute(
                "SELECT * FROM messages WHERE link_id=? ORDER BY id DESC LIMIT ?",
                (link_id, int(limit)))]
            return rows[::-1]

    def graph(self, group_id):
        """O(agent pairs) graph query backed by edge_stats aggregate table."""
        agents = self.agents(group_id)
        with self.bus._conn() as c:
            edges = [dict(r) for r in c.execute(
                "SELECT sender, recipient, n, last_msg_id FROM edge_stats"
                " WHERE group_id=? ORDER BY n DESC", (int(group_id),))]
        return {"agents": agents, "edges": edges}
