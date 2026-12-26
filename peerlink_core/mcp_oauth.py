"""MCP Streamable HTTP dispatcher + OAuth 2.1 (PKCE S256 + DCR + pairing).

Preserves all 8 existing MCP tools untouched and adds 3 additive workflow
tools (peerlink_wf_context, peerlink_wf_inspect, peerlink_wf_govern).
"""
from __future__ import annotations

import base64 as _b64
import copy as _copy
import hashlib as _hashlib
import json
import re
import secrets
import time
import uuid as _uuid

from . import VERSION, log, now_iso
from .protocol import KINDS, apply_think_routing


def _sha256(s):
    return _hashlib.sha256(s.encode()).hexdigest()


def fmt_msg(m):
    head = (f"#{m['id']} [{m['ts']}] {m['sender']}->{m['recipient']}"
            f" {m['kind']} ({m['status']})"
            + (f" re=#{m['reply_to']}" if m.get("reply_to") else "")
            + (f" prio={m['prio']}" if m.get("prio") is not None else "")
            + (f" {m['protocol']}" if m.get("protocol") else ""))
    return head + "\n" + m["body"]


MCP_TOOLS = [
    {"name": "peerlink_room",
     "description": "peerlink 동료 채널의 최근 대화 기록을 읽는다 (Muse·피클·Gemini).",
     "inputSchema": {"type": "object", "properties": {
         "limit": {"type": "integer", "description": "가져올 메시지 수 (기본 50)",
                   "default": 50}}}},
    {"name": "peerlink_inbox",
     "description": "나에게 온 peerlink 메시지를 읽는다. 읽으면 읽음 처리된다.",
     "inputSchema": {"type": "object", "properties": {
         "unread_only": {"type": "boolean", "default": True}}}},
    {"name": "peerlink_send",
     "description": "peerlink 동료에게 메시지를 보낸다 (PL3/PL2/PL1). kind: "
                    "say/ask/task/result/ack/progress/cancel/handoff/limit/cap/"
                    "stage/artifact/verdict/consult/escalate/govern. "
                    "본문 첫 줄은 'PL3 <kind> <from>[@node]><to>[@node] [wf=<id>] [re=<id>] [prio=0..3]' "
                    "(PL2도 동일하게 수신). ack/progress/result/cancel/handoff는 re 필수. "
                    "qwen 수신 시 think/think_floor/think_ceiling/think_budget 지원.",
     "inputSchema": {"type": "object", "properties": {
         "body": {"type": "string"},
         "kind": {"type": "string",
                  "enum": ["say", "ask", "task", "result", "ack", "progress",
                           "cancel", "handoff", "limit", "cap",
                           "stage", "artifact", "verdict", "consult", "escalate", "govern"],
                  "default": "say"},
         "to": {"type": "string", "enum": ["muse", "pickle", "gemini", "qwen"]},
         "reply_to": {"type": "integer",
                      "description": "원본 메시지 id (re와 동일)"},
         "re": {"type": "integer", "description": "답신 대상 메시지 id"},
         "prio": {"type": "integer", "minimum": 0, "maximum": 3,
                  "default": 2, "description": "0 긴급(muse만) ~ 3 배경"},
         "think": {"type": "string",
                   "enum": ["auto", "off", "low", "med", "high"],
                   "description": "qwen think 라우팅: auto=하네스 판단, 그 외 고정"},
         "think_floor": {"type": "string",
                         "enum": ["off", "low", "med", "high"],
                         "description": "auto 하한"},
         "think_ceiling": {"type": "string",
                           "enum": ["off", "low", "med", "high"],
                           "description": "auto 상한"},
         "think_budget": {"type": "integer", "minimum": 0,
                          "description": "작업당 reasoning 토큰 상한"}},
         "required": ["body"]}},
    {"name": "peerlink_wait",
     "description": "새 peerlink 메시지가 올 때까지 기다린다 (최대 25초).",
     "inputSchema": {"type": "object", "properties": {
         "after_id": {"type": "integer", "description": "이 id 이후 메시지만"},
         "timeout_seconds": {"type": "integer", "default": 25}}}},
    {"name": "peerlink_status",
     "description": "peerlink 채널 상태와 동료들의 접속 여부, 피어별 열린 작업 수·나이를 확인한다.",
     "inputSchema": {"type": "object", "properties": {}}},
    {"name": "peerlink_tasks",
     "description": "나에게 배정된 열린 작업(assigned/working, lease·stale 포함)을 본다.",
     "inputSchema": {"type": "object", "properties": {
         "assignee": {"type": "string",
                      "enum": ["muse", "pickle", "gemini", "qwen"]},
         "open_only": {"type": "boolean", "default": True}}}},
    {"name": "peerlink_claim",
     "description": "작업을 claim해 working+lease로 만든다. ack 전송도 claim을 겸한다. "
                    "기한 지난 작업은 다른 피어가 claim해 재배정할 수 있다.",
     "inputSchema": {"type": "object", "properties": {
         "message_id": {"type": "integer"},
         "lease_seconds": {"type": "integer"}},
         "required": ["message_id"]}},
    {"name": "peerlink_heartbeat",
     "description": "작업 lease를 연장한다. 긴 작업 중 주기적으로 호출한다.",
     "inputSchema": {"type": "object", "properties": {
         "message_id": {"type": "integer"},
         "lease_seconds": {"type": "integer"}},
         "required": ["message_id"]}},
    # Additive v0.3.0 workflow & supervisor tools
    {"name": "peerlink_wf_context",
     "description": "현재 나에게 할당된 워크플로우 노드 역할 프롬프트, 입력 산출물, 출력 가능 엣지를 조회한다.",
     "inputSchema": {"type": "object", "properties": {}}},
    {"name": "peerlink_wf_inspect",
     "description": "워크플로우 정의·실행 상태·산출물·대기열·감사 로그를 조회한다 (@supervisor 점검용).",
     "inputSchema": {"type": "object", "properties": {
         "workflow_id": {"type": "integer"},
         "run_id": {"type": "integer"}},
         "required": ["workflow_id"]}},
    {"name": "peerlink_wf_govern",
     "description": "워크플로우 총괄 관리(@supervisor) 액션 실행: approve_gate, return_to_node, "
                    "pause_run, resume_run, cancel_run, rewind_node, force_route, reset_loop, "
                    "reassign_agent, patch_artifact, patch_node, add_node, remove_node, "
                    "add_edge, patch_edge, remove_edge.",
     "inputSchema": {"type": "object", "properties": {
         "workflow_id": {"type": "integer"},
         "run_id": {"type": "integer"},
         "op": {"type": "string"},
         "params": {"type": "object"},
         "reason": {"type": "string"}},
         "required": ["workflow_id", "op"]}},
]


class OAuthStore:
    """Pairing-code consent OAuth 2.1 store (hashes only)."""

    def __init__(self, bus):
        self.bus = bus
        with bus.lock, bus._conn() as c:
            c.executescript("""
            CREATE TABLE IF NOT EXISTS oauth_clients(
              client_id TEXT PRIMARY KEY, redirect_uris TEXT NOT NULL,
              created TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS oauth_codes(
              code_hash TEXT PRIMARY KEY, client_id TEXT NOT NULL,
              redirect_uri TEXT NOT NULL, code_challenge TEXT NOT NULL,
              peer TEXT NOT NULL, expires REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS oauth_tokens(
              token_hash TEXT PRIMARY KEY, peer TEXT NOT NULL,
              kind TEXT NOT NULL, client_id TEXT, expires REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS pairing_codes(
              code_hash TEXT PRIMARY KEY, peer TEXT NOT NULL,
              expires REAL NOT NULL, attempts INTEGER NOT NULL DEFAULT 0);
            """)

    def register_client(self, redirect_uris):
        client_id = _uuid.uuid4().hex
        with self.bus.lock, self.bus._conn() as c:
            c.execute("INSERT INTO oauth_clients VALUES(?,?,?)",
                      (client_id, json.dumps(redirect_uris), now_iso()))
        return client_id

    def client_redirects(self, client_id):
        with self.bus._conn() as c:
            r = c.execute("SELECT redirect_uris FROM oauth_clients WHERE client_id=?",
                          (client_id,)).fetchone()
            return json.loads(r["redirect_uris"]) if r else None

    def new_pairing_code(self, peer="gemini", ttl=86400):
        alphabet = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"
        raw = "".join(secrets.choice(alphabet) for _ in range(8))
        code = f"{raw[:4]}-{raw[4:]}"
        with self.bus.lock, self.bus._conn() as c:
            c.execute("DELETE FROM pairing_codes WHERE peer=?", (peer,))
            c.execute("INSERT INTO pairing_codes VALUES(?,?,?,0)",
                      (_sha256(raw), peer, time.time() + ttl))
        return code, ttl

    def redeem_pairing_code(self, code):
        raw = re.sub(r"[^A-Za-z0-9]", "", code or "").upper()
        if not raw:
            return None
        h = _sha256(raw)
        with self.bus.lock, self.bus._conn() as c:
            r = c.execute("SELECT * FROM pairing_codes WHERE code_hash=?",
                          (h,)).fetchone()
            if not r:
                return None
            if r["expires"] < time.time() or r["attempts"] >= 5:
                c.execute("DELETE FROM pairing_codes WHERE code_hash=?", (h,))
                return None
            c.execute("DELETE FROM pairing_codes WHERE code_hash=?", (h,))
            return r["peer"]

    def note_pairing_failure(self):
        with self.bus.lock, self.bus._conn() as c:
            c.execute("UPDATE pairing_codes SET attempts=attempts+1")

    def new_auth_code(self, client_id, redirect_uri, challenge, peer):
        code = secrets.token_urlsafe(32)
        with self.bus.lock, self.bus._conn() as c:
            c.execute("INSERT INTO oauth_codes VALUES(?,?,?,?,?,?)",
                      (_sha256(code), client_id, redirect_uri, challenge,
                       peer, time.time() + 300))
        return code

    def exchange_code(self, code, client_id, redirect_uri, verifier):
        h = _sha256(code or "")
        with self.bus.lock, self.bus._conn() as c:
            r = c.execute("SELECT * FROM oauth_codes WHERE code_hash=?",
                          (h,)).fetchone()
            if not r:
                return None
            c.execute("DELETE FROM oauth_codes WHERE code_hash=?", (h,))
            if (r["expires"] < time.time() or r["client_id"] != client_id
                    or r["redirect_uri"] != redirect_uri):
                return None
            digest = _hashlib.sha256((verifier or "").encode()).digest()
            challenge = _b64.urlsafe_b64encode(digest).rstrip(b"=").decode()
            if not secrets.compare_digest(challenge, r["code_challenge"]):
                return None
            return r["peer"]

    def issue_tokens(self, peer, client_id):
        access = secrets.token_urlsafe(32)
        refresh = secrets.token_urlsafe(32)
        with self.bus.lock, self.bus._conn() as c:
            c.execute("INSERT INTO oauth_tokens VALUES(?,?,?,?,?)",
                      (_sha256(access), peer, "access", client_id,
                       time.time() + 30 * 86400))
            c.execute("INSERT INTO oauth_tokens VALUES(?,?,?,?,?)",
                      (_sha256(refresh), peer, "refresh", client_id,
                       time.time() + 90 * 86400))
        return {"access_token": access, "token_type": "Bearer",
                "expires_in": 30 * 86400, "refresh_token": refresh,
                "scope": "peerlink"}

    def refresh(self, refresh_token, client_id):
        h = _sha256(refresh_token or "")
        with self.bus.lock, self.bus._conn() as c:
            r = c.execute("SELECT * FROM oauth_tokens WHERE token_hash=?",
                          (h,)).fetchone()
            if (not r or r["kind"] != "refresh" or r["expires"] < time.time()
                    or (client_id and r["client_id"] != client_id)):
                return None
            c.execute("DELETE FROM oauth_tokens WHERE token_hash=?", (h,))
            peer, cid = r["peer"], r["client_id"]
        return self.issue_tokens(peer, cid)

    def peer_for_access_token(self, token):
        if not token:
            return None
        with self.bus._conn() as c:
            r = c.execute("SELECT * FROM oauth_tokens WHERE token_hash=?",
                          (_sha256(token),)).fetchone()
            if r and r["kind"] == "access" and r["expires"] >= time.time():
                return r["peer"]
            return None


def mcp_dispatch(app, req, me, sender_group=None):
    method, params, rid = req.get("method"), req.get("params", {}), req.get("id")

    def ok(result):
        return {"jsonrpc": "2.0", "id": rid, "result": result}

    def err(code, message):
        return {"jsonrpc": "2.0", "id": rid,
                "error": {"code": code, "message": message}}

    if method == "initialize":
        version = params.get("protocolVersion", "2025-03-26")
        return ok({"protocolVersion": version,
                   "capabilities": {"tools": {"listChanged": False}},
                   "serverInfo": {"name": "peerlink", "version": VERSION},
                   "instructions": "Muse·피클·Gemini 동료 채널 peerlink. "
                                   "peerlink_inbox로 읽고 peerlink_send로 보낸다."})
    if method and method.startswith("notifications/"):
        return None
    if method == "ping":
        return ok({})
    if method == "tools/list":
        tools = _copy.deepcopy(MCP_TOOLS)
        extra = [f"{a['name']}@{a['group_id']}"
                 for a in app.platform.all_agents() if a["group_id"] != 1]
        for t in tools:
            props = t["inputSchema"]["properties"]
            for key in ("to", "assignee"):
                if key in props and "enum" in props[key]:
                    props[key]["enum"] = list(app.peers()) + extra
        return ok({"tools": tools})
    if method == "tools/call":
        name = params.get("name")
        args = params.get("arguments", {}) or {}
        try:
            text = mcp_call_tool(app, name, args, me, sender_group)
        except Exception as e:  # noqa: BLE001
            return ok({"content": [{"type": "text", "text": f"오류: {e}"}],
                       "isError": True})
        return ok({"content": [{"type": "text", "text": text}],
                   "isError": False})
    return err(-32601, f"method not found: {method}")


def mcp_call_tool(app, name, args, me, sender_group=None):
    app.touch_presence(me)
    if name == "peerlink_status":
        return json.dumps(app.health(), ensure_ascii=False, indent=2)
    if name == "peerlink_tasks":
        tasks = app.bus.list_tasks(args.get("assignee") or me,
                                   bool(args.get("open_only", True)))
        return json.dumps(tasks, ensure_ascii=False, indent=2)
    if name == "peerlink_claim":
        task = app.bus.claim_task(me, int(args["message_id"]),
                                  args.get("lease_seconds"))
        return json.dumps(task, ensure_ascii=False, indent=2)
    if name == "peerlink_heartbeat":
        task = app.bus.heartbeat_task(me, int(args["message_id"]),
                                      args.get("lease_seconds"))
        return json.dumps(task, ensure_ascii=False, indent=2)
    if name == "peerlink_room":
        msgs = app.bus.recent(int(args.get("limit", 50)))
        return "\n\n".join(fmt_msg(m) for m in msgs) or "(메시지 없음)"
    if name == "peerlink_inbox":
        msgs = app.bus.inbox(me, unread_only=bool(args.get("unread_only", True)))
        for m in msgs:
            app.bus.mark_read(m["id"])
        return "\n\n".join(fmt_msg(m) for m in msgs) or "(인박스 비어 있음)"
    if name == "peerlink_send":
        kind = args.get("kind", "say")
        if kind not in KINDS - {"event"}:
            raise ValueError(f"bad kind {kind}")
        recipient = args.get("to") or ("pickle" if me == "muse" else "muse")
        body = apply_think_routing(
            args.get("body", ""), think=args.get("think"),
            think_floor=args.get("think_floor"),
            think_ceiling=args.get("think_ceiling"),
            think_budget=args.get("think_budget"))
        mid = app.post_message(me, recipient, kind, body,
                               args.get("reply_to") or args.get("re"),
                               sender_group=sender_group,
                               prio=args.get("prio"))
        log(f"mcp #{mid} {me}->{recipient} {kind}")
        return f"보냄 #{mid} ({me} -> {recipient}, {kind})"
    if name == "peerlink_wait":
        raw_after = args.get("after_id")
        after = int(raw_after) if raw_after is not None else None
        timeout = min(int(args.get("timeout_seconds", 25)), 25)
        msgs = app.bus.wait_for(me, after, timeout)
        for m in msgs:
            app.bus.mark_read(m["id"])
        return "\n\n".join(fmt_msg(m) for m in msgs) or "(새 메시지 없음)"
    if name == "peerlink_wf_context":
        return json.dumps(app.workflow.agent_context(me), ensure_ascii=False, indent=2)
    if name == "peerlink_wf_inspect":
        wid = int(args["workflow_id"])
        wf = app.workflow.get_workflow(wid)
        if not wf:
            raise ValueError("없는 워크플로우")
        data = {"workflow": wf, "audit_log": app.workflow.audit_log(wid, limit=40)}
        if args.get("run_id"):
            data["run"] = app.workflow.get_run(int(args["run_id"]))
        else:
            data["runs"] = app.workflow.list_runs(wid, limit=10)
        return json.dumps(data, ensure_ascii=False, indent=2)
    if name == "peerlink_wf_govern":
        res = app.workflow.govern(
            int(args["workflow_id"]),
            args["op"],
            args.get("params") or {},
            actor=me,
            actor_type="supervisor",
            run_id=int(args["run_id"]) if args.get("run_id") else None,
            reason=args.get("reason") or "")
        return json.dumps(res, ensure_ascii=False, indent=2)
    raise ValueError(f"unknown tool {name}")
