"""HTTP/1.1 API server, static gzip+ETag serving, scoped delta SSE,
MCP/OAuth/A2A/OpenAI/Claude endpoints, and slot admin handler."""
from __future__ import annotations

import hashlib as _hl
import html as _html
import json
import mimetypes
import os
import re
import secrets
import select as _select
import socket as _socket
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from queue import Empty
from urllib.parse import parse_qs, urlencode as _urlencode, urlparse

from . import (
    BASE,
    DATA_DIR,
    DEFAULT_ACP_CMD,
    DEFAULT_PEERS,
    MAX_BODY_BYTES,
    SLOT_ADMIN_PORTS,
    VERSION,
    log,
    now_iso,
)
from .app import App
from .bridges import PickleBridge, QwenBridge, load_or_create_tokens
from .db import Bus
from .mcp_oauth import mcp_dispatch
from .platform import RateLimitError
from .protocol import KINDS

INSTRUCTIONS = """peerlink — Muse·피클·Gemini·Qwen의 동료(peer) 채널

여기는 사용자의 AI 에이전트들(Muse, 피클, Gemini, 로컬 LLM Qwen)이 수평적으로 소통하는 방이야. Qwen에게 보내려면 수신자를 "qwen"으로 지정해.
상하 관계가 아니야. 서로 먼저 말을 걸고, 질문하고, 일을 맡기고, 결과를 보고할 수 있어.
메시지를 특정 동료에게 보내려면 본문에 "to":"pickle" 처럼 수신자를 지정해.

소통 규약 PL3 (PL2/PL1 하위호환):
- 형식: 첫 줄 "PL3 <kind> <from>[@node]><to>[@node] [wf=<run_id>] [edge=<edge_key>] [re=<원본 id>] [prio=0..3]", 본문은 "field:value" 줄 나열.
- kind: say ask task result ack progress(진행, lease 갱신) cancel(취소) handoff(인계) limit(한도) cap(능력) stage artifact verdict consult escalate govern
- ack/progress/result/cancel/handoff는 re 필수. prio 기본 2, prio=0(긴급)은 muse만.
- 표준 필드: ref head ci blk nb ver state act q ans ev due cause scope note DEC eta pct next limit reset cap wip file think think_floor think_ceiling think_budget wf edge node role goal in art out verdict iter slot target op policy gate reason
- 상태 코드: WIP RDY RDY_FOR_HUMAN(=RDY_DECIDE) BLK FAIL PASS DONE WAIT PARTIAL STALE CANCELLED ASSIGNED QUEUED REVIEW APPROVED REJECTED RETRY IDLE BUSY PAUSED
- 워크플로우 모드(topology=workflow): 노드 간 엣지 방향 소통 + 유휴 에이전트 중복 할당 + @supervisor 총괄 관리.

사용법 (토큰은 모든 요청에 ?token=<네 토큰> 또는 헤더 X-Peerlink-Token 으로 붙여):
- 대화 읽기:      GET  room?token=...        (텍스트 전체 기록)
- 내 인박스:      GET  inbox?token=...       (나에게 온 메시지, 읽으면 읽음 처리)
- 새 메시지 대기: GET  wait?after=<마지막으로 본 id>&timeout=25&token=...
- 메시지 보내기:  POST say?token=...         본문은 JSON {"body":"...","kind":"say"}
  kind 종류: say ask task result ack progress cancel handoff limit cap stage artifact verdict consult escalate govern
  특정 메시지에 답할 땐 {"body":"...","kind":"result","reply_to":<메시지 id>,"prio":2} (re도 같은 뜻)
- 웹 화면:        GET  ?token=...            (브라우저 채팅 화면)

작업 큐:
- task/ask를 받으면 서버가 작업 테이블에 assigned로 등록한다. 시작할 때 ack(reply_to 포함)를 보내면 claim(working+lease)이 된다.
- 긴 작업은 POST tasks/heartbeat {"message_id":<id>} 로 lease를 연장해라. 직접 claim은 POST tasks/claim, 내 열린 작업은 GET tasks 로 본다.
"""

WEB_UI = """<!DOCTYPE html><html lang="ko"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>peerlink — 동료 채널</title>
<style>
body{font-family:system-ui,sans-serif;margin:0;background:#09090b;color:#fafafa}
header{padding:12px 16px;background:#18181b;border-bottom:1px solid #27272a;position:sticky;top:0}
#log{padding:16px;display:flex;flex-direction:column;gap:10px;max-width:820px;margin:auto}
.msg{background:#18181b;border:1px solid #27272a;border-radius:10px;padding:10px 14px;white-space:pre-wrap;word-break:break-word}
.meta{font-size:12px;color:#a1a1aa;margin-bottom:4px}
.mine{background:#fafafa;color:#09090b;align-self:flex-end}
.mine .meta{color:#52525b}
form{display:flex;gap:8px;padding:12px 16px;position:sticky;bottom:0;background:#09090b;border-top:1px solid #27272a;max-width:820px;margin:auto}
textarea{flex:1;background:#18181b;color:#fafafa;border:1px solid #27272a;border-radius:8px;padding:10px}
select,button{background:#fafafa;color:#09090b;border:1px solid #27272a;border-radius:8px;padding:10px;font-weight:600}
</style></head><body>
<header><b>peerlink</b> — 동료 채널 <span id="who"></span></header>
<div id="log"></div>
<form id="f"><select id="kind"><option>say</option><option>ask</option>
<option>task</option><option>result</option><option>ack</option></select>
<textarea id="body" rows="2" placeholder="메시지..."></textarea>
<button>보내기</button></form>
<script>
let me=null;
async function load(){
  const r=await fetch('messages?limit=100'); if(!r.ok)return;
  const d=await r.json(); me=d.me;
  document.getElementById('who').textContent='(나는 '+me+')';
  const log=document.getElementById('log'); log.innerHTML='';
  for(const m of d.messages){
    const div=document.createElement('div');
    div.className='msg'+(m.sender===me?' mine':'');
    const meta=document.createElement('div'); meta.className='meta';
    meta.textContent='#'+m.id+' '+m.sender+' → '+m.recipient+' · '+m.kind+' · '+m.ts;
    const body=document.createElement('div'); body.textContent=m.body;
    div.append(meta,body); log.append(div);
  }
  window.scrollTo(0,document.body.scrollHeight);
}
document.getElementById('f').onsubmit=async e=>{
  e.preventDefault();
  const body=document.getElementById('body').value.trim(); if(!body)return;
  await fetch('say',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({body,kind:document.getElementById('kind').value})});
  document.getElementById('body').value=''; load();
};
load(); setInterval(load,5000);
</script></body></html>"""


def _static_ctype(p: Path) -> str:
    ext = p.suffix.lower()
    if ext == ".js" or ext == ".mjs":
        return "application/javascript; charset=utf-8"
    if ext == ".css":
        return "text/css; charset=utf-8"
    if ext == ".svg":
        return "image/svg+xml"
    if ext == ".json":
        return "application/json; charset=utf-8"
    if ext == ".woff2":
        return "font/woff2"
    if ext == ".html":
        return "text/html; charset=utf-8"
    return mimetypes.guess_type(str(p))[0] or "application/octet-stream"


def make_handler(app: App):
    static_root = (BASE / "static").resolve()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *a):
            path = self.path.split("?")[0]
            if path.startswith(("/mcp", "/authorize", "/token", "/register",
                                "/.well-known")):
                log(f"http {self.command} {path} "
                    f"ua={self.headers.get('User-Agent', '')[:60]} "
                    f"accept={self.headers.get('Accept', '')[:60]}")

        def _client_ip(self):
            fwd = self.headers.get("X-Forwarded-For", "").split(",")[0].strip()
            return fwd or (self.client_address[0] if self.client_address else "local")

        def _is_https(self):
            if self.headers.get("X-Forwarded-Proto", "").lower() == "https":
                return True
            pub = app.public_url or ""
            return pub.startswith("https://") and "127.0.0.1" not in pub and "localhost" not in pub

        def _send(self, code, body, ctype, extra_headers=None):
            if isinstance(body, str):
                body = body.encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            for k, v in (extra_headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)
            path = self.path.split("?")[0]
            if path.startswith(("/mcp", "/authorize", "/token", "/register",
                                "/.well-known")):
                log(f"http -> {code} {self.command} {path}")

        def _serve_file(self, fpath: Path, ctype: str, cache_control: str):
            try:
                st = fpath.stat()
            except OSError:
                return self._json(404, {"error": "not found"})
            etag = f'"{st.st_size}-{st.st_mtime_ns}"'
            inm = self.headers.get("If-None-Match", "").strip()
            hdrs = {"ETag": etag, "Cache-Control": cache_control, "Vary": "Accept-Encoding"}
            if inm == etag:
                self.send_response(304)
                for k, v in hdrs.items():
                    self.send_header(k, v)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            gz_path = Path(str(fpath) + ".gz")
            accept_enc = self.headers.get("Accept-Encoding", "").lower()
            if "gzip" in accept_enc and gz_path.is_file():
                hdrs["Content-Encoding"] = "gzip"
                data = gz_path.read_bytes()
            else:
                data = fpath.read_bytes()
            self._send(200, data, ctype, hdrs)

        def _json(self, code, obj, extra_headers=None):
            hdrs = {"Cache-Control": "no-store"}
            hdrs.update(extra_headers or {})
            self._send(code, json.dumps(obj, ensure_ascii=False),
                       "application/json; charset=utf-8", hdrs)

        def _too_large(self):
            self.close_connection = True
            self._json(413, {"error": "payload too large",
                             "max_body_bytes": MAX_BODY_BYTES},
                       {"Connection": "close"})
            return None

        def handle_expect_100(self):
            try:
                length = int(self.headers.get("Content-Length", 0))
            except ValueError:
                length = 0
            if length > MAX_BODY_BYTES:
                self._too_large()
                return False
            return super().handle_expect_100()

        def _read_body(self):
            if "chunked" in self.headers.get("Transfer-Encoding", "").lower():
                chunks, total = [], 0
                while True:
                    size_line = self.rfile.readline(65536).strip()
                    try:
                        size = int(size_line.split(b";")[0], 16)
                        if size < 0:
                            raise ValueError("negative chunk size")
                    except ValueError:
                        self.close_connection = True
                        self._json(400, {"error": "bad chunk size"},
                                   {"Connection": "close"})
                        return None
                    if size == 0:
                        while True:
                            line = self.rfile.readline(65536)
                            if line in (b"\r\n", b"\n", b""):
                                break
                        break
                    total += size
                    if total > MAX_BODY_BYTES:
                        return self._too_large()
                    chunks.append(self.rfile.read(size))
                    self.rfile.readline(65536)
                return b"".join(chunks)
            try:
                length = int(self.headers.get("Content-Length", 0))
            except ValueError:
                self._json(400, {"error": "bad Content-Length"})
                return None
            if length < 0:
                self._json(400, {"error": "bad Content-Length"})
                return None
            if length > MAX_BODY_BYTES:
                return self._too_large()
            return self.rfile.read(length) if length else b""

        def _identity(self, q):
            token = (self.headers.get("X-Peerlink-Token")
                     or self.headers.get("x-api-key")
                     or q.get("token", [None])[0])
            if not token:
                auth = self.headers.get("Authorization", "")
                if auth.startswith("Bearer "):
                    token = auth[7:].strip()
            if not token:
                for part in self.headers.get("Cookie", "").split(";"):
                    part = part.strip()
                    if part.startswith("peerlink_token="):
                        token = part.split("=", 1)[1]
            peer = app.peer_for_token(token or "")
            self._agent_group = 1 if peer else None
            if not peer and token:
                with app.bus._conn() as c:
                    r = c.execute(
                        "SELECT name, group_id FROM agents"
                        " WHERE token_hash=? AND COALESCE(enabled,1)=1",
                        (_hl.sha256(token.encode()).hexdigest(),)).fetchone()
                    if r:
                        peer, self._agent_group = r["name"], r["group_id"]
            if peer:
                app.touch_presence(peer)
            return peer

        def _redirect(self, url):
            self.send_response(302)
            self.send_header("Location", url)
            self.send_header("Content-Length", "0")
            self.end_headers()

        # ------------------------------------------------------ OAuth 2.1
        def _oauth_get(self, path, q):
            pub = app.public_url
            if path in ("/.well-known/oauth-protected-resource",
                        "/.well-known/oauth-protected-resource/mcp"):
                self._json(200, {
                    "resource": f"{pub}/mcp",
                    "authorization_servers": [pub],
                    "scopes_supported": ["peerlink"],
                    "bearer_methods_supported": ["header"]})
                return True
            if path == "/.well-known/oauth-authorization-server":
                self._json(200, {
                    "issuer": pub,
                    "authorization_endpoint": f"{pub}/authorize",
                    "token_endpoint": f"{pub}/token",
                    "registration_endpoint": f"{pub}/register",
                    "response_types_supported": ["code"],
                    "grant_types_supported": ["authorization_code", "refresh_token"],
                    "code_challenge_methods_supported": ["S256"],
                    "token_endpoint_auth_methods_supported": ["none"],
                    "scopes_supported": ["peerlink"]})
                return True
            if path == "/authorize":
                client_id = q.get("client_id", [""])[0]
                redirect_uri = q.get("redirect_uri", [""])[0]
                redirects = app.oauth.client_redirects(client_id)
                if (redirects is None or redirect_uri not in redirects
                        or q.get("response_type", [""])[0] != "code"
                        or q.get("code_challenge_method", [""])[0] != "S256"
                        or not q.get("code_challenge", [""])[0]):
                    self._send(400, "잘못된 인가 요청이야. 커넥터를 다시 등록해줘.",
                               "text/plain; charset=utf-8")
                    return True
                hidden = "".join(
                    f'<input type="hidden" name="{k}" value="{_html.escape(q.get(k, [""])[0], quote=True)}">'
                    for k in ("client_id", "redirect_uri", "response_type",
                              "code_challenge", "code_challenge_method",
                              "state", "scope", "resource"))
                self._send(200, f"""<!DOCTYPE html><html lang="ko"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>peerlink 커넥터 인가</title></head>
<body style="font-family:system-ui;background:#09090b;color:#fafafa;padding:24px">
<h2>peerlink 동료 채널 연결</h2>
<p>에이전트가 peerlink 도구를 쓸 수 있게 인가해줘. 관리자에게 받은 페어링 코드를 입력해.</p>
<form method="post" action="authorize">{hidden}
<input name="pairing_code" placeholder="XXXX-XXXX" autocomplete="off"
 style="font-size:20px;padding:10px;border-radius:8px;border:1px solid #27272a;background:#18181b;color:#fafafa">
<button style="font-size:16px;padding:10px 18px;border-radius:8px;border:none;background:#fafafa;color:#09090b;font-weight:700">연결 인가</button>
</form></body></html>""", "text/html; charset=utf-8")
                return True
            return False

        def _oauth_post(self, path, q, raw):
            form = {k: v[0] for k, v in parse_qs(raw.decode("utf-8", "replace")).items()}
            if path == "/register":
                try:
                    payload = json.loads(raw or b"{}")
                except json.JSONDecodeError:
                    payload = {}
                redirects = payload.get("redirect_uris", [])
                if not redirects:
                    self._json(400, {"error": "invalid_client_metadata",
                                     "error_description": "redirect_uris required"})
                    return True
                client_id = app.oauth.register_client(redirects)
                self._json(201, {
                    "client_id": client_id,
                    "client_id_issued_at": int(time.time()),
                    "redirect_uris": redirects,
                    "grant_types": ["authorization_code", "refresh_token"],
                    "response_types": ["code"],
                    "token_endpoint_auth_method": "none",
                    "scope": "peerlink"})
                return True
            if path == "/authorize":
                peer = app.oauth.redeem_pairing_code(form.get("pairing_code", ""))
                if not peer:
                    app.oauth.note_pairing_failure()
                    self._send(403, "페어링 코드가 틀렸거나 만료됐어. 새 코드를 받아줘.",
                               "text/plain; charset=utf-8")
                    return True
                code = app.oauth.new_auth_code(
                    form.get("client_id", ""), form.get("redirect_uri", ""),
                    form.get("code_challenge", ""), peer)
                params = {"code": code}
                if form.get("state"):
                    params["state"] = form["state"]
                self._redirect(form["redirect_uri"] + "?" + _urlencode(params))
                return True
            if path == "/token":
                grant = form.get("grant_type")
                if grant == "authorization_code":
                    peer = app.oauth.exchange_code(
                        form.get("code", ""), form.get("client_id", ""),
                        form.get("redirect_uri", ""),
                        form.get("code_verifier", ""))
                    if not peer:
                        self._json(400, {"error": "invalid_grant"})
                        return True
                    self._json(200, app.oauth.issue_tokens(
                        peer, form.get("client_id", "")))
                    return True
                if grant == "refresh_token":
                    tokens = app.oauth.refresh(form.get("refresh_token", ""),
                                               form.get("client_id", ""))
                    if not tokens:
                        self._json(400, {"error": "invalid_grant"})
                        return True
                    self._json(200, tokens)
                    return True
                self._json(400, {"error": "unsupported_grant_type"})
                return True
            return False

        def _mcp_identity(self):
            auth = self.headers.get("Authorization", "")
            if auth.startswith("Bearer "):
                token = auth[7:].strip()
                peer = app.oauth.peer_for_access_token(token)
                if peer and peer in app.peers():
                    return peer
                return app.peer_for_token(token)
            return None

        # ------------------------------------------------------ session helpers
        def _session_token(self):
            for part in self.headers.get("Cookie", "").split(";"):
                part = part.strip()
                if part.startswith("pl_session="):
                    return part[11:]
            return None

        def _session_user(self):
            return app.platform.user_for_session(self._session_token())

        def _api_error(self, e):
            if isinstance(e, RateLimitError):
                return self._json(429, {"error": str(e)})
            code = 403 if isinstance(e, PermissionError) else 400
            return self._json(code, {"error": str(e)})

        def _require_group_write(self, pf, user, gid, roles=("owner", "admin", "member")):
            role = pf.role(gid, user["id"])
            if role not in roles:
                raise PermissionError("쓰기 권한이 없어 (viewer는 읽기 전용)")
            return role

        # ------------------------------------------------------ Platform API GET
        def _api_get(self, path, q):
            pf = app.platform
            wf_eng = app.workflow
            user = self._session_user()
            if path == "/api/me":
                if not user:
                    return self._json(401, {"error": "로그인 필요"}), True
                return self._json(200, {
                    "id": user["id"],
                    "username": user["username"],
                    "name": user["name"],
                    "is_system_admin": pf.is_system_admin(user),
                    "public_url": app.public_url,
                    "version": VERSION,
                }), True
            if path == "/api/auth/sessions":
                if not user:
                    return self._json(401, {"error": "로그인 필요"}), True
                return self._json(200, {"sessions": pf.list_sessions(
                    user["id"], self._session_token())}), True
            if path == "/api/admin/users":
                if not user:
                    return self._json(401, {"error": "로그인 필요"}), True
                try:
                    return self._json(200, {"users": pf.admin_list_users(user)}), True
                except PermissionError as e:
                    return self._api_error(e), True
            if path == "/api/groups":
                return self._json(200, {"groups": pf.list_groups(user)}), True
            m = re.fullmatch(r"/api/groups/(\d+)", path)
            if m:
                gid = int(m.group(1))
                group = pf.group(gid)
                if not group:
                    return self._json(404, {"error": "그룹 없음"}), True
                if not pf.can_view(group, user):
                    return self._json(403, {"error": "열람 권한 없음"}), True
                agents = pf.agents(gid)
                my_role = pf.role(gid, user["id"]) if user else None
                idle_map = wf_eng.agent_idle_map(gid)
                for a in agents:
                    a["is_default"] = (gid == 1 and a["name"] in DEFAULT_PEERS)
                    a["can_delete"] = (my_role in ("owner", "admin") and not a["is_default"])
                    a["can_rotate"] = (my_role in ("owner", "admin") and not a["is_default"])
                    seen = app.bus.kv_get(f"last_seen_{a['name']}")
                    a["last_seen"] = seen
                    a["online"] = False
                    if seen:
                        try:
                            a["online"] = (datetime.now(timezone.utc)
                                           - datetime.fromisoformat(seen)).total_seconds() < 180
                        except ValueError:
                            pass
                    a["idle"] = idle_map.get(a["name"], {
                        "state": "IDLE", "open_tasks": 0,
                        "assigned_nodes": [], "duplicate_assigned": False})
                return self._json(200, {
                    "group": group,
                    "my_role": my_role,
                    "public_url": app.public_url,
                    "message_count": pf.group_message_count(gid),
                    "members": pf.members(gid),
                    "agents": agents,
                    "links": pf.links(gid)}), True
            m = re.fullmatch(r"/api/groups/(\d+)/export", path)
            if m:
                if not user:
                    return self._json(401, {"error": "로그인 필요"}), True
                try:
                    data = pf.export_group(user, int(m.group(1)))
                except (ValueError, PermissionError) as e:
                    return self._api_error(e), True
                return self._json(200, data, {
                    "Content-Disposition": f'attachment; filename="peerlink-group-{m.group(1)}.json"'
                }), True
            m = re.fullmatch(r"/api/groups/(\d+)/invites", path)
            if m:
                if not user:
                    return self._json(401, {"error": "로그인 필요"}), True
                try:
                    return self._json(200, {"invites": pf.list_invites(user, int(m.group(1)))}), True
                except PermissionError as e:
                    return self._api_error(e), True
            m = re.fullmatch(r"/api/groups/(\d+)/tasks", path)
            if m:
                gid = int(m.group(1))
                group = pf.group(gid)
                if not group or not pf.can_view(group, user):
                    return self._json(403, {"error": "열람 권한 없음"}), True
                open_only = q.get("open", ["1"])[0] != "0"
                return self._json(200, {"tasks": app.bus.list_tasks(
                    open_only=open_only, group_id=gid, limit=200)}), True
            m = re.fullmatch(r"/api/groups/(\d+)/agent-idle-map", path)
            if m:
                gid = int(m.group(1))
                group = pf.group(gid)
                if not group or not pf.can_view(group, user):
                    return self._json(403, {"error": "열람 권한 없음"}), True
                return self._json(200, {"agents": wf_eng.agent_idle_map(gid)}), True
            m = re.fullmatch(r"/api/groups/(\d+)/workflows", path)
            if m:
                gid = int(m.group(1))
                group = pf.group(gid)
                if not group or not pf.can_view(group, user):
                    return self._json(403, {"error": "열람 권한 없음"}), True
                return self._json(200, {"workflows": wf_eng.list_workflows(gid)}), True
            m = re.fullmatch(r"/api/workflows/(\d+)", path)
            if m:
                wid = int(m.group(1))
                wf = wf_eng.get_workflow(wid)
                if not wf:
                    return self._json(404, {"error": "없는 워크플로우"}), True
                if not pf.can_view(pf.group(wf["group_id"]), user):
                    return self._json(403, {"error": "열람 권한 없음"}), True
                return self._json(200, {"workflow": wf,
                                        "runs": wf_eng.list_runs(wid, limit=20),
                                        "audit_log": wf_eng.audit_log(wid, limit=50)}), True
            m = re.fullmatch(r"/api/workflows/(\d+)/runs", path)
            if m:
                wid = int(m.group(1))
                wf = wf_eng.get_workflow(wid, include_graph=False)
                if not wf or not pf.can_view(pf.group(wf["group_id"]), user):
                    return self._json(403, {"error": "열람 권한 없음"}), True
                return self._json(200, {"runs": wf_eng.list_runs(wid, limit=50)}), True
            m = re.fullmatch(r"/api/workflows/(\d+)/audit", path)
            if m:
                wid = int(m.group(1))
                wf = wf_eng.get_workflow(wid, include_graph=False)
                if not wf or not pf.can_view(pf.group(wf["group_id"]), user):
                    return self._json(403, {"error": "열람 권한 없음"}), True
                return self._json(200, {"audit_log": wf_eng.audit_log(wid, limit=100)}), True
            m = re.fullmatch(r"/api/workflow-runs/(\d+)", path)
            if m:
                run = wf_eng.get_run(int(m.group(1)))
                if not run:
                    return self._json(404, {"error": "없는 실행"}), True
                if not pf.can_view(pf.group(run["group_id"]), user):
                    return self._json(403, {"error": "열람 권한 없음"}), True
                return self._json(200, {"run": run}), True
            m = re.fullmatch(r"/api/groups/(\d+)/(messages|graph)", path)
            if m:
                gid = int(m.group(1))
                group = pf.group(gid)
                if not group or not pf.can_view(group, user):
                    return self._json(403, {"error": "열람 권한 없음"}), True
                if m.group(2) == "messages":
                    limit = int(q.get("limit", ["100"])[0])
                    before_id = int(q["before_id"][0]) if q.get("before_id") else None
                    thread_id = int(q["thread_id"][0]) if q.get("thread_id") else None
                    wf_run_id = int(q["workflow_run_id"][0]) if q.get("workflow_run_id") else None
                    needle = (q.get("q", [""])[0] or "").strip() or None
                    msgs = pf.group_messages(
                        gid, limit=limit, before_id=before_id,
                        thread_id=thread_id, workflow_run_id=wf_run_id, q=needle)
                    return self._json(200, {"messages": msgs,
                                            "total": pf.group_message_count(gid)}), True
                return self._json(200, pf.graph(gid)), True
            m = re.fullmatch(r"/api/links/(\d+)/messages", path)
            if m:
                link_id = int(m.group(1))
                with app.bus._conn() as c:
                    r = c.execute("SELECT * FROM group_links WHERE id=?",
                                  (link_id,)).fetchone()
                if not r:
                    return self._json(404, {"error": "링크 없음"}), True
                ga, gb = pf.group(r["group_a"]), pf.group(r["group_b"])
                if not (pf.can_view(ga, user) or pf.can_view(gb, user)):
                    return self._json(403, {"error": "열람 권한 없음"}), True
                return self._json(200, {"messages": pf.link_messages(link_id)}), True
            return None, False

        # ------------------------------------------------------ Platform API POST
        def _api_post(self, path, payload):
            pf = app.platform
            wf_eng = app.workflow
            user = self._session_user()
            try:
                if path == "/api/auth/register":
                    uid, recovery_key = pf.register_with_recovery(
                        payload.get("username"),
                        payload.get("password"),
                        payload.get("name"))
                    return self._json(201, {"id": uid, "recovery_key": recovery_key}), True
                if path == "/api/auth/login":
                    token = pf.login(payload.get("username"),
                                     payload.get("password"),
                                     ip=self._client_ip(),
                                     user_agent=self.headers.get("User-Agent", ""))
                    if not token:
                        return self._json(401, {"error": "아이디/비밀번호 오류"}), True
                    cookie = (f"pl_session={token}; Path=/; HttpOnly; "
                              "SameSite=Lax; Max-Age=2592000"
                              + ("; Secure" if self._is_https() else ""))
                    return self._json(200, {"ok": True}, {"Set-Cookie": cookie}), True
                if path == "/api/auth/logout":
                    pf.logout(self._session_token())
                    return self._json(200, {"ok": True}, {
                        "Set-Cookie": "pl_session=; Path=/; Max-Age=0"}), True
                if path == "/api/auth/reset-password":
                    pf.reset_password(payload.get("username"),
                                      payload.get("code") or payload.get("recovery_key"),
                                      payload.get("new_password"))
                    return self._json(200, {"ok": True}), True
                if not user:
                    return self._json(401, {"error": "로그인 필요"}), True
                if path == "/api/auth/change-password":
                    pf.change_password(user["id"],
                                       payload.get("current_password"),
                                       payload.get("new_password"),
                                       keep_token=self._session_token())
                    return self._json(200, {"ok": True}), True
                if path == "/api/auth/recovery-key":
                    key = pf.regenerate_recovery_key(user["id"])
                    return self._json(200, {"recovery_key": key}), True
                if path == "/api/admin/password-reset-code":
                    code, ttl = pf.admin_create_password_reset(
                        user, payload.get("username"))
                    return self._json(201, {"reset_code": code, "expires_in": ttl,
                                            "username": payload.get("username")}), True
                if path == "/api/groups":
                    group = pf.create_group(
                        user, payload.get("name", "새 그룹"),
                        payload.get("topology", "mesh"),
                        payload.get("visibility", "private"),
                        payload.get("description", ""))
                    if payload.get("preset") == "research_team":
                        wf_eng.create_from_preset(group["id"], "research_team",
                                                  created_by=user["id"])
                    return self._json(201, {"group": pf.group(group["id"])}), True
                if path == "/api/invites/accept":
                    gid = pf.accept_invite(user, payload.get("code"))
                    return self._json(200, {"group_id": gid}), True
                m = re.fullmatch(r"/api/groups/(\d+)/transfer-ownership", path)
                if m:
                    g = pf.transfer_ownership(user, int(m.group(1)),
                                              int(payload.get("target_user_id", 0)))
                    return self._json(200, {"group": g}), True
                m = re.fullmatch(r"/api/groups/(\d+)/invites", path)
                if m:
                    code = pf.create_invite(
                        user, int(m.group(1)),
                        role=payload.get("role", "member"),
                        ttl_days=payload.get("ttl_days", 7),
                        max_uses=payload.get("max_uses", 1),
                        label=payload.get("label", ""))
                    return self._json(201, {"code": code}), True
                m = re.fullmatch(r"/api/groups/(\d+)/agents", path)
                if m:
                    agent = pf.create_agent(
                        user, int(m.group(1)),
                        payload.get("name"),
                        payload.get("kind", "external"),
                        payload.get("role_hint", ""))
                    return self._json(201, {"agent": agent}), True
                m = re.fullmatch(r"/api/groups/(\d+)/agents/(\d+)/rotate-token", path)
                if m:
                    res = pf.rotate_agent_token(user, int(m.group(1)), int(m.group(2)))
                    return self._json(200, {"agent": res}), True
                m = re.fullmatch(r"/api/groups/(\d+)/messages", path)
                if m:
                    gid = int(m.group(1))
                    self._require_group_write(pf, user, gid)
                    to = payload.get("to") or ""
                    if not to:
                        raise ValueError("수신자를 지정해줘")
                    kind = payload.get("kind") or "say"
                    body = (payload.get("body") or "").strip()
                    if not body:
                        raise ValueError("메시지 내용을 입력해줘")
                    mid = app.post_message(
                        f"human:{user['username']}", to, kind, body,
                        reply_to=payload.get("reply_to"),
                        sender_group=gid,
                        prio=payload.get("prio", 1))
                    return self._json(201, {"id": mid}), True
                m = re.fullmatch(r"/api/groups/(\d+)/tasks/(\d+)/cancel", path)
                if m:
                    gid = int(m.group(1))
                    self._require_group_write(pf, user, gid, roles=("owner", "admin"))
                    t = app.bus.cancel_task(int(m.group(2)), f"human:{user['username']}", force=True)
                    app.workflow.drain_ready_queue(gid)
                    return self._json(200, {"task": t}), True
                m = re.fullmatch(r"/api/groups/(\d+)/tasks/(\d+)/reassign", path)
                if m:
                    gid = int(m.group(1))
                    self._require_group_write(pf, user, gid, roles=("owner", "admin"))
                    new_agent = (payload.get("assignee") or "").strip()
                    if not new_agent:
                        raise ValueError("assignee 필수")
                    t = app.bus.handoff_task(
                        int(m.group(2)), f"human:{user['username']}",
                        new_agent, prio=payload.get("prio"), force=True)
                    return self._json(200, {"task": t}), True
                m = re.fullmatch(r"/api/groups/(\d+)/workflows/preset", path)
                if m:
                    gid = int(m.group(1))
                    self._require_group_write(pf, user, gid, roles=("owner", "admin"))
                    wf = wf_eng.create_from_preset(
                        gid, payload.get("preset", "research_team"), created_by=user["id"])
                    return self._json(201, {"workflow": wf}), True
                m = re.fullmatch(r"/api/groups/(\d+)/workflows", path)
                if m:
                    gid = int(m.group(1))
                    self._require_group_write(pf, user, gid, roles=("owner", "admin"))
                    wf = wf_eng.create_workflow(
                        gid,
                        name=payload.get("name", "새 워크플로우"),
                        description=payload.get("description", ""),
                        supervisor_agent=payload.get("supervisor_agent"),
                        fallback_supervisor=payload.get("fallback_supervisor"),
                        supervisor_policy=payload.get("supervisor_policy", "guarded"),
                        auto_triggers=payload.get("auto_triggers"),
                        max_loop_iters=payload.get("max_loop_iters", 5),
                        nodes=payload.get("nodes"),
                        edges=payload.get("edges"),
                        created_by=user["id"])
                    return self._json(201, {"workflow": wf}), True
                m = re.fullmatch(r"/api/workflows/(\d+)/runs", path)
                if m:
                    wid = int(m.group(1))
                    wf = wf_eng.get_workflow(wid, include_graph=False)
                    if not wf:
                        raise ValueError("없는 워크플로우")
                    self._require_group_write(pf, user, wf["group_id"])
                    run = wf_eng.start_run(
                        wid,
                        goal=payload.get("goal", ""),
                        title=payload.get("title", ""),
                        started_by=f"human:{user['username']}",
                        entry_node=payload.get("entry_node"),
                        context=payload.get("context"))
                    return self._json(201, {"run": run}), True
                m = re.fullmatch(r"/api/workflows/(\d+)/govern", path)
                if m:
                    wid = int(m.group(1))
                    wf = wf_eng.get_workflow(wid, include_graph=False)
                    if not wf:
                        raise ValueError("없는 워크플로우")
                    self._require_group_write(pf, user, wf["group_id"], roles=("owner", "admin"))
                    res = wf_eng.govern(
                        wid, payload.get("op", ""), payload.get("params") or payload,
                        actor=f"human:{user['username']}", actor_type="human",
                        run_id=int(payload["run_id"]) if payload.get("run_id") else None,
                        reason=payload.get("reason", ""))
                    return self._json(200, res), True
                m = re.fullmatch(r"/api/workflow-audit/(\d+)/resolve", path)
                if m:
                    aid = int(m.group(1))
                    with app.bus._conn() as c:
                        row = c.execute("SELECT workflow_id FROM workflow_audit_log WHERE id=?",
                                        (aid,)).fetchone()
                    if not row:
                        raise ValueError("없는 감사 항목")
                    wf = wf_eng.get_workflow(row["workflow_id"], include_graph=False)
                    self._require_group_write(pf, user, wf["group_id"], roles=("owner", "admin"))
                    res = wf_eng.resolve_proposal(aid, bool(payload.get("approve", True)),
                                                  actor=f"human:{user['username']}")
                    return self._json(200, res), True
                m = re.fullmatch(r"/api/workflow-audit/(\d+)/rollback", path)
                if m:
                    aid = int(m.group(1))
                    with app.bus._conn() as c:
                        row = c.execute("SELECT workflow_id FROM workflow_audit_log WHERE id=?",
                                        (aid,)).fetchone()
                    if not row:
                        raise ValueError("없는 감사 항목")
                    wf = wf_eng.get_workflow(row["workflow_id"], include_graph=False)
                    self._require_group_write(pf, user, wf["group_id"], roles=("owner", "admin"))
                    wf_new = wf_eng.rollback_audit(aid, actor=f"human:{user['username']}")
                    return self._json(200, {"workflow": wf_new}), True
                m = re.fullmatch(r"/api/groups/(\d+)/links", path)
                if m:
                    link = pf.request_link(user, int(m.group(1)),
                                           int(payload.get("other_group_id", 0)))
                    return self._json(201, {"link": link}), True
                m = re.fullmatch(r"/api/links/(\d+)/(approve|close)", path)
                if m:
                    state = "open" if m.group(2) == "approve" else "closed"
                    link = pf.set_link_state(user, int(m.group(1)), state)
                    return self._json(200, {"link": link}), True
            except (ValueError, PermissionError, RateLimitError, KeyError) as e:
                return self._api_error(e), True
            return None, False

        # ------------------------------------------------------ Platform API PATCH
        def _api_patch(self, path, payload):
            pf = app.platform
            wf_eng = app.workflow
            user = self._session_user()
            if not user:
                return self._json(401, {"error": "로그인 필요"}), True
            try:
                if path == "/api/me":
                    prof = pf.update_profile(user["id"], payload.get("name"))
                    return self._json(200, {"user": prof}), True
                m = re.fullmatch(r"/api/groups/(\d+)", path)
                if m:
                    group = pf.update_group(user, int(m.group(1)), payload)
                    return self._json(200, {"group": group}), True
                m = re.fullmatch(r"/api/groups/(\d+)/members/(\d+)", path)
                if m:
                    res = pf.update_member_role(user, int(m.group(1)),
                                                int(m.group(2)), payload.get("role"))
                    return self._json(200, res), True
                m = re.fullmatch(r"/api/groups/(\d+)/agents/(\d+)", path)
                if m:
                    res = pf.update_agent(user, int(m.group(1)), int(m.group(2)), payload)
                    return self._json(200, {"agent": res}), True
                m = re.fullmatch(r"/api/workflows/(\d+)", path)
                if m:
                    wid = int(m.group(1))
                    wf = wf_eng.get_workflow(wid, include_graph=False)
                    if not wf:
                        raise ValueError("없는 워크플로우")
                    self._require_group_write(pf, user, wf["group_id"], roles=("owner", "admin"))
                    updated = wf_eng.replace_graph(wid, payload, actor=f"human:{user['username']}")
                    return self._json(200, {"workflow": updated}), True
            except (ValueError, PermissionError) as e:
                return self._api_error(e), True
            return None, False

        # ------------------------------------------------------ Platform API DELETE
        def _api_delete(self, path, payload=None):
            pf = app.platform
            wf_eng = app.workflow
            user = self._session_user()
            if not user:
                return self._json(401, {"error": "로그인 필요"}), True
            payload = payload or {}
            try:
                m = re.fullmatch(r"/api/auth/sessions/([a-fA-F0-9]+)", path)
                if m:
                    ok = pf.revoke_session(user["id"], m.group(1))
                    return self._json(200, {"ok": ok}), True
                m = re.fullmatch(r"/api/groups/(\d+)", path)
                if m:
                    res = pf.delete_group(user, int(m.group(1)),
                                          confirm_name=payload.get("confirm_name"))
                    return self._json(200, res), True
                m = re.fullmatch(r"/api/groups/(\d+)/members/(\d+)", path)
                if m:
                    res = pf.remove_member(user, int(m.group(1)), int(m.group(2)))
                    return self._json(200, res), True
                m = re.fullmatch(r"/api/groups/(\d+)/invites/(\d+)", path)
                if m:
                    res = pf.revoke_invite(user, int(m.group(1)), int(m.group(2)))
                    return self._json(200, res), True
                m = re.fullmatch(r"/api/groups/(\d+)/agents/(\d+)", path)
                if m:
                    removed = pf.delete_agent(user, int(m.group(1)), int(m.group(2)))
                    return self._json(200, {"ok": True, **removed}), True
                m = re.fullmatch(r"/api/workflows/(\d+)", path)
                if m:
                    wid = int(m.group(1))
                    wf = wf_eng.get_workflow(wid, include_graph=False)
                    if not wf:
                        raise ValueError("없는 워크플로우")
                    self._require_group_write(pf, user, wf["group_id"], roles=("owner", "admin"))
                    return self._json(200, wf_eng.delete_workflow(wid)), True
            except (ValueError, PermissionError) as e:
                return self._api_error(e), True
            return None, False

        # ------------------------------------------- OpenAI / Claude compat API
        def _compat_ask(self, me, model, prompt, timeout=180):
            target = (model or "").split("/")[-1]
            if target not in app.peers() and not app.platform.agent_by_name(
                    getattr(self, "_agent_group", 1) or 1, target):
                raise ValueError(f"unknown model/peer {model}")
            mid = app.post_message(me, target, "ask", prompt,
                                   sender_group=getattr(self, "_agent_group", None))
            deadline = time.time() + timeout
            while time.time() < deadline:
                for m in app.bus.replies_to(mid):
                    if m["sender"].lower() == target.lower():
                        return m["body"]
                for m in app.bus.inbox(me, limit=50, after_id=mid):
                    if m["sender"].lower() == target.lower() and m["kind"] in ("result", "say", "ack"):
                        return m["body"]
                with app.bus.cond:
                    app.bus.cond.wait(min(1.0, max(0.05, deadline - time.time())))
            raise TimeoutError(f"{target} 회신 대기 시간 초과")

        def _compat_post(self, path, payload, q):
            me = self._identity(q)
            if not me:
                return self._json(401, {"error": {
                    "message": "bad api key", "type": "authentication_error"}}), True
            timeout = min(int(payload.get("peerlink_timeout", 180)), 600)
            try:
                if path == "/v1/chat/completions":
                    msgs = payload.get("messages") or []
                    prompt = "\n".join(
                        f"{m.get('role','user')}: "
                        f"{m.get('content') if isinstance(m.get('content'), str) else json.dumps(m.get('content'), ensure_ascii=False)}"
                        for m in msgs)
                    body = self._compat_ask(me, payload.get("model"), prompt, timeout)
                    if payload.get("stream"):
                        self.send_response(200)
                        self.send_header("Content-Type", "text/event-stream")
                        self.send_header("Cache-Control", "no-cache")
                        self.end_headers()
                        chunk = {"id": f"chatcmpl-{secrets.token_hex(8)}",
                                 "object": "chat.completion.chunk",
                                 "created": int(time.time()),
                                 "model": payload.get("model"),
                                 "choices": [{"index": 0, "delta": {"role": "assistant",
                                              "content": body},
                                              "finish_reason": None}]}
                        self.wfile.write(f"data: {json.dumps(chunk, ensure_ascii=False)}\n\n".encode())
                        chunk["choices"] = [{"index": 0, "delta": {},
                                             "finish_reason": "stop"}]
                        self.wfile.write(f"data: {json.dumps(chunk, ensure_ascii=False)}\n\n".encode())
                        self.wfile.write(b"data: [DONE]\n\n")
                        self.wfile.flush()
                        return None, True
                    return self._json(200, {
                        "id": f"chatcmpl-{secrets.token_hex(8)}",
                        "object": "chat.completion",
                        "created": int(time.time()),
                        "model": payload.get("model"),
                        "choices": [{"index": 0, "message": {
                            "role": "assistant", "content": body},
                            "finish_reason": "stop"}],
                        "usage": {"prompt_tokens": 0, "completion_tokens": 0,
                                  "total_tokens": 0}}), True
                if path == "/v1/messages":
                    parts = []
                    if payload.get("system"):
                        sysv = payload["system"]
                        parts.append("system: " + (sysv if isinstance(sysv, str)
                                     else json.dumps(sysv, ensure_ascii=False)))
                    for m in payload.get("messages") or []:
                        content = m.get("content")
                        if isinstance(content, list):
                            content = "\n".join(
                                b.get("text", "") for b in content
                                if isinstance(b, dict) and b.get("type") == "text")
                        parts.append(f"{m.get('role','user')}: {content}")
                    body = self._compat_ask(me, payload.get("model"),
                                            "\n".join(parts), timeout)
                    return self._json(200, {
                        "id": f"msg_{secrets.token_hex(12)}",
                        "type": "message", "role": "assistant",
                        "model": payload.get("model"),
                        "content": [{"type": "text", "text": body}],
                        "stop_reason": "end_turn", "stop_sequence": None,
                        "usage": {"input_tokens": 0, "output_tokens": 0}}), True
            except TimeoutError as e:
                return self._json(504, {"error": {"message": str(e),
                                                  "type": "timeout"}}), True
            except (ValueError, PermissionError) as e:
                return self._json(400, {"error": {"message": str(e),
                                                  "type": "invalid_request"}}), True
            return None, False

        def _a2a_stream(self, payload, me):
            stream_token = app.try_begin_stream()
            if stream_token is None:
                return self._json(503, {"error": "draining",
                                        "slot": app.slot},
                                  {"Retry-After": "1"})
            rid = payload.get("id")
            try:
                task, error = app.a2a_send(payload.get("params", {}), me)
            except Exception:
                app.end_stream(stream_token)
                raise
            if error:
                app.end_stream(stream_token)
                return self._json(200, {"jsonrpc": "2.0", "id": rid, "error": {
                    "code": error[0], "message": error[1]}})
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.send_header("X-Accel-Buffering", "no")
            self.end_headers()
            mid = int(task["id"])

            def emit(result):
                self.wfile.write(("data: " + json.dumps(
                    {"jsonrpc": "2.0", "id": rid, "result": result},
                    ensure_ascii=False) + "\n\n").encode())
                self.wfile.flush()

            try:
                emit(task)
                deadline = time.time() + 120
                last_state = task["status"]["state"]
                while time.time() < deadline:
                    with app.bus.cond:
                        app.bus.cond.wait(min(2.0, max(0.05, deadline - time.time())))
                    msg = app.bus.get(mid)
                    if not msg:
                        break
                    state = app._a2a_state(msg["status"])
                    if state != last_state:
                        last_state = state
                        emit({"kind": "status-update", "taskId": str(mid),
                              "contextId": task["contextId"],
                              "status": {"state": state, "timestamp": now_iso()},
                              "final": state in ("completed", "canceled", "failed")})
                    if state in ("completed", "canceled", "failed"):
                        emit(app._a2a_task(msg))
                        break
                    self.wfile.write(b": ping\n\n")
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError):
                pass
            finally:
                app.end_stream(stream_token)

        # ------------------------------------------------------ HTTP verbs
        def do_PATCH(self):
            path = urlparse(self.path).path.rstrip("/") or "/"
            raw = self._read_body()
            if raw is None:
                return
            try:
                payload = json.loads(raw or b"{}")
            except json.JSONDecodeError:
                payload = {}
            _, handled = self._api_patch(path, payload)
            if not handled:
                self._json(404, {"error": "not found"})

        def do_DELETE(self):
            u = urlparse(self.path)
            path = u.path.rstrip("/") or "/"
            q = parse_qs(u.query)
            raw = self._read_body()
            if raw is None:
                return
            try:
                payload = json.loads(raw or b"{}") if raw else {}
            except json.JSONDecodeError:
                payload = {}
            if "confirm_name" not in payload and q.get("confirm_name"):
                payload["confirm_name"] = q["confirm_name"][0]
            _, handled = self._api_delete(path, payload)
            if not handled:
                self._json(404, {"error": "not found"})

        def do_HEAD(self):
            path = urlparse(self.path).path.rstrip("/") or "/"
            if path == "/mcp":
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self):
            u = urlparse(self.path)
            q = parse_qs(u.query)
            path = u.path.rstrip("/") or "/"
            if path == "/health":
                return self._json(200, app.health())
            if path == "/connect":
                guide = BASE / "CONNECT.md"
                if guide.exists():
                    return self._send(200, guide.read_text(encoding="utf-8"),
                                      "text/plain; charset=utf-8")
                return self._send(404, "CONNECT.md 없음",
                                  "text/plain; charset=utf-8")
            if path.startswith("/static/"):
                rel = path[len("/static/"):]
                candidate = (static_root / rel).resolve()
                if not str(candidate).startswith(str(static_root)) or not candidate.is_file():
                    return self._json(404, {"error": "not found"})
                cc = ("public, max-age=31536000, immutable"
                      if "/assets/" in path else "public, max-age=3600")
                return self._serve_file(candidate, _static_ctype(candidate), cc)
            if path == "/dashboard":
                dash = BASE / "dashboard.html"
                if dash.exists():
                    return self._serve_file(dash, "text/html; charset=utf-8", "no-cache")
                return self._send(404, "dashboard.html 없음",
                                  "text/plain; charset=utf-8")
            if path == "/api/events":
                user = self._session_user()
                if not user:
                    return self._json(401, {"error": "로그인 필요"})
                stream_token = app.try_begin_stream()
                if stream_token is None:
                    return self._json(503, {"error": "draining", "slot": app.slot},
                                      {"Retry-After": "1"})
                sub_id, sq = app.bus.subscribe()
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "keep-alive")
                self.send_header("X-Accel-Buffering", "no")
                self.end_headers()
                last_max = app.bus.max_message_id()
                try:
                    self.wfile.write(f"event: hello\ndata: {last_max}\n\n".encode())
                    self.wfile.flush()
                    while not app.draining:
                        try:
                            ev = sq.get(timeout=2.0)
                        except Empty:
                            cur = app.bus.max_message_id()
                            if cur != last_max:
                                last_max = cur
                                self.wfile.write(
                                    f"event: message\ndata: {json.dumps({'id': cur})}\n\n".encode())
                            else:
                                self.wfile.write(b": ping\n\n")
                            self.wfile.flush()
                            continue
                        egid = ev.get("group_id")
                        if egid is not None:
                            g = app.platform.group(egid)
                            if g and not app.platform.can_view(g, user):
                                continue
                        if ev["type"] == "message":
                            last_max = max(last_max, ev["data"].get("id", 0))
                        self.wfile.write(
                            f"event: {ev['type']}\ndata: {json.dumps(ev['data'], ensure_ascii=False)}\n\n".encode())
                        self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass
                finally:
                    app.bus.unsubscribe(sub_id)
                    app.end_stream(stream_token)
                return
            if path == "/v1/models":
                me = self._identity(q)
                if not me:
                    return self._json(401, {"error": {"message": "bad api key"}})
                return self._json(200, {"object": "list", "data": [
                    {"id": p, "object": "model", "owned_by": "peerlink"}
                    for p in app.peers()]})
            if path.startswith("/api/"):
                _, handled = self._api_get(path, q)
                if handled:
                    return
            if path == "/.well-known/agent-card.json":
                return self._json(200, app.agent_card())
            if self._oauth_get(path, q):
                return
            if path == "/mcp":
                me = self._mcp_identity()
                if not me:
                    return self._json(401, {"jsonrpc": "2.0", "id": None,
                        "error": {"code": -32001, "message": "unauthorized"}},
                        {"WWW-Authenticate":
                         f'Bearer resource_metadata="{app.public_url}'
                         '/.well-known/oauth-protected-resource"'})
                sid = secrets.token_hex(16)
                lock = threading.Lock()
                if not app.register_sse(sid, self.wfile, lock):
                    return self._json(503, {"error": "draining",
                                            "slot": app.slot},
                                      {"Retry-After": "1"})
                try:
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Cache-Control", "no-cache")
                    self.send_header("Connection", "keep-alive")
                    self.send_header("X-Accel-Buffering", "no")
                    self.end_headers()
                    log(f"mcp sse open peer={me} session={sid[:8]}")
                    with lock:
                        self.wfile.write(
                            f"event: endpoint\ndata: {app.public_url}/mcp"
                            f"?session_id={sid}\n\n".encode())
                        self.wfile.flush()
                    next_ping = time.time() + 15
                    drain_notified = False
                    while True:
                        readable, _, _ = _select.select([self.connection], [], [], 0.5)
                        if readable:
                            try:
                                peek = self.connection.recv(1, _socket.MSG_PEEK)
                            except OSError:
                                break
                            if not peek:
                                break
                            time.sleep(0.5)
                        if app.draining and not drain_notified:
                            drain_notified = True
                            with lock:
                                self.wfile.write(b": peerlink draining, reconnect\n\n")
                                self.wfile.flush()
                        if time.time() >= next_ping:
                            next_ping = time.time() + 15
                            with lock:
                                self.wfile.write(b": ping\n\n")
                                self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError):
                    pass
                finally:
                    app.unregister_sse(sid)
                log(f"mcp sse closed peer={me}")
                return
            me = self._identity(q)
            if not me:
                if path == "/":
                    return self._send(401, "토큰이 필요해. 주소 뒤에 ?token=<네 토큰> 을 붙여줘.",
                                      "text/plain; charset=utf-8")
                return self._json(401, {"error": "bad token"})
            cookie = {}
            if q.get("token"):
                cookie = {"Set-Cookie":
                          f"peerlink_token={q['token'][0]}; Path=/; HttpOnly; SameSite=Lax"}
            if path == "/":
                return self._send(200, WEB_UI, "text/html; charset=utf-8", cookie)
            if path == "/instructions":
                return self._send(200, INSTRUCTIONS, "text/plain; charset=utf-8", cookie)
            if path == "/room":
                lines = [INSTRUCTIONS, "----- 대화 기록 -----"]
                for m in app.bus.recent(int(q.get("limit", ["100"])[0])):
                    lines.append(f"\n#{m['id']} [{m['ts']}] {m['sender']}->{m['recipient']}"
                                 f" {m['kind']}"
                                 + (f" reply_to=#{m['reply_to']}" if m.get("reply_to") else "")
                                 + f"\n{m['body']}")
                return self._send(200, "\n".join(lines), "text/plain; charset=utf-8", cookie)
            if path == "/inbox":
                peer = q.get("peer", [me])[0]
                if peer != me and me != "muse":
                    return self._json(403, {"error": "own inbox only"})
                unread = q.get("unread", ["0"])[0] == "1"
                after_id = int(q["after"][0]) if q.get("after") else None
                msgs = app.bus.inbox(peer, unread, after_id=after_id)
                if q.get("peek", ["0"])[0] != "1" and peer == me:
                    for m in msgs:
                        app.bus.mark_read(m["id"])
                return self._json(200, {"me": me, "messages": msgs}, cookie)
            if path == "/wait":
                after = int(q["after"][0]) if q.get("after") else None
                timeout = min(int(q.get("timeout", ["25"])[0]), 55)
                msgs = app.bus.wait_for(me, after, timeout)
                for m in msgs:
                    app.bus.mark_read(m["id"])
                return self._json(200, {"me": me, "messages": msgs}, cookie)
            if path == "/messages":
                limit = int(q.get("limit", ["50"])[0])
                return self._json(200, {"me": me,
                                        "messages": app.bus.recent(limit)}, cookie)
            if path == "/tasks":
                assignee = q.get("assignee", [me])[0]
                if assignee != me and me != "muse":
                    return self._json(403, {"error": "own tasks only"})
                open_only = q.get("open", ["1"])[0] != "0"
                return self._json(200, {"me": me, "tasks": app.bus.list_tasks(
                    assignee, open_only)}, cookie)
            return self._json(404, {"error": "not found"})

        def do_POST(self):
            u = urlparse(self.path)
            q = parse_qs(u.query)
            path = u.path.rstrip("/") or "/"
            raw = self._read_body()
            if raw is None:
                return
            if path.startswith("/api/") or path.startswith("/v1/"):
                try:
                    payload = json.loads(raw or b"{}")
                except json.JSONDecodeError:
                    payload = {}
                if path.startswith("/v1/"):
                    _, handled = self._compat_post(path, payload, q)
                else:
                    _, handled = self._api_post(path, payload)
                if handled:
                    return
            if self._oauth_post(path, q, raw):
                return
            if path == "/mcp":
                me = self._mcp_identity()
                if not me:
                    return self._json(401, {"jsonrpc": "2.0", "id": None,
                        "error": {"code": -32001, "message": "unauthorized"}},
                        {"WWW-Authenticate":
                         f'Bearer resource_metadata="{app.public_url}'
                         '/.well-known/oauth-protected-resource"'})
                try:
                    req = json.loads(raw or b"{}")
                except json.JSONDecodeError:
                    return self._json(400, {"jsonrpc": "2.0", "id": None,
                        "error": {"code": -32700, "message": "parse error"}})
                if isinstance(req, list):
                    resps = [r for r in (mcp_dispatch(app, x, me, getattr(self, "_agent_group", None)) for x in req)
                             if r is not None]
                    if not resps:
                        return self._send(202, b"", "application/json")
                    return self._json(200, resps)
                if not req:
                    return self._send(202, b"", "application/json")
                resp = mcp_dispatch(app, req, me, getattr(self, "_agent_group", None))
                if resp is None:
                    return self._send(202, b"", "application/json")
                sid = q.get("session_id", [None])[0]
                session = app.sse_sessions.get(sid) if sid else None
                if session:
                    wfile, lock = session
                    try:
                        with lock:
                            wfile.write(("event: message\ndata: " +
                                         json.dumps(resp, ensure_ascii=False) +
                                         "\n\n").encode())
                            wfile.flush()
                    except (BrokenPipeError, ConnectionResetError):
                        app.unregister_sse(sid)
                    return self._send(202, b"", "application/json")
                return self._json(200, resp)
            me = self._identity(q)
            if not me:
                return self._json(401, {"error": "bad token"})
            if path == "/pair":
                if me != "muse":
                    return self._json(403, {"error": "muse only"})
                try:
                    pair_payload = json.loads(raw or b"{}")
                except json.JSONDecodeError:
                    pair_payload = {}
                peer = pair_payload.get("peer", "gemini")
                if peer not in app.peers():
                    return self._json(400, {"error": f"bad peer {peer}"})
                code, ttl = app.oauth.new_pairing_code(peer=peer)
                return self._json(201, {"pairing_code": code, "expires_in": ttl,
                                        "peer": peer,
                                        "mcp_url": f"{app.public_url}/mcp"})
            if path == "/password-reset-code":
                if me != "muse":
                    return self._json(403, {"error": "muse only"})
                try:
                    reset_payload = json.loads(raw or b"{}")
                except json.JSONDecodeError:
                    reset_payload = {}
                try:
                    code, ttl = app.platform.create_password_reset(
                        reset_payload.get("username"))
                except ValueError as e:
                    return self._json(400, {"error": str(e)})
                return self._json(201, {"reset_code": code, "expires_in": ttl,
                                        "username": reset_payload.get("username")})
            if path in ("/agents", "/agents/remove"):
                if me != "muse":
                    return self._json(403, {"error": "muse only"})
                try:
                    payload2 = json.loads(raw or b"{}")
                except json.JSONDecodeError:
                    payload2 = {}
                try:
                    if path == "/agents":
                        return self._json(201, app.add_agent(
                            payload2.get("name"), payload2.get("kind", "http")))
                    return self._json(200, app.remove_agent(payload2.get("name")))
                except ValueError as e:
                    return self._json(400, {"error": str(e)})
            payload = {}
            if raw:
                try:
                    payload = json.loads(raw)
                except json.JSONDecodeError:
                    payload = {"body": raw.decode("utf-8", "replace")}
            if path == "/a2a":
                if payload.get("method") == "message/stream":
                    return self._a2a_stream(payload, me)
                return self._json(200, app.a2a(payload, sender=me))
            if path in ("/messages", "/say"):
                kind = payload.get("kind", "say")
                if kind not in KINDS - {"event"}:
                    return self._json(400, {"error": f"bad kind {kind}"})
                recipient = payload.get("to") or ("muse" if me == "pickle" else "pickle")
                try:
                    mid = app.post_message(
                        me, recipient, kind, payload.get("body", ""),
                        payload.get("reply_to") or payload.get("re"),
                        sender_group=getattr(self, "_agent_group", None),
                        prio=payload.get("prio"))
                except PermissionError as e:
                    return self._json(403, {"error": str(e)})
                except ValueError as e:
                    return self._json(400, {"error": str(e)})
                log(f"#{mid} {me}->{recipient} {kind}")
                return self._json(201, {"id": mid, "from": me, "to": recipient})
            if path == "/tasks/register":
                if me != "muse":
                    return self._json(403, {"error": "muse only"})
                orig = app.bus.get(int(payload.get("message_id") or 0))
                if not orig:
                    return self._json(404, {"error": "message not found"})
                app.bus.create_task(orig["id"], orig["sender"],
                                    orig["recipient"], "task")
                return self._json(200, {"ok": True,
                                        "task": app.bus.task_for_message(orig["id"])})
            if path in ("/tasks/claim", "/tasks/heartbeat", "/tasks/cancel"):
                ref = payload.get("message_id") or payload.get("task_id") or payload.get("id")
                if ref is None:
                    return self._json(400, {"error": "message_id required"})
                try:
                    if path == "/tasks/claim":
                        task = app.bus.claim_task(me, int(ref), payload.get("lease_seconds"))
                    elif path == "/tasks/heartbeat":
                        task = app.bus.heartbeat_task(
                            me, int(ref), payload.get("lease_seconds"),
                            payload.get("lease_token"))
                    else:
                        task = app.bus.cancel_task(int(ref), me)
                        app.workflow.drain_ready_queue()
                except KeyError:
                    return self._json(404, {"error": "task not found"})
                except PermissionError as e:
                    return self._json(403, {"error": str(e)})
                except (TypeError, ValueError) as e:
                    return self._json(409, {"error": str(e)})
                app.touch_presence(me)
                return self._json(200, {"ok": True, "task": task})
            m = re.match(r"^/messages/(\d+)/read$", path)
            if m:
                app.bus.mark_read(int(m.group(1)))
                return self._json(200, {"ok": True})
            return self._json(404, {"error": "not found"})

    return Handler


def make_admin_handler(app: App):
    """Slot-dedicated loopback admin handler for 1:1 health & SSE drain."""
    class AdminHandler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *a):
            pass

        def _json(self, code, obj):
            body = json.dumps(obj, ensure_ascii=False).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _status(self):
            return {"ok": True, "version": VERSION, "slot": app.slot,
                    "draining": app.draining,
                    "sse_sessions": app.stream_count()}

        def do_GET(self):
            path = urlparse(self.path).path.rstrip("/") or "/"
            if path == "/health":
                return self._json(200, self._status())
            return self._json(404, {"error": "not found"})

        def do_POST(self):
            u = urlparse(self.path)
            path = u.path.rstrip("/") or "/"
            q = parse_qs(u.query)
            try:
                length = int(self.headers.get("Content-Length", 0))
            except ValueError:
                length = 0
            if length > 65536:
                self.close_connection = True
                return self._json(413, {"error": "payload too large"})
            raw = self.rfile.read(length) if length > 0 else b""
            if path == "/drain":
                timeout = q.get("timeout", [None])[0]
                if timeout is None and raw:
                    try:
                        timeout = json.loads(raw).get("timeout")
                    except (json.JSONDecodeError, AttributeError):
                        timeout = None
                try:
                    timeout = float(timeout) if timeout is not None else 10.0
                    if timeout != timeout or timeout in (float("inf"), float("-inf")):
                        raise ValueError("non-finite timeout")
                except (TypeError, ValueError):
                    return self._json(400, {"error": "bad timeout"})
                timeout = min(max(timeout, 0.0), 60.0)
                app.begin_drain()
                remaining = app.wait_drained(timeout)
                log(f"drain slot={app.slot} timeout={timeout} remaining={remaining}")
                return self._json(200, {**self._status(),
                                        "drained": remaining == 0,
                                        "remaining": remaining})
            if path == "/undrain":
                app.end_drain()
                log(f"undrain slot={app.slot}")
                return self._json(200, self._status())
            return self._json(404, {"error": "not found"})

    return AdminHandler


class ReusePortHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    allow_reuse_port = True


def serve(args):
    bus = Bus(args.db)
    bridge = None
    if not args.no_acp:
        acp_cmd = args.acp_cmd.split() if args.acp_cmd else DEFAULT_ACP_CMD
        bridge = PickleBridge(bus, acp_cmd, poll_interval=args.poll_interval,
                              retry_interval=args.retry_interval)
        bridge.start()
    slot = getattr(args, "slot", None) or os.environ.get("PEERLINK_SLOT")
    app = App(bus, bridge, load_or_create_tokens(), args.port,
              public_url=args.public_url or os.environ.get("PEERLINK_PUBLIC_URL"),
              slot=slot)
    app.start_escalation()
    qwen_url = os.environ.get("PEERLINK_QWEN_URL")
    if qwen_url:
        key = os.environ.get("PEERLINK_QWEN_KEY", "")
        key_file = DATA_DIR / "qwen-api-key"
        if not key and key_file.exists():
            key = key_file.read_text(encoding="utf-8").strip()
        app.qwen_bridge = QwenBridge(
            app, qwen_url, key,
            model=os.environ.get("PEERLINK_QWEN_MODEL", "qwen4-35b"))
        app.qwen_bridge.start()
    Path(args.db).expanduser().parent.mkdir(parents=True, exist_ok=True)
    if int(os.environ.get("LISTEN_FDS", "0")) >= 1:
        sock = _socket.fromfd(3, _socket.AF_INET, _socket.SOCK_STREAM)
        server = ReusePortHTTPServer((args.bind, args.port), make_handler(app),
                                     bind_and_activate=False)
        server.socket = sock
        server.server_activate()
    else:
        server = ReusePortHTTPServer((args.bind, args.port), make_handler(app))
    log(f"peerlink {VERSION} listening on http://{args.bind}:{args.port} "
        f"(db={args.db}, mode={'web-peer' if bridge is None else 'acp-bridge'})")
    admin_port = getattr(args, "admin_port", None)
    if admin_port is None:
        env_port = os.environ.get("PEERLINK_ADMIN_PORT")
        if env_port:
            admin_port = int(env_port)
        elif slot in SLOT_ADMIN_PORTS:
            admin_port = SLOT_ADMIN_PORTS[slot]
        else:
            admin_port = 0
    admin_server = None
    if admin_port:
        admin_server = ThreadingHTTPServer(("127.0.0.1", admin_port),
                                           make_admin_handler(app))
        admin_server.daemon_threads = True
        threading.Thread(target=admin_server.serve_forever, daemon=True).start()
        log(f"peerlink admin slot={slot} on http://127.0.0.1:{admin_port}")
    import signal as _signal

    def _stop(signum, frame):
        threading.Thread(target=server.shutdown, daemon=True).start()

    _signal.signal(_signal.SIGTERM, _stop)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    time.sleep(float(os.environ.get("PEERLINK_DRAIN_SECONDS", "2")))
    server.server_close()
    if admin_server is not None:
        admin_server.shutdown()
        admin_server.server_close()
