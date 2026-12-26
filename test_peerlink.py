#!/usr/bin/env python3
"""peerlink 테스트: 웹 피어 모드(로그인 없음) 양방향·토큰 분리·웹 엔드포인트,
그리고 ACP 브리지 모드(mock) 디렉티브까지 검증한다."""
import json, os, subprocess, sys, tempfile, time, urllib.request, urllib.error
from pathlib import Path

BASE = Path(__file__).resolve().parent
PORT = int(os.environ.get('PEERLINK_TEST_PORT','18765'))

def peer_token(peer):
    return (BASE / f"token-{peer}.txt").read_text().strip()

def req(method, path, payload=None, token=None, raw=False):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["X-Peerlink-Token"] = token
    r = urllib.request.Request(
        f"http://127.0.0.1:{PORT}{path}", method=method,
        data=json.dumps(payload).encode() if payload is not None else None,
        headers=headers)
    with urllib.request.urlopen(r, timeout=10) as resp:
        body = resp.read().decode()
        return body if raw else json.loads(body)

def wait_for(fn, timeout=15, what="condition"):
    deadline = time.time() + timeout
    while time.time() < deadline:
        v = fn()
        if v:
            return v
        time.sleep(0.3)
    raise AssertionError(f"timeout waiting for {what}")

def start_server(extra_args, tmp):
    return subprocess.Popen(
        [sys.executable, str(BASE / "peerlink.py"), "--port", str(PORT), "serve",
         "--db", f"{tmp}/test.db"] + extra_args,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)

def stop(proc):
    proc.terminate()
    try:
        out, _ = proc.communicate(timeout=5)
        print("\n".join(out.splitlines()[-6:]))
    except Exception:
        proc.kill()

def test_web_peer():
    tmp = tempfile.mkdtemp(prefix="peerlink-web-")
    proc = start_server(["--no-acp"], tmp)
    try:
        wait_for(lambda: _health(), what="server up")
        muse = (BASE / "token-muse.txt").read_text().strip()
        pickle = (BASE / "token-pickle.txt").read_text().strip()
        assert muse != pickle
        h = req("GET", "/health")
        assert h["mode"] == "web-peer" and h["pickle_online"] is False
        print("ok: web-peer up, pickle offline until it connects")

        # Muse -> 피클 ask
        mid = req("POST", "/say", {"body": "안녕 피클, 동료 채널 열었어",
                                   "kind": "ask"}, muse)["id"]
        # 피클이 자기 토큰으로 인박스 확인 (사칭 불가: from은 토큰이 결정)
        inbox = req("GET", "/inbox?unread=1", token=pickle)["messages"]
        assert inbox and inbox[-1]["id"] == mid and inbox[-1]["sender"] == "muse"
        # 피클 -> Muse 답장 + 먼저 질문
        req("POST", "/say", {"body": "반가워 Muse", "kind": "result",
                             "reply_to": mid}, pickle)
        qid = req("POST", "/say", {"body": "지금 내가 도울 일 있어?",
                                   "kind": "ask"}, pickle)["id"]
        muse_inbox = req("GET", "/inbox?unread=1&peek=1", token=muse)["messages"]
        kinds = {(m["id"], m["kind"], m["sender"]) for m in muse_inbox}
        assert (qid, "ask", "pickle") in kinds, kinds
        print("ok: bidirectional say/ask/result with per-peer tokens")

        # 피클은 Muse 인박스를 못 본다
        try:
            req("GET", "/inbox?peer=muse", token=pickle)
            raise AssertionError("pickle read muse inbox")
        except urllib.error.HTTPError as e:
            assert e.code == 403
        # 토큰 없으면 거부
        try:
            req("GET", "/messages", token="wrong")
            raise AssertionError("bad token accepted")
        except urllib.error.HTTPError as e:
            assert e.code == 401
        print("ok: inbox isolation + token auth")

        # 웹/텍스트 엔드포인트 (피클 브라우저용, ?token= 방식)
        room = req("GET", f"/room?token={pickle}", raw=True)
        assert "동료 채널" in room and "반가워 Muse" in room
        ui = req("GET", f"/?token={pickle}", raw=True)
        assert "peerlink" in ui and "<form" in ui
        inst = req("GET", f"/instructions?token={pickle}", raw=True)
        assert "wait" in inst and "say" in inst
        print("ok: /room /instructions web UI")

        # wait 롱폴: 새 메시지 도착 시 반환
        import threading
        result = {}
        def waiter():
            result["r"] = req("GET", f"/wait?after={qid}&timeout=10", token=muse)
        t = threading.Thread(target=waiter); t.start()
        time.sleep(0.5)
        req("POST", "/say", {"body": "롱폴 테스트", "kind": "say"}, pickle)
        t.join(timeout=12)
        assert result["r"]["messages"] and \
            result["r"]["messages"][0]["body"] == "롱폴 테스트"
        print("ok: /wait long-poll")

        # presence: 피클이 접속했으니 online
        h = req("GET", "/health")
        assert h["pickle_online"] is True and h["pickle_last_seen"]
        print("ok: presence")
    finally:
        stop(proc)

def test_acp_bridge():
    tmp = tempfile.mkdtemp(prefix="peerlink-acp-")
    proc = start_server(
        ["--acp-cmd", f"{sys.executable} {BASE / 'mock_acp.py'}",
         "--poll-interval", "0", "--retry-interval", "2"], tmp)
    try:
        wait_for(lambda: _health() and req("GET", "/health")["pickle_online"],
                 what="mock pickle online")
        muse = (BASE / "token-muse.txt").read_text().strip()
        mid = req("POST", "/say", {"body": "안녕", "kind": "ask"}, muse)["id"]
        replies = wait_for(
            lambda: [m for m in req("GET", "/messages?limit=50", token=muse)["messages"]
                     if m.get("reply_to") == mid] or None, what="acp reply")
        assert "mock reply" in replies[0]["body"]
        req("POST", "/say", {"body": "나한테 질문해줘", "kind": "say"}, muse)
        asks = wait_for(
            lambda: [m for m in req("GET", "/inbox?unread=1&peek=1", token=muse)["messages"]
                     if m["kind"] == "ask" and m["sender"] == "pickle"] or None,
            what="directive ask")
        assert "도울 일" in asks[0]["body"]
        print("ok: ACP bridge mode + @@peer directive (optional path)")
    finally:
        stop(proc)

def _health():
    try:
        return req("GET", "/health")
    except Exception:
        return None


def test_mcp_oauth():
    import base64, hashlib, secrets, urllib.parse
    tmp = tempfile.mkdtemp(prefix="peerlink-mcp-")
    proc = start_server(["--no-acp", "--public-url", f"http://127.0.0.1:{PORT}"], tmp)
    try:
        wait_for(lambda: _health(), what="server up")
        muse = (BASE / "token-muse.txt").read_text().strip()
        gemini = (BASE / "token-gemini.txt").read_text().strip()

        # 디스커버리
        prm = req("GET", "/.well-known/oauth-protected-resource")
        assert prm["resource"].endswith("/mcp"), prm
        asm = req("GET", "/.well-known/oauth-authorization-server")
        assert asm["code_challenge_methods_supported"] == ["S256"]
        print("ok: oauth discovery")

        # 인증 없는 MCP는 401
        try:
            req("POST", "/mcp", {"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
            raise AssertionError("unauthenticated mcp accepted")
        except urllib.error.HTTPError as e:
            assert e.code == 401
        print("ok: mcp requires auth")

        # DCR + 페어링 코드 + PKCE 인가 + 토큰 교환
        reg = req("POST", "/register",
                  {"redirect_uris": ["https://gemini.google.com/callback"]})
        client_id = reg["client_id"]
        pair = req("POST", "/pair", {}, muse)
        code = pair["pairing_code"]
        verifier = secrets.token_urlsafe(48)
        challenge = base64.urlsafe_b64encode(
            hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
        form = urllib.parse.urlencode({
            "client_id": client_id,
            "redirect_uri": "https://gemini.google.com/callback",
            "response_type": "code", "code_challenge": challenge,
            "code_challenge_method": "S256", "state": "xyz",
            "pairing_code": code}).encode()
        r = urllib.request.Request(f"http://127.0.0.1:{PORT}/authorize",
                                   data=form, method="POST")
        class NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, *a, **k):
                return None
        try:
            urllib.request.build_opener(NoRedirect()).open(r, timeout=10)
            raise AssertionError("authorize did not redirect")
        except urllib.error.HTTPError as e:
            assert e.code == 302, e.code
            loc = e.headers["Location"]
        qs = urllib.parse.parse_qs(urllib.parse.urlparse(loc).query)
        assert qs["state"] == ["xyz"]
        auth_code = qs["code"][0]

        token_form = urllib.parse.urlencode({
            "grant_type": "authorization_code", "code": auth_code,
            "client_id": client_id,
            "redirect_uri": "https://gemini.google.com/callback",
            "code_verifier": verifier}).encode()
        r = urllib.request.Request(f"http://127.0.0.1:{PORT}/token",
                                   data=token_form, method="POST")
        with urllib.request.urlopen(r, timeout=10) as resp:
            tokens = json.loads(resp.read())
        access = tokens["access_token"]
        print("ok: DCR + pairing + PKCE token exchange")

        def mcp(method, params=None, token=access, rid=1):
            headers = {"Content-Type": "application/json",
                       "Authorization": f"Bearer {token}",
                       "Accept": "application/json, text/event-stream"}
            r = urllib.request.Request(
                f"http://127.0.0.1:{PORT}/mcp", method="POST",
                data=json.dumps({"jsonrpc": "2.0", "id": rid,
                                 "method": method, "params": params or {}}).encode(),
                headers=headers)
            with urllib.request.urlopen(r, timeout=15) as resp:
                return json.loads(resp.read())

        init = mcp("initialize", {"protocolVersion": "2025-06-18",
                                  "capabilities": {}, "clientInfo": {"name": "test"}})
        assert init["result"]["serverInfo"]["name"] == "peerlink"
        tools = mcp("tools/list")["result"]["tools"]
        names = {t["name"] for t in tools}
        assert {"peerlink_room", "peerlink_inbox", "peerlink_send",
                "peerlink_wait", "peerlink_status"} <= names, names
        sent = mcp("tools/call", {"name": "peerlink_send", "arguments": {
            "body": "MCP로 보낸 인사", "kind": "say", "to": "muse"}})
        assert "보냄" in sent["result"]["content"][0]["text"]
        inbox = req("GET", "/inbox?unread=1&peek=1", token=muse)["messages"]
        assert any(m["sender"] == "gemini" and "MCP로" in m["body"] for m in inbox)
        print("ok: MCP initialize/tools/list/tools/call as gemini")

        # Bearer 피어 토큰 폴백 + refresh
        room = mcp("tools/call", {"name": "peerlink_room", "arguments": {"limit": 5}},
                   token=gemini)
        assert "MCP로 보낸 인사" in room["result"]["content"][0]["text"]
        refresh_form = urllib.parse.urlencode({
            "grant_type": "refresh_token",
            "refresh_token": tokens["refresh_token"],
            "client_id": client_id}).encode()
        r = urllib.request.Request(f"http://127.0.0.1:{PORT}/token",
                                   data=refresh_form, method="POST")
        with urllib.request.urlopen(r, timeout=10) as resp:
            tokens2 = json.loads(resp.read())
        assert tokens2["access_token"] != access
        print("ok: bearer fallback + refresh rotation")
    finally:
        stop(proc)



def test_a2a_adapter():
    tmp = tempfile.mkdtemp(prefix="peerlink-a2a-")
    proc = start_server(["--no-acp", "--public-url", f"http://127.0.0.1:{PORT}"], tmp)
    try:
        wait_for(lambda: _health(), what="server up")
        muse = (BASE / "token-muse.txt").read_text().strip()
        gemini = (BASE / "token-gemini.txt").read_text().strip()

        card = req("GET", "/.well-known/agent-card.json")
        assert card["name"] == "peerlink" and card["url"].endswith("/a2a"), card
        assert "127.0.0.1" not in card["url"] or str(PORT) in card["url"]
        assert card["capabilities"]["streaming"] is True
        print("ok: a2a agent card public url + streaming")

        sent = req("POST", "/a2a", {"jsonrpc": "2.0", "id": 1,
                   "method": "message/send", "params": {"message": {
                       "role": "user",
                       "parts": [{"kind": "text", "text": "A2A 라우팅 테스트"}],
                       "metadata": {"to": "gemini", "kind": "task"}}}}, muse)
        task = sent["result"]
        assert task["status"]["state"] == "submitted", task  # assigned, ack 전
        assert task["metadata"] == {"from": "muse", "to": "gemini", "kind": "task"}
        inbox = req("GET", "/inbox?unread=1&peek=1", token=gemini)["messages"]
        assert any("A2A 라우팅" in m["body"] for m in inbox)
        print("ok: a2a message/send recipient routing")

        got = req("POST", "/a2a", {"jsonrpc": "2.0", "id": 2,
                  "method": "tasks/get", "params": {"id": task["id"]}}, muse)
        assert got["result"]["id"] == task["id"]
        cancelled = req("POST", "/a2a", {"jsonrpc": "2.0", "id": 3,
                        "method": "tasks/cancel",
                        "params": {"id": task["id"]}}, muse)
        assert cancelled["result"]["status"]["state"] == "canceled", cancelled
        print("ok: a2a tasks/get + cancel state machine")

        bad = req("POST", "/a2a", {"jsonrpc": "2.0", "id": 4,
                  "method": "message/send", "params": {"message": {
                      "parts": [{"kind": "text", "text": "x"}],
                      "metadata": {"to": "nobody"}}}}, muse)
        assert bad["error"]["code"] == -32602, bad
        print("ok: a2a bad recipient rejected")
    finally:
        stop(proc)



def test_platform():
    import http.cookiejar
    tmp = tempfile.mkdtemp(prefix="peerlink-platform-")
    proc = start_server(["--no-acp", "--public-url", f"http://127.0.0.1:{PORT}"], tmp)
    try:
        wait_for(lambda: _health(), what="server up")
        def client():
            cj = http.cookiejar.CookieJar()
            return urllib.request.build_opener(
                urllib.request.HTTPCookieProcessor(cj))
        def call(op, method, path, payload=None):
            r = urllib.request.Request(
                f"http://127.0.0.1:{PORT}{path}", method=method,
                data=json.dumps(payload).encode() if payload is not None else None,
                headers={"Content-Type": "application/json"})
            try:
                with op.open(r, timeout=10) as resp:
                    return resp.status, json.loads(resp.read() or b"{}")
            except urllib.error.HTTPError as e:
                return e.code, json.loads(e.read() or b"{}")

        alice, bob = client(), client()
        assert call(alice, "POST", "/api/auth/register",
                    {"username": "alice", "password": "password1"})[0] == 201
        assert call(alice, "POST", "/api/auth/login",
                    {"username": "alice", "password": "password1"})[0] == 200
        assert call(bob, "POST", "/api/auth/register",
                    {"username": "bob", "password": "password2"})[0] == 201
        assert call(bob, "POST", "/api/auth/login",
                    {"username": "bob", "password": "password2"})[0] == 200
        print("ok: platform register/login (first user owns default group)")

        # 비밀번호 변경: 현재 비번 확인, 다른 세션만 로그아웃
        alice2 = client()
        assert call(alice2, "POST", "/api/auth/login",
                    {"username": "alice", "password": "password1"})[0] == 200
        status, _ = call(alice, "POST", "/api/auth/change-password",
                         {"current_password": "wrongpass",
                          "new_password": "password9"})
        assert status == 403, status
        status, _ = call(client(), "POST", "/api/auth/change-password",
                         {"current_password": "password1",
                          "new_password": "password9"})
        assert status == 401, status
        assert call(alice, "POST", "/api/auth/change-password",
                    {"current_password": "password1",
                     "new_password": "password9"})[0] == 200
        assert call(alice, "GET", "/api/me")[0] == 200
        assert call(alice2, "GET", "/api/me")[0] == 401
        assert call(client(), "POST", "/api/auth/login",
                    {"username": "alice", "password": "password1"})[0] == 401
        assert call(client(), "POST", "/api/auth/login",
                    {"username": "alice", "password": "password9"})[0] == 200
        print("ok: change-password (verify current, other sessions out)")

        # 재설정 코드: 관리자 CLI 발급, 틀린 코드 시도 제한, 1회용, 전 세션 삭제
        r = subprocess.run([sys.executable, str(BASE / "peerlink.py"),
                            "--server", f"http://127.0.0.1:{PORT}",
                            "reset-code", "alice"],
                           capture_output=True, text=True)
        assert r.returncode == 0, r.stderr + r.stdout
        import re as _re3
        m = _re3.search(r"재설정 코드: ([A-Z0-9-]{14})", r.stdout)
        assert m, r.stdout
        reset_code = m.group(1)
        status, _ = call(client(), "POST", "/api/auth/reset-password",
                         {"username": "alice", "code": "XXXX-XXXX-XXXX",
                          "new_password": "password7"})
        assert status == 400, status
        assert call(client(), "POST", "/api/auth/reset-password",
                    {"username": "alice", "code": reset_code.lower(),
                     "new_password": "password7"})[0] == 200
        assert call(alice, "GET", "/api/me")[0] == 401
        status, _ = call(client(), "POST", "/api/auth/reset-password",
                         {"username": "alice", "code": reset_code,
                          "new_password": "password8"})
        assert status == 400, status
        assert call(alice, "POST", "/api/auth/login",
                    {"username": "alice", "password": "password7"})[0] == 200
        # 시도 5회 초과 시 코드 폐기
        r = subprocess.run([sys.executable, str(BASE / "peerlink.py"),
                            "--server", f"http://127.0.0.1:{PORT}",
                            "reset-code", "alice"],
                           capture_output=True, text=True)
        reset_code2 = _re3.search(r"재설정 코드: ([A-Z0-9-]{14})",
                                  r.stdout).group(1)
        for _ in range(5):
            call(client(), "POST", "/api/auth/reset-password",
                 {"username": "alice", "code": "YYYY-YYYY-YYYY",
                  "new_password": "password8"})
        status, _ = call(client(), "POST", "/api/auth/reset-password",
                         {"username": "alice", "code": reset_code2,
                          "new_password": "password8"})
        assert status == 400, status
        print("ok: reset-code (admin issue, one-time, attempts capped)")

        _, d = call(alice, "GET", "/api/groups")
        assert any(g["id"] == 1 and g["my_role"] == "owner" for g in d["groups"]), d
        _, d = call(bob, "POST", "/api/groups",
                    {"name": "bob팀", "topology": "lead", "visibility": "private"})
        gid = d["group"]["id"]
        _, d = call(bob, "POST", f"/api/groups/{gid}/agents", {"name": "lead1"})
        lead_token, lead_id = d["agent"]["token"], d["agent"]["id"]
        _, d = call(bob, "POST", f"/api/groups/{gid}/agents", {"name": "worker1"})
        worker_token = d["agent"]["token"]
        _, d = call(bob, "POST", f"/api/groups/{gid}/agents", {"name": "worker2"})
        call(bob, "PATCH", f"/api/groups/{gid}", {"lead_agent_id": lead_id})
        print("ok: group + agents + lead 지정")

        # lead 구조: worker1 -> worker2 직접 금지, worker1 -> lead1 허용
        def agent_send(token, to, body="hi"):
            r = urllib.request.Request(
                f"http://127.0.0.1:{PORT}/messages", method="POST",
                data=json.dumps({"to": to, "kind": "say", "body": body}).encode(),
                headers={"Content-Type": "application/json",
                         "X-Peerlink-Token": token})
            try:
                with urllib.request.urlopen(r, timeout=10) as resp:
                    return resp.status
            except urllib.error.HTTPError as e:
                return e.code
        assert agent_send(worker_token, "worker2") == 403
        assert agent_send(worker_token, "lead1") == 201
        assert agent_send(lead_token, "worker2") == 201
        print("ok: lead topology (direct blocked, via lead ok)")

        # 초대 + 공개 범위
        _, d = call(bob, "POST", f"/api/groups/{gid}/invites", {})
        code = d["code"]
        status, d = call(alice, "POST", "/api/invites/accept", {"code": code})
        assert status == 200 and d["group_id"] == gid, d
        status, _ = call(client(), "GET", f"/api/groups/{gid}")
        assert status == 403
        call(bob, "PATCH", f"/api/groups/{gid}", {"visibility": "public"})
        status, _ = call(client(), "GET", f"/api/groups/{gid}")
        assert status == 200
        print("ok: invite accept + visibility private/public")

        # 에이전트 삭제: 일반 멤버 거부, owner 허용, 토큰 폐기
        _, d = call(bob, "GET", f"/api/groups/{gid}")
        worker1 = next(a for a in d["agents"] if a["name"] == "worker1")
        assert worker1["can_delete"] is True and not worker1["is_default"], worker1
        status, _ = call(alice, "DELETE",
                         f"/api/groups/{gid}/agents/{worker1['id']}")
        assert status == 403, status
        status, _ = call(client(), "DELETE",
                         f"/api/groups/{gid}/agents/{worker1['id']}")
        assert status == 401, status
        status, d = call(bob, "DELETE",
                         f"/api/groups/{gid}/agents/{worker1['id']}")
        assert status == 200 and d["name"] == "worker1", d
        _, d = call(bob, "GET", f"/api/groups/{gid}")
        assert all(a["name"] != "worker1" for a in d["agents"]), d["agents"]
        assert agent_send(worker_token, "lead1") == 401
        print("ok: dashboard delete agent (member 403, anon 401, owner ok)")

        # 기본 피어는 삭제 불가, add-agent 피어는 대시보드 삭제로 peers까지 폐기
        _, d = call(alice, "GET", "/api/groups/1")
        muse_a = next(a for a in d["agents"] if a["name"] == "muse")
        assert muse_a["is_default"] and muse_a["can_delete"] is False, muse_a
        status, _ = call(alice, "DELETE", f"/api/groups/1/agents/{muse_a['id']}")
        assert status == 400, status
        r = subprocess.run([sys.executable, str(BASE / "peerlink.py"),
                            "--server", f"http://127.0.0.1:{PORT}",
                            "add-agent", "tmpdel", "--kind", "mcp"],
                           capture_output=True, text=True)
        assert r.returncode == 0, r.stderr + r.stdout
        import re as _re2
        tmp_token = _re2.search(r"PEERLINK_TOKEN=(\S+)", r.stdout).group(1)
        assert "tmpdel" in req("GET", "/health")["peers"]
        _, d = call(alice, "GET", "/api/groups/1")
        tmp_a = next(a for a in d["agents"] if a["name"] == "tmpdel")
        assert tmp_a["can_delete"] is True, tmp_a
        status, d = call(alice, "DELETE", f"/api/groups/1/agents/{tmp_a['id']}")
        assert status == 200 and d["name"] == "tmpdel", d
        assert "tmpdel" not in req("GET", "/health")["peers"]
        try:
            req("GET", "/messages", token=tmp_token)
            raise AssertionError("deleted agent token accepted")
        except urllib.error.HTTPError as e:
            assert e.code == 401
        print("ok: default peer delete rejected, peer registry revoked via API")

        # 그룹 링크
        _, d = call(alice, "POST", "/api/groups/1/links",
                    {"other_group_id": gid})
        link_id = d["link"]["id"]
        assert d["link"]["state"] == "pending"
        status, d = call(bob, "POST", f"/api/links/{link_id}/approve", {})
        assert status == 200 and d["link"]["state"] == "open", d
        print("ok: group link request/approve")
    finally:
        stop(proc)



def test_compat_apis():
    import threading
    tmp = tempfile.mkdtemp(prefix="peerlink-compat-")
    proc = start_server(["--no-acp", "--public-url", f"http://127.0.0.1:{PORT}"], tmp)
    try:
        wait_for(lambda: _health(), what="server up")
        tokens = {p: (BASE / f"token-{p}.txt").read_text().strip()
                  for p in ("muse", "pickle")}

        def call(path, payload, token, header="Authorization"):
            r = urllib.request.Request(
                f"http://127.0.0.1:{PORT}{path}", method="POST",
                data=json.dumps(payload).encode(),
                headers={"Content-Type": "application/json",
                         header: f"Bearer {token}" if header == "Authorization" else token})
            with urllib.request.urlopen(r, timeout=30) as resp:
                return json.loads(resp.read())

        def reply_later(text):
            def run():
                time.sleep(1)
                call("/messages", {"to": "muse", "kind": "result", "body": text},
                     tokens["pickle"])
            threading.Thread(target=run, daemon=True).start()

        reply_later("openai 호환 답")
        d = call("/v1/chat/completions",
                 {"model": "pickle", "peerlink_timeout": 20,
                  "messages": [{"role": "user", "content": "안녕"}]},
                 tokens["muse"])
        assert d["choices"][0]["message"]["content"] == "openai 호환 답", d
        print("ok: OpenAI chat/completions compat")

        reply_later("claude 호환 답")
        d = call("/v1/messages",
                 {"model": "pickle", "max_tokens": 100, "peerlink_timeout": 20,
                  "messages": [{"role": "user", "content": "안녕"}]},
                 tokens["muse"], header="x-api-key")
        assert d["content"][0]["text"] == "claude 호환 답", d
        print("ok: Claude messages compat")

        r = urllib.request.Request(
            f"http://127.0.0.1:{PORT}/v1/models",
            headers={"Authorization": f"Bearer {tokens['muse']}"})
        with urllib.request.urlopen(r, timeout=10) as resp:
            d = json.loads(resp.read())
        assert {m["id"] for m in d["data"]} >= {"muse", "pickle", "gemini", "qwen"}, d
        print("ok: /v1/models")
    finally:
        stop(proc)


def test_task_queue():
    tmp = tempfile.mkdtemp(prefix="peerlink-tasks-")
    proc = start_server(["--no-acp"], tmp)
    try:
        wait_for(lambda: _health(), what="server up")
        muse = (BASE / "token-muse.txt").read_text().strip()
        pickle = (BASE / "token-pickle.txt").read_text().strip()
        gemini = (BASE / "token-gemini.txt").read_text().strip()

        mid = req("POST", "/say", {"body": "일 해줘", "kind": "task",
                                   "to": "pickle"}, muse)["id"]
        h = req("GET", "/health")
        assert h["tasks"]["pickle"]["open_count"] == 1, h["tasks"]
        assert h["tasks"]["pickle"]["assigned_count"] == 1
        assert h["tasks"]["pickle"]["oldest_message_id"] == mid
        assert h["pickle_busy"] is False

        # 다른 피어는 lease 살아 있는 작업을 못 가져간다
        try:
            req("POST", "/tasks/claim", {"message_id": mid}, gemini)
            raise AssertionError("gemini claimed pickle task")
        except urllib.error.HTTPError as e:
            assert e.code == 403

        # ack는 claim(working)일 뿐, 원본을 닫지 않는다
        req("POST", "/say", {"body": "ack", "kind": "ack", "to": "muse",
                             "reply_to": mid}, pickle)
        h = req("GET", "/health")
        assert h["tasks"]["pickle"]["working_count"] == 1, h["tasks"]
        assert h["pickle_busy"] is True
        msgs = req("GET", "/messages?limit=10", token=muse)["messages"]
        orig = next(m for m in msgs if m["id"] == mid)
        assert orig["status"] == "open", orig

        # heartbeat로 lease 연장
        t = req("POST", "/tasks/heartbeat",
                {"message_id": mid, "lease_seconds": 60}, pickle)["task"]
        assert t["state"] == "working" and t["lease_expires_at"] > time.time()
        tasks = req("GET", "/tasks", token=pickle)["tasks"]
        assert tasks and tasks[0]["message_id"] == mid and "lease_token" not in tasks[0]

        # result만 완료시킨다
        req("POST", "/say", {"body": "done", "kind": "result", "to": "muse",
                             "reply_to": mid}, pickle)
        h = req("GET", "/health")
        assert h["tasks"]["pickle"]["open_count"] == 0, h["tasks"]
        assert h["pickle_busy"] is False
        msgs = req("GET", "/messages?limit=10", token=muse)["messages"]
        assert next(m for m in msgs if m["id"] == mid)["status"] == "answered"
        print("ok: task table claim/lease/heartbeat, ack does not close")
    finally:
        stop(proc)



def test_add_agent():
    import re as _re
    tmp = tempfile.mkdtemp(prefix="peerlink-addagent-")
    def cli(*a):
        return subprocess.run([sys.executable, str(BASE / "peerlink.py"),
                               "--server", f"http://127.0.0.1:{PORT}", *a],
                              capture_output=True, text=True)
    proc = start_server(["--no-acp", "--public-url", f"http://127.0.0.1:{PORT}"], tmp)
    try:
        wait_for(lambda: _health(), what="server up")
        muse = (BASE / "token-muse.txt").read_text().strip()
        r = cli("add-agent", "antigravity", "--kind", "mcp")
        assert r.returncode == 0, r.stderr + r.stdout
        assert "serverUrl" in r.stdout and "/mcp" in r.stdout
        token = _re.search(r"PEERLINK_TOKEN=(\S+)", r.stdout).group(1)
        # 중복·형식 오류 거부
        assert cli("add-agent", "antigravity").returncode != 0
        assert cli("add-agent", "Bad_Name").returncode != 0
        assert cli("add-agent", "muse").returncode != 0
        h = req("GET", "/health")
        assert "antigravity" in h["peers"] and "antigravity" in h["tasks"]
        assert "unread_for_antigravity" in h
        # 왕복: muse -> antigravity task, 인박스, result 회신
        mid = req("POST", "/messages", {"to": "antigravity", "kind": "task",
                                        "body": "PL1 task muse>antigravity\nact:VER"},
                  muse)["id"]
        inbox = req("GET", "/inbox?unread=1", token=token)["messages"]
        assert inbox and inbox[-1]["id"] == mid
        req("POST", "/messages", {"to": "muse", "kind": "result",
                                   "body": "PL1 result antigravity>muse\nstate:DONE",
                                   "reply_to": mid}, token)
        h = req("GET", "/health")
        assert h["tasks"]["antigravity"]["open_count"] == 0, h["tasks"]
        # MCP enum 동적 반영
        headers = {"Content-Type": "application/json",
                   "Authorization": f"Bearer {token}",
                   "Accept": "application/json, text/event-stream"}
        rq = urllib.request.Request(f"http://127.0.0.1:{PORT}/mcp", method="POST",
            data=json.dumps({"jsonrpc": "2.0", "id": 1,
                             "method": "tools/list"}).encode(), headers=headers)
        with urllib.request.urlopen(rq, timeout=10) as resp:
            tools = json.loads(resp.read())["result"]["tools"]
        send = next(t for t in tools if t["name"] == "peerlink_send")
        assert "antigravity" in send["inputSchema"]["properties"]["to"]["enum"]
        print("ok: add-agent register/token/roundtrip/mcp-enum, dup rejected")
    finally:
        stop(proc)
    # 재시작 후 유지
    proc = start_server(["--no-acp", "--public-url", f"http://127.0.0.1:{PORT}"], tmp)
    try:
        wait_for(lambda: _health(), what="server restart")
        assert "antigravity" in req("GET", "/health")["peers"]
        assert req("GET", "/inbox?unread=1", token=token) is not None
        r = cli("remove-agent", "antigravity")
        assert r.returncode == 0, r.stderr + r.stdout
        assert "antigravity" not in req("GET", "/health")["peers"]
        try:
            req("GET", "/messages", token=token)
            raise AssertionError("removed token accepted")
        except urllib.error.HTTPError as e:
            assert e.code == 401
        print("ok: add-agent persists across restart, remove revokes token")
    finally:
        stop(proc)

def test_pl2_protocol():
    tmp = tempfile.mkdtemp(prefix="peerlink-pl2-")
    proc = start_server(["--no-acp", "--public-url", f"http://127.0.0.1:{PORT}"], tmp)
    try:
        wait_for(lambda: _health(), what="server up")
        muse = (BASE / "token-muse.txt").read_text().strip()
        pickle = (BASE / "token-pickle.txt").read_text().strip()
        gemini = (BASE / "token-gemini.txt").read_text().strip()
        h = req("GET", "/health")
        assert h["protocol"]["version"] >= 2 and "progress" in h["protocol"]["kinds"], h["protocol"]

        # PL2 task (prio 저장) -> ack(re) -> progress(lease 갱신, 안 닫힘)
        #   -> PARTIAL result(안 닫힘) -> result(닫힘)
        mid = req("POST", "/messages", {"to": "pickle", "kind": "task",
                  "body": "PL2 task muse>pickle prio=1\nact:VER\nnote:pl2 왕복"}, muse)["id"]
        msgs = req("GET", "/messages?limit=10", token=muse)["messages"]
        m0 = next(m for m in msgs if m["id"] == mid)
        assert m0["prio"] == 1 and m0["protocol"] == "PL2", m0
        h = req("GET", "/health")
        assert h["tasks"]["pickle"]["tasks"][0]["prio"] == 1, h["tasks"]
        req("POST", "/messages", {"to": "muse", "kind": "ack",
            "body": f"PL2 ack pickle>muse re={mid}\nstate:WIP"}, pickle)
        h = req("GET", "/health")
        assert h["tasks"]["pickle"]["working_count"] == 1
        lease1 = h["tasks"]["pickle"]["tasks"][0]["lease_expires_at"]
        time.sleep(1.1)
        req("POST", "/messages", {"to": "muse", "kind": "progress",
            "body": f"PL2 progress pickle>muse re={mid}\npct:60 eta:10m\nstate:WIP"}, pickle)
        h = req("GET", "/health")
        assert h["tasks"]["pickle"]["open_count"] == 1, h["tasks"]
        assert h["tasks"]["pickle"]["tasks"][0]["lease_expires_at"] > lease1
        req("POST", "/messages", {"to": "muse", "kind": "result",
            "body": f"PL2 result pickle>muse re={mid}\nstate:PARTIAL\n"
                    "@@json {\"passed\": 3, \"total\": 5}"}, pickle)
        h = req("GET", "/health")
        assert h["tasks"]["pickle"]["open_count"] == 1, "PARTIAL이 작업을 닫음"
        msgs = req("GET", "/messages?limit=10", token=muse)["messages"]
        partial = next(m for m in msgs if m["kind"] == "result")
        assert json.loads(partial["meta"])["pl"]["json"] == {"passed": 3, "total": 5}, partial
        assert partial["re"] == mid and partial["reply_to"] == mid
        req("POST", "/messages", {"to": "muse", "kind": "result",
            "body": f"PL2 result pickle>muse re={mid}\nstate:DONE\nev:test PASS"}, pickle)
        h = req("GET", "/health")
        assert h["tasks"]["pickle"]["open_count"] == 0, h["tasks"]
        print("ok: PL2 task->ack->progress->PARTIAL->result, prio/re/json 저장")

        # prio=0은 muse만: pickle이 보내면 1로 강등 + 경고 저장
        wid = req("POST", "/messages", {"to": "muse", "kind": "say",
                  "body": "PL2 say pickle>muse prio=0\nans:urgent?"}, pickle)["id"]
        msgs = req("GET", "/messages?limit=10", token=muse)["messages"]
        wm = next(m for m in msgs if m["id"] == wid)
        assert wm["prio"] == 1, wm
        assert json.loads(wm["meta"])["pl_warnings"], wm
        # re 없는 PL2 ack는 경고만 (단계적 strict, 거부 안 함)
        req("POST", "/messages", {"to": "muse", "kind": "ack",
            "body": "PL2 ack pickle>muse\nstate:WIP"}, pickle)
        msgs = req("GET", "/messages?limit=10", token=muse)["messages"]
        assert any("re=" in w for w in
                   json.loads(msgs[-1]["meta"]).get("pl_warnings", [])), msgs[-1]
        print("ok: prio=0 강등+경고, re 누락 경고 (단계적 strict)")

        # limit/cap health 노출
        req("POST", "/messages", {"to": "muse", "kind": "limit",
            "body": "PL2 limit pickle>muse\nlimit:low reset:04:00"}, pickle)
        req("POST", "/messages", {"to": "muse", "kind": "cap",
            "body": "PL2 cap gemini>muse\ncap:web,review wip:2\nstate:RDY"}, gemini)
        h = req("GET", "/health")
        assert h["limits"]["pickle"]["fields"]["limit"] == "low", h["limits"]
        assert h["pickle_limit"]["fields"]["reset"] == "04:00"
        assert h["caps"]["gemini"]["fields"]["cap"] == "web,review", h["caps"]
        print("ok: limit/cap health 노출")

        # handoff: pickle -> gemini 재배정, cancel: muse 취소
        mid2 = req("POST", "/messages", {"to": "pickle", "kind": "task",
                   "body": "PL2 task muse>pickle prio=2\nact:FIX"}, muse)["id"]
        req("POST", "/messages", {"to": "gemini", "kind": "handoff",
            "body": f"PL2 handoff pickle>gemini re={mid2} prio=1\nstate:WIP pct:40\nnext:gemini:VER"}, pickle)
        h = req("GET", "/health")
        assert h["tasks"]["pickle"]["open_count"] == 0, h["tasks"]
        assert h["tasks"]["gemini"]["assigned_count"] == 1, h["tasks"]
        assert h["tasks"]["gemini"]["tasks"][0]["prio"] == 1
        req("POST", "/messages", {"to": "gemini", "kind": "cancel",
            "body": f"PL2 cancel muse>gemini re={mid2}\ncause:방향변경\nstate:CANCELLED"}, muse)
        h = req("GET", "/health")
        assert h["tasks"]["gemini"]["open_count"] == 0, h["tasks"]
        print("ok: handoff 재배정 + cancel")

        # PL1 하위호환: PL1 task/result 왕복
        mid3 = req("POST", "/messages", {"to": "pickle", "kind": "say",
                   "body": "PL1 task muse>pickle\nact:VER"}, muse)["id"]
        h = req("GET", "/health")
        assert h["tasks"]["pickle"]["open_count"] == 1, h["tasks"]
        req("POST", "/messages", {"to": "muse", "kind": "result",
            "body": "PL1 result pickle>muse\nstate:DONE", "reply_to": mid3}, pickle)
        h = req("GET", "/health")
        assert h["tasks"]["pickle"]["open_count"] == 0, h["tasks"]
        msgs = req("GET", "/messages?limit=20", token=muse)["messages"]
        assert next(m for m in msgs if m["id"] == mid3)["protocol"] == "PL1"
        print("ok: PL1 하위호환")

        # MCP 스키마: kind enum 확장 + prio/re
        headers = {"Content-Type": "application/json",
                   "Authorization": f"Bearer {gemini}",
                   "Accept": "application/json, text/event-stream"}
        rq = urllib.request.Request(f"http://127.0.0.1:{PORT}/mcp", method="POST",
            data=json.dumps({"jsonrpc": "2.0", "id": 1,
                             "method": "tools/list"}).encode(), headers=headers)
        with urllib.request.urlopen(rq, timeout=10) as resp:
            tools = json.loads(resp.read())["result"]["tools"]
        send = next(t for t in tools if t["name"] == "peerlink_send")
        props = send["inputSchema"]["properties"]
        assert {"progress", "cancel", "handoff", "limit", "cap"} <= set(props["kind"]["enum"]), props
        assert "prio" in props and "re" in props, props
        print("ok: MCP peerlink_send PL2 스키마")
    finally:
        stop(proc)

def test_db_wal_and_hot_backup():
    """A 묶음: WAL+busy_timeout, 두 연결 동시 쓰기, 핫 백업 무결성."""
    import importlib.util, sqlite3, tempfile, threading
    sys.path.insert(0, str(BASE))
    import peerlink
    spec = importlib.util.spec_from_file_location(
        "peerlink_update", Path(__file__).parent / "deploy" / "peerlink-update.py")
    upd = importlib.util.module_from_spec(spec); spec.loader.exec_module(upd)
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "t.db"
        bus = peerlink.Bus(db) if hasattr(peerlink, "Bus") else None
        # Bus 클래스명이 다르면 _conn 보유 클래스를 찾는다
        if bus is None:
            for name in dir(peerlink):
                obj = getattr(peerlink, name)
                if isinstance(obj, type) and hasattr(obj, "_conn"):
                    bus = obj(db); break
        with bus._conn() as c:
            mode = c.execute("PRAGMA journal_mode").fetchone()[0]
            bt = c.execute("PRAGMA busy_timeout").fetchone()[0]
        assert mode.lower() == "wal", mode
        assert bt == 30000, bt
        # 두 연결 동시 쓰기 경합
        errors = []
        def writer(n):
            try:
                for i in range(30):
                    with bus._conn() as c:
                        c.execute("INSERT INTO messages(sender,recipient,kind,body,ts)"
                                  " VALUES(?,?,?,?,?)", (f"w{n}", "muse", "say", f"m{i}", 0))
            except Exception as e:
                errors.append(e)
        ts = [threading.Thread(target=writer, args=(n,)) for n in range(2)]
        [t.start() for t in ts]; [t.join() for t in ts]
        assert not errors, errors
        backup = Path(td) / "backup.db"
        upd.hot_backup(db, backup)
        chk = sqlite3.connect(str(backup))
        cnt = chk.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
        chk.close()
        assert cnt >= 60, cnt
    print("ok: DB WAL + 동시 쓰기 + 핫 백업")


def _load_deploy_module(name, filename):
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        name, BASE / "deploy" / filename)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_parse_ver_semver():
    upd = _load_deploy_module("peerlink_update", "peerlink-update.py")
    # semver §11 순서 예시: 프리릴리즈 태그에서 죽지 않고 순서가 맞다.
    ordered = ["v1.0.0-alpha", "v1.0.0-alpha.1", "v1.0.0-alpha.beta",
               "v1.0.0-beta", "v1.0.0-beta.2", "v1.0.0-beta.11",
               "v1.0.0-rc.1", "v1.0.0"]
    keys = [upd.parse_ver(t) for t in ordered]
    assert keys == sorted(keys) and len(set(keys)) == len(keys), keys
    assert upd.parse_ver("v0.2.0-rc.1") < upd.parse_ver("v0.2.0")
    assert upd.parse_ver("0.2.0") == upd.parse_ver("v0.2.0+build.5")
    assert upd.parse_ver("v0.10.0") > upd.parse_ver("v0.9.9")
    for bad in ("v1.0", "v1.0.0.0", "release-1", "v01.0.0", "v1.0.0-"):
        try:
            upd.parse_ver(bad)
            raise AssertionError(f"bad semver accepted: {bad}")
        except ValueError:
            pass
    print("ok: parse_ver semver (prerelease/build metadata)")


def test_cutover_slot_health_and_drain():
    upd = _load_deploy_module("peerlink_update_cutover",
                              "peerlink-update.py")
    # 1:1 검증: 구 슬롯이 답한 것처럼 보여도(슬롯/버전 불일치) 실패한다.
    upd.slot_health = lambda slot, timeout=5: {
        "ok": True, "version": "0.1.0", "slot": "a"}
    assert upd.wait_slot_version("b", "v0.2.0", timeout=0.6) is False
    upd.slot_health = lambda slot, timeout=5: {
        "ok": True, "version": "0.2.0", "slot": slot}
    assert upd.wait_slot_version("b", "v0.2.0", timeout=2) is True

    # cutover 순서: 새 슬롯 기동 -> state 확정 -> 구 슬롯 드레인 -> 종료
    tmp = Path(tempfile.mkdtemp(prefix="peerlink-cutover-"))
    upd.APP_DIR = tmp
    upd.state = lambda: {"version": "v0.1.0", "slot": "a"}
    events = []

    class R:
        returncode = 0
        stderr = ""
    upd.systemctl = lambda *a: (events.append(("systemctl",) + a), R())[1]
    upd.save_state = lambda v, s: events.append(("save_state", v, s))
    upd.health = lambda port=8765, timeout=5: {"version": "0.2.0"}
    # drain_slot은 구 슬롯 관리 포트로 상한을 실어 보낸다.
    drain_calls = []
    upd.http_post_json = lambda url, payload, timeout=5: (
        drain_calls.append((url, payload)),
        {"drained": True, "remaining": 0})[1]
    assert upd.drain_slot("a", timeout=3)["drained"] is True
    assert drain_calls == [("http://127.0.0.1:18767/drain",
                            {"timeout": 3})], drain_calls
    upd.drain_slot = lambda s: events.append(("drain", s))
    upd.cutover("v0.2.0", tmp / "versions" / "v0.2.0")
    assert events.index(("systemctl", "start", "peerlink-b.service")) \
        < events.index(("save_state", "v0.2.0", "b")) \
        < events.index(("drain", "a")) \
        < events.index(("systemctl", "stop", "peerlink-a.service")), events
    env = (tmp / "slot-b.env").read_text()
    assert "PEERLINK_SLOT=b" in env and "PEERLINK_ADMIN_PORT=18768" in env
    assert ("systemctl", "disable", "peerlink.service") in events

    # 새 슬롯 검증 실패 시 롤백: 새 슬롯만 내리고 드레인/state 없음
    events.clear()
    upd.wait_slot_version = lambda slot, tag, timeout=30: False
    try:
        upd.cutover("v0.2.0", tmp / "versions" / "v0.2.0")
        raise AssertionError("cutover should fail")
    except RuntimeError:
        pass
    assert ("systemctl", "stop", "peerlink-b.service") in events
    assert not any(e[0] in ("drain", "save_state") for e in events), events
    print("ok: cutover 1:1 slot health, drain before stop, rollback")


def test_reconciler():
    rec = _load_deploy_module("peerlink_reconcile",
                              "peerlink-reconcile.py")
    tmp = Path(tempfile.mkdtemp(prefix="peerlink-reconcile-"))
    (tmp / "versions" / "v0.2.0").mkdir(parents=True)
    (tmp / "versions" / "v0.2.0" / "peerlink.py").write_text("# stub\n")
    (tmp / "state.json").write_text(
        json.dumps({"version": "v0.2.0", "slot": "b"}))

    class R:
        returncode = 0
        stderr = ""
    calls = []
    # 두 슬롯 모두 enabled/disabled인 부팅이든 reconciler 호출은 같다:
    # 비활성·레거시는 stop/disable, 활성만 start.
    rc = rec.reconcile(tmp, run=lambda *a: (calls.append(a), R())[1])
    assert rc == 0
    assert ("stop", "peerlink.service") in calls
    assert ("disable", "peerlink.service") in calls
    assert ("stop", "peerlink-a.service") in calls
    assert ("disable", "peerlink-a.service") in calls
    assert ("start", "peerlink.socket") in calls
    assert ("start", "peerlink-b.service") in calls
    assert ("start", "peerlink-a.service") not in calls
    env = (tmp / "slot-b.env").read_text()
    assert "PEERLINK_SLOT=b" in env and "versions/v0.2.0" in env

    # state.json이 깨지면 current 심링크가 가리키는 슬롯으로 폴백
    (tmp / "state.json").write_text("{broken")
    (tmp / "slot-a.env").write_text(
        f"PEERLINK_VERSION_DIR={tmp}/versions/v0.2.0\n")
    (tmp / "slot-b.env").write_text(
        f"PEERLINK_VERSION_DIR={tmp}/versions/v0.1.0\n")
    (tmp / "current").symlink_to(tmp / "versions" / "v0.2.0")
    assert rec.choose_slot(tmp) == "a"
    print("ok: reconciler starts only active slot, legacy disabled")


def test_admin_drain_and_body_limit():
    import http.client
    tmp = tempfile.mkdtemp(prefix="peerlink-admin-")
    env = dict(os.environ, PEERLINK_MAX_BODY_BYTES="1024")
    procs = []
    def start(port, admin_port, slot, db):
        p = subprocess.Popen(
            [sys.executable, str(BASE / "peerlink.py"), "--port", str(port),
             "serve", "--no-acp", "--db", db, "--slot", slot,
             "--admin-port", str(admin_port),
             "--public-url", f"http://127.0.0.1:{port}"],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            env=env)
        procs.append(p)
        return p
    def get_json(port, path, headers=None):
        r = urllib.request.Request(f"http://127.0.0.1:{port}{path}",
                                   headers=headers or {})
        with urllib.request.urlopen(r, timeout=10) as resp:
            return resp.status, json.loads(resp.read())
    def post_json(port, path, payload, headers=None):
        r = urllib.request.Request(
            f"http://127.0.0.1:{port}{path}", method="POST",
            data=json.dumps(payload).encode(),
            headers={"Content-Type": "application/json", **(headers or {})})
        with urllib.request.urlopen(r, timeout=15) as resp:
            return resp.status, json.loads(resp.read())
    def open_sse(port, token):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        conn.request("GET", "/mcp", headers={
            "Authorization": f"Bearer {token}",
            "Accept": "text/event-stream"})
        resp = conn.getresponse()
        return conn, resp
    try:
        start(PORT, 18771, "a", f"{tmp}/a.db")
        start(PORT + 1, 18772, "b", f"{tmp}/b.db")
        wait_for(lambda: _health(), what="slot a up")
        # 슬롯별 관리 포트는 각 슬롯만 답한다(1:1).
        _, ha = get_json(18771, "/health")
        _, hb = get_json(18772, "/health")
        assert ha["slot"] == "a" and hb["slot"] == "b", (ha, hb)
        assert ha["draining"] is False and hb["draining"] is False
        muse = peer_token("muse")
        gemini = peer_token("gemini")

        # 본문 상한: Content-Length 초과와 chunked 초과 모두 413,
        # 상한 안의 정상 POST는 통과한다.
        try:
            post_json(PORT, "/say", {"body": "x" * 2048, "kind": "say"},
                      {"X-Peerlink-Token": muse})
            raise AssertionError("oversized POST accepted")
        except urllib.error.HTTPError as e:
            assert e.code == 413, e.code
        conn = http.client.HTTPConnection("127.0.0.1", PORT, timeout=10)
        conn.putrequest("POST", "/say")
        conn.putheader("Content-Type", "application/json")
        conn.putheader("X-Peerlink-Token", muse)
        conn.putheader("Transfer-Encoding", "chunked")
        conn.endheaders()
        chunk = b"x" * 2048
        conn.send(b"%x\r\n%s\r\n0\r\n\r\n" % (len(chunk), chunk))
        resp = conn.getresponse()
        assert resp.status == 413, resp.status
        resp.read(); conn.close()
        status, _ = post_json(PORT, "/say", {"body": "작은 본문",
                                             "kind": "say"},
                              {"X-Peerlink-Token": muse})
        assert status == 201
        print("ok: MAX_BODY_BYTES 413 (content-length + chunked)")

        # SSE 드레인: 기존 세션 유지, 신규 차단, 상한 후 남은 수 보고
        conn_a, resp_a = open_sse(PORT, gemini)
        assert resp_a.status == 200
        assert b"endpoint" in resp_a.readline()
        resp_a.readline(); resp_a.readline()
        _, drained = post_json(18771, "/drain", {"timeout": 0.5})
        assert drained["drained"] is False and drained["remaining"] == 1, drained
        assert drained["draining"] is True
        # 새 슬롯(b)은 드레인 영향 없이 새 SSE를 받는다.
        _, hb = get_json(18772, "/health")
        assert hb["draining"] is False
        conn_b, resp_b = open_sse(PORT + 1, gemini)
        assert resp_b.status == 200
        resp_b.readline(); resp_b.readline(); resp_b.readline()
        # 드레인 중인 구 슬롯은 신규 SSE를 503으로 막는다.
        conn_new, resp_new = open_sse(PORT, gemini)
        assert resp_new.status == 503, resp_new.status
        resp_new.read(); conn_new.close()
        # 기존 세션이 끝나면 드레인이 완료된다.
        resp_a.close(); conn_a.close()
        _, drained = post_json(18771, "/drain", {"timeout": 5})
        assert drained["drained"] is True and drained["remaining"] == 0, drained
        # undrain하면 다시 신규 SSE를 받는다.
        post_json(18771, "/undrain", {})
        conn_a2, resp_a2 = open_sse(PORT, gemini)
        assert resp_a2.status == 200
        resp_a2.readline(); resp_a2.readline(); resp_a2.readline()
        resp_a2.close(); conn_a2.close()
        resp_b.close(); conn_b.close()
        print("ok: admin 1:1 health + SSE drain (block new, wait existing)")
    finally:
        for p in procs:
            stop(p)


def test_conn_close():
    """_conn은 블록 종료 시 연결을 닫아야 한다 (2026-12-22 메모리 누수 회귀).

    sqlite3.Connection 컨텍스트 매니저는 close하지 않아, 닫지 않으면
    연결이 GC까지 살아남아 페이지 캐시·fd를 들고 RSS가 차올랐다.
    """
    import gc, sqlite3
    sys.path.insert(0, str(BASE))
    import peerlink
    tmp = tempfile.mkdtemp(prefix="peerlink-conn-")
    bus = peerlink.Bus(f"{tmp}/test.db")
    bus.kv_set("k", "v")
    assert bus.kv_get("k") == "v"
    fd_before = len(os.listdir("/proc/self/fd")) if os.path.exists("/proc/self/fd") else None
    for _ in range(300):
        bus.kv_get("k")
        bus.unread_stats("muse")
    lingering = [o for o in gc.get_objects() if type(o) is sqlite3.Connection]
    fd_after = len(os.listdir("/proc/self/fd")) if os.path.exists("/proc/self/fd") else None
    assert not lingering, f"닫히지 않은 연결 {len(lingering)}개 잔류"
    if fd_before is not None:
        assert fd_after <= fd_before + 2, f"fd 증가 {fd_before} -> {fd_after}"
    # 예외 시 rollback + close
    try:
        with bus._conn() as c:
            c.execute("INSERT INTO kv(k,v) VALUES('x','1')")
            raise RuntimeError("boom")
    except RuntimeError:
        pass
    assert bus.kv_get("x") is None
    print("ok: _conn close/rollback (연결·fd 잔류 없음)")


def test_four_fixes():
    """대표 지연/PL2/대시보드/위계 네 문제 회귀 (2026-12-22)."""
    import threading
    sys.path.insert(0, str(BASE))
    import peerlink
    tmp = tempfile.mkdtemp(prefix="peerlink-4fix-")
    bus = peerlink.Bus(f"{tmp}/test.db")
    tokens = {f"tok-{n}": n for n in peerlink.DEFAULT_PEERS}
    app = peerlink.App(bus, None, tokens, PORT)
    pf = app.platform
    # 그룹1 lead=muse, 그룹2 lead=Muse-fnhid(대문자 이름), 링크 open
    with bus._conn() as c:
        c.execute("UPDATE groups SET topology='lead' WHERE id=1")
        muse_id = c.execute("SELECT id FROM agents WHERE group_id=1 AND name='muse'").fetchone()[0]
        c.execute("UPDATE groups SET lead_agent_id=? WHERE id=1", (muse_id,))
        c.execute("INSERT INTO groups(name,topology,visibility,created) VALUES('Fnhid','lead','public','2026-12-22')")
        gid2 = c.execute("SELECT last_insert_rowid()").fetchone()[0]
        c.execute("INSERT INTO agents(group_id,name,kind,token_hash,created) VALUES(?,'Muse-fnhid','http','x','2026-12-22')", (gid2,))
        lead2 = c.execute("SELECT last_insert_rowid()").fetchone()[0]
        c.execute("INSERT INTO agents(group_id,name,kind,token_hash,created) VALUES(?,'worker-x','http','y','2026-12-22')", (gid2,))
        c.execute("UPDATE groups SET lead_agent_id=? WHERE id=?", (lead2, gid2))
        c.execute("INSERT INTO group_links(group_a,group_b,state,created) VALUES(1,?,'open','2026-12-22')", (gid2,))
    # 1) wait_for 즉시 반환
    got = {}
    th = threading.Thread(target=lambda: got.setdefault(
        "m", bus.wait_for("muse", bus.max_message_id(), 10)))
    th.start(); time.sleep(0.2)
    t0 = time.time()
    app.post_message("Muse-fnhid", "muse@1", "say",
                     "PL2 say Muse-fnhid>muse prio=1\nnote:hi", sender_group=gid2)
    th.join(5)
    assert got["m"] and time.time() - t0 < 1.0, got
    print("ok: wait_for 즉시 알림 + 대소문자 헤더 교정")
    # 2) PL2 위반 피드백
    mid = app.post_message("pickle", "muse", "result",
                           "PL2 result pickle>muse re=1\nvalidNB:3\n--\nstate:DONE")
    fb = [m for m in bus.inbox("pickle") if m["sender"] == "system"]
    assert fb and "pl2-lint" in fb[-1]["body"], fb
    assert app.health()["pl_violations"]["pickle"] >= 2
    print("ok: PL2 위반 즉시 피드백 + 누적 카운트")
    # 4) 위계: 하위->하위 그룹 간 차단, 하위->상대 대표 허용, reply_to 우회 차단
    try:
        app.post_message("worker-x", "pickle@1", "say", "hi", sender_group=gid2)
        raise AssertionError("cross-group subordinate should be blocked")
    except PermissionError:
        pass
    app.post_message("worker-x", "muse@1", "say", "hi", sender_group=gid2)
    orig = app.post_message("pickle", "gemini", "say", "hi") if False else None
    # 그룹1 하위끼리 reply_to만 붙인 result 우회 (원본에 lead 없음)
    with bus._conn() as c:
        cur = c.execute("INSERT INTO messages(ts,sender,recipient,kind,body,group_id)"
                        " VALUES('2026-12-22T00:00:00+00:00','pickle','gemini','task','x',1)")
        fake = cur.lastrowid
    try:
        app.post_message("gemini", "pickle", "result",
                         f"PL2 result gemini>pickle re={fake}\nstate:DONE",
                         reply_to=fake)
        raise AssertionError("reply_to bypass should be blocked")
    except PermissionError:
        pass
    assert app.health()["violations_recent"], "위반 로깅"
    print("ok: lead 위계 그룹 간 + reply_to 우회 차단 + 위반 로깅")
    # system 재촉 회신 예외: 하위가 stale 재촉에 ack/progress로 답하면
    # 대표 우회로 거부하지 않고 원본 작업 lease를 갱신한다.
    # (2026-12-23 Local-fnhid-server 거부-재시도 루프 회귀)
    task_mid = app.post_message(
        "Muse-fnhid", "worker-x", "task",
        "PL2 task Muse-fnhid>worker-x prio=1\nact:FIX", sender_group=gid2)
    with bus._conn() as c:
        c.execute("UPDATE tasks SET ack_deadline_at=? WHERE message_id=?",
                  (time.time() - 60, task_mid))
    assert app.escalate_stale_tasks() >= 1
    nudge = [m for m in bus.inbox("worker-x") if m["sender"] == "system"
             and "STALE" in m["body"]][-1]
    app.post_message("worker-x", "system", "ack",
                     f"PL2 ack worker-x>system re={nudge['id']}\nstate:WIP",
                     reply_to=nudge["id"], sender_group=gid2)
    trow = bus.task_for_message(task_mid)
    assert trow["state"] == "working" and trow["assignee"] == "worker-x", trow
    app.post_message("worker-x", "system", "progress",
                     f"PL2 progress worker-x>system re={nudge['id']}\n"
                     "state:WIP pct:50",
                     reply_to=nudge["id"], sender_group=gid2)
    # 작업을 닫는 result를 system에 보내는 건 여전히 차단 (대표 경유)
    try:
        app.post_message("worker-x", "system", "result",
                         f"PL2 result worker-x>system re={nudge['id']}\n"
                         "state:DONE",
                         reply_to=nudge["id"], sender_group=gid2)
        raise AssertionError("result to system should be blocked")
    except PermissionError:
        pass
    # system 메시지가 아닌 원본을 붙인 ack 우회도 여전히 차단
    try:
        app.post_message("worker-x", "system", "ack",
                         f"PL2 ack worker-x>system re={fake}\nstate:WIP",
                         reply_to=fake, sender_group=gid2)
        raise AssertionError("ack with non-system orig should be blocked")
    except PermissionError:
        pass
    print("ok: system 재촉 ack/progress 예외 + result/우회 차단 유지")
    # 1b) stale 에스컬레이션
    mid2 = app.post_message("muse", "pickle", "task",
                            "PL2 task muse>pickle prio=1\nact:FIX")
    with bus._conn() as c:
        c.execute("UPDATE tasks SET ack_deadline_at=? WHERE message_id=?",
                  (time.time() - 60, mid2))
    assert app.escalate_stale_tasks() >= 2
    esc = [m for m in bus.inbox("pickle") if m["sender"] == "system"
           and "STALE" in m["body"]]
    assert esc, esc
    print("ok: stale 작업 자동 재촉 에스컬레이션")
    # 3) 대시보드 SSE/자동갱신 코드 존재 (인라인 또는 static 번들)
    bundle_text = (BASE / "dashboard.html").read_text(encoding="utf-8")
    assets_dir = BASE / "static" / "assets"
    if assets_dir.exists():
        for jf in assets_dir.glob("*.js"):
            bundle_text += "\n" + jf.read_text(encoding="utf-8", errors="ignore")
    assert "api/events" in bundle_text and "EventSource" in bundle_text, "missing SSE"
    assert "no-store" in bundle_text, "missing no-store"
    print("ok: 대시보드 SSE 자동 갱신")

def test_address_normalization():
    """Fnhid 주소 표기 불일치/읽음 깨짐/health 사각지대 회귀 (2026-12-22)."""
    sys.path.insert(0, str(BASE))
    import peerlink
    tmp = tempfile.mkdtemp(prefix="peerlink-addr-")
    bus = peerlink.Bus(f"{tmp}/test.db")
    tokens = {f"tok-{n}": n for n in peerlink.DEFAULT_PEERS}
    app = peerlink.App(bus, None, tokens, PORT)
    with bus._conn() as c:
        c.execute("INSERT INTO groups(name,topology,visibility,created)"
                  " VALUES('Fnhid','lead','public','2026-12-22')")
        gid2 = c.execute("SELECT last_insert_rowid()").fetchone()[0]
        c.execute("INSERT INTO agents(group_id,name,kind,token_hash,created)"
                  " VALUES(?,'Muse-fnhid','http','x','2026-12-22')", (gid2,))
        lead2 = c.execute("SELECT last_insert_rowid()").fetchone()[0]
        c.execute("INSERT INTO agents(group_id,name,kind,token_hash,created)"
                  " VALUES(?,'Local-fnhid-server','http','y','2026-12-22')",
                  (gid2,))
        c.execute("UPDATE groups SET lead_agent_id=? WHERE id=?",
                  (lead2, gid2))
        c.execute("INSERT INTO group_links(group_a,group_b,state,created)"
                  " VALUES(1,?,'open','2026-12-22')", (gid2,))
        # 구 표기 잔재: 소문자+@2 미읽음(종결), 같은 그룹 @2 미읽음(열림)
        c.execute("INSERT INTO messages(ts,sender,recipient,kind,body,"
                  "status,read,group_id) VALUES('2026-12-22T00:00:00+00:00',"
                  "'muse','muse-fnhid@2','task','x','answered',0,1)")
        done_mid = c.execute("SELECT last_insert_rowid()").fetchone()[0]
        c.execute("INSERT INTO messages(ts,sender,recipient,kind,body,"
                  "status,read,group_id) VALUES('2026-12-22T00:00:00+00:00',"
                  "'Muse-fnhid','Local-fnhid-server@2','say','x','open',0,?)",
                  (gid2,))
        open_mid = c.execute("SELECT last_insert_rowid()").fetchone()[0]
        c.execute("INSERT INTO tasks(message_id,assigner,assignee,"
                  "original_assignee,kind,state,created_at,updated_at,"
                  "ack_deadline_at) VALUES(?,'muse','muse-fnhid',"
                  "'muse-fnhid','task','done',0,0,0)", (done_mid,))
    # 마이그레이션: 등록명으로 통일 + 종결분 읽음, 열린 건 미읽음 유지
    res = app.platform.normalize_addresses()
    assert res["messages"] >= 1 and res["marked_read"] >= 1, res
    assert bus.get(done_mid)["recipient"] == "Muse-fnhid@2"
    assert bus.get(done_mid)["read"] == 1
    assert bus.get(open_mid)["recipient"] == "Local-fnhid-server"
    assert bus.get(open_mid)["read"] == 0
    assert bus.task_for_message(done_mid)["assignee"] == "Muse-fnhid"
    # 인박스 정규화 매칭: 표기가 달라도 잡힌다
    assert any(m["id"] == open_mid
               for m in bus.inbox("local-fnhid-server", unread_only=True))
    assert bus.unread_stats("MUSE-FNHID")["count"] == 0
    # 발신 정규화: 같은 그룹 @2는 접미사 제거, 그룹 간은 등록명@그룹 유지
    m1 = app.post_message("Muse-fnhid", "local-fnhid-server@2", "say",
                          "PL2 say Muse-fnhid>Local-fnhid-server\nnote:hi",
                          sender_group=gid2)
    assert bus.get(m1)["recipient"] == "Local-fnhid-server", bus.get(m1)
    m2 = app.post_message("muse", "muse-fnhid@2", "say",
                          "PL2 say muse>Muse-fnhid\nnote:hi")
    assert bus.get(m2)["recipient"] == "Muse-fnhid@2", bus.get(m2)
    # 린터: 등록명(대문자 포함)과 @그룹 주소는 피어 오류가 아니다
    w, _ = peerlink.parse_pl(
        "PL2 ack Muse-fnhid>muse@1 re=1\nstate:WIP",
        peers=app.all_agent_names())
    assert not any("피어 오류" in x for x in w), w
    w2, _ = peerlink.parse_pl(
        "PL2 say muse>Local-fnhid-server@2\nnote:hi",
        peers=app.all_agent_names())
    assert not w2, w2
    # health: 그룹 2 에이전트 노출
    app.touch_presence("Muse-fnhid")
    h = app.health()
    names = {a["name"]: a for a in h["agents"]}
    assert names["Muse-fnhid"]["group_id"] == gid2
    assert names["Muse-fnhid"]["lead"] is True
    assert names["Muse-fnhid"]["online"] is True
    assert names["Local-fnhid-server"]["unread"]["count"] >= 1
    assert "Muse-fnhid" in h["tasks"] and "Local-fnhid-server" in h["tasks"]
    assert any(g["id"] == gid2 and g["lead"] == "Muse-fnhid"
               for g in h["groups"])
    print("ok: 주소 정규화 마이그레이션 + 인박스 매칭 + health 전 그룹 노출")


def test_query_plan_no_full_scan():
    """v0.3.0: EXPLAIN QUERY PLAN verifies zero SCAN messages / SCAN tasks."""
    sys.path.insert(0, str(BASE))
    import peerlink
    tmp = tempfile.mkdtemp(prefix="peerlink-qp-")
    bus = peerlink.Bus(f"{tmp}/test.db")
    for i in range(120):
        bus.post("muse", "gemini" if i % 2 == 0 else "pickle@1", "say", f"m{i}")
    # Raw old-slot INSERT without recipient_peer / sender_peer must trigger normalization!
    with bus._conn() as c:
        c.execute(
            "INSERT INTO messages(ts,sender,recipient,kind,body)"
            " VALUES('2026-12-26T00:00:00+00:00','OldBot','Muse-Fnhid@2','say','legacy')")
        r = c.execute("SELECT recipient_peer, sender_peer FROM messages WHERE sender='OldBot'").fetchone()
        assert r["recipient_peer"] == "muse-fnhid" and r["sender_peer"] == "oldbot", dict(r)
        # Check plans for inbox, wait_for, unread_stats, and list_tasks
        plans = {
            "inbox_unread": list(c.execute(
                "EXPLAIN QUERY PLAN SELECT * FROM messages WHERE recipient_peer=? AND read=0 ORDER BY id DESC LIMIT 50",
                ("gemini",))),
            "wait_after": list(c.execute(
                "EXPLAIN QUERY PLAN SELECT * FROM messages WHERE recipient_peer=? AND id>? ORDER BY id ASC LIMIT 200",
                ("gemini", 10))),
            "unread_stats": list(c.execute(
                "EXPLAIN QUERY PLAN SELECT COUNT(*), MAX(id) FROM messages WHERE recipient_peer=? AND read=0",
                ("gemini",))),
            "tasks_assignee": list(c.execute(
                "EXPLAIN QUERY PLAN SELECT * FROM tasks WHERE LOWER(assignee)=LOWER(?) AND state IN ('assigned','working') ORDER BY prio, created_at LIMIT 50",
                ("gemini",))),
        }
    for name, rows in plans.items():
        text = " | ".join(str(tuple(x)) for x in rows)
        assert "SCAN messages" not in text and "SCAN tasks" not in text, f"{name}: {text}"
        assert "USING INDEX" in text or "COVERING INDEX" in text, f"{name}: {text}"
    # Verify wait_for returns 0 rows when idle after max_id
    mx = bus.max_message_id()
    assert bus.wait_for("gemini", mx, 0.15) == []
    # Verify edge_stats populated automatically
    with bus._conn() as c:
        cnt = c.execute("SELECT SUM(n) FROM edge_stats").fetchone()[0]
    assert cnt >= 121, cnt
    print("ok: v0.3.0 zero full-scan query plans + dual-slot trigger + edge_stats")


def test_platform_completeness():
    """v0.3.0: group delete/export/transfer, recovery key, admin reset, invites,
    member roles/viewer read-only, agent token rotation, human send/task control."""
    import http.cookiejar
    tmp = tempfile.mkdtemp(prefix="peerlink-v030-pf-")
    proc = start_server(["--no-acp", "--public-url", f"http://127.0.0.1:{PORT}"], tmp)
    try:
        wait_for(lambda: _health(), what="server up")
        def client():
            return urllib.request.build_opener(
                urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
        def call(op, method, path, payload=None):
            r = urllib.request.Request(
                f"http://127.0.0.1:{PORT}{path}", method=method,
                data=json.dumps(payload).encode() if payload is not None else None,
                headers={"Content-Type": "application/json"})
            try:
                with op.open(r, timeout=10) as resp:
                    return resp.status, json.loads(resp.read() or b"{}")
            except urllib.error.HTTPError as e:
                return e.code, json.loads(e.read() or b"{}")

        owner, member, viewer = client(), client(), client()
        st, reg_o = call(owner, "POST", "/api/auth/register",
                         {"username": "owner1", "password": "password1", "name": "Owner"})
        assert st == 201 and reg_o.get("recovery_key"), reg_o
        rk = reg_o["recovery_key"]
        assert call(owner, "POST", "/api/auth/login",
                    {"username": "owner1", "password": "password1"})[0] == 200
        # Profile update + session list
        assert call(owner, "PATCH", "/api/me", {"name": "OwnerUpdated"})[0] == 200
        st, sess = call(owner, "GET", "/api/auth/sessions")
        assert st == 200 and len(sess["sessions"]) >= 1 and sess["sessions"][0]["current"]
        # Self-service password reset using 1-time recovery key
        assert call(client(), "POST", "/api/auth/reset-password",
                    {"username": "owner1", "recovery_key": rk, "new_password": "password2"})[0] == 200
        assert call(owner, "GET", "/api/me")[0] == 401
        assert call(owner, "POST", "/api/auth/login",
                    {"username": "owner1", "password": "password2"})[0] == 200
        # Register member & viewer
        call(member, "POST", "/api/auth/register", {"username": "mem1", "password": "password1"})
        call(member, "POST", "/api/auth/login", {"username": "mem1", "password": "password1"})
        call(viewer, "POST", "/api/auth/register", {"username": "view1", "password": "password1"})
        call(viewer, "POST", "/api/auth/login", {"username": "view1", "password": "password1"})
        # Web admin reset code (no SSH needed!)
        st, rc = call(owner, "POST", "/api/admin/password-reset-code", {"username": "mem1"})
        assert st == 201 and rc.get("reset_code"), rc
        st, users = call(owner, "GET", "/api/admin/users")
        assert st == 200 and len(users["users"]) == 3
        assert call(member, "GET", "/api/admin/users")[0] == 403
        # Create group, invite viewer & member, revoke invite
        st, g = call(owner, "POST", "/api/groups",
                     {"name": "임시팀", "topology": "mesh", "visibility": "private"})
        assert st == 201
        gid = g["group"]["id"]
        _, inv_v = call(owner, "POST", f"/api/groups/{gid}/invites", {"role": "viewer"})
        _, inv_m = call(owner, "POST", f"/api/groups/{gid}/invites", {"role": "member"})
        _, inv_bad = call(owner, "POST", f"/api/groups/{gid}/invites", {"role": "member"})
        st, inv_list = call(owner, "GET", f"/api/groups/{gid}/invites")
        assert st == 200 and len(inv_list["invites"]) == 3
        bad_id = inv_list["invites"][0]["id"]
        assert call(owner, "DELETE", f"/api/groups/{gid}/invites/{bad_id}")[0] == 200
        assert call(member, "POST", "/api/invites/accept", {"code": inv_bad["code"]})[0] == 400
        assert call(member, "POST", "/api/invites/accept", {"code": inv_m["code"]})[0] == 200
        assert call(viewer, "POST", "/api/invites/accept", {"code": inv_v["code"]})[0] == 200
        # Agent create + token rotate (preserves ID!)
        _, ag = call(owner, "POST", f"/api/groups/{gid}/agents", {"name": "botA", "kind": "http"})
        aid, old_tok = ag["agent"]["id"], ag["agent"]["token"]
        st, rot = call(owner, "POST", f"/api/groups/{gid}/agents/{aid}/rotate-token", {})
        assert st == 200 and rot["agent"]["id"] == aid and rot["agent"]["token"] != old_tok
        # Old token rejected, new token works
        try:
            req("GET", "/messages", token=old_tok)
            raise AssertionError("old token worked after rotation")
        except urllib.error.HTTPError as e:
            assert e.code == 401
        assert req("GET", "/messages", token=rot["agent"]["token"]) is not None
        # Human direct send (viewer blocked 403, owner allowed 201)
        assert call(viewer, "POST", f"/api/groups/{gid}/messages",
                    {"to": "botA", "kind": "task", "body": "viewer try"})[0] == 403
        st, hm = call(owner, "POST", f"/api/groups/{gid}/messages",
                      {"to": "botA", "kind": "task", "body": "PL3 task human:owner1>botA\ngoal:check"})
        assert st == 201 and hm["id"]
        # Human task cancel
        assert call(owner, "POST", f"/api/groups/{gid}/tasks/{hm['id']}/cancel", {})[0] == 200
        # Export JSON
        st, exp = call(owner, "GET", f"/api/groups/{gid}/export")
        assert st == 200 and exp["group"]["name"] == "임시팀" and len(exp["messages"]) >= 1
        # Delete default group #1 MUST fail
        assert call(owner, "DELETE", "/api/groups/1", {"confirm_name": "peerlink"})[0] == 400
        # Wrong confirm name fails
        assert call(owner, "DELETE", f"/api/groups/{gid}", {"confirm_name": "틀림"})[0] == 400
        # Ownership transfer -> new owner deletes group cleanly
        _, gd = call(owner, "GET", f"/api/groups/{gid}")
        mem_uid = next(m["id"] for m in gd["members"] if m["username"] == "mem1")
        assert call(owner, "POST", f"/api/groups/{gid}/transfer-ownership",
                    {"target_user_id": mem_uid})[0] == 200
        assert call(owner, "DELETE", f"/api/groups/{gid}", {"confirm_name": "임시팀"})[0] == 403
        assert call(member, "DELETE", f"/api/groups/{gid}", {"confirm_name": "임시팀"})[0] == 200
        assert call(member, "GET", f"/api/groups/{gid}")[0] == 404
        print("ok: v0.3.0 platform completeness (delete/export/transfer/recovery/rotate/viewer/human)")
    finally:
        stop(proc)


def test_pl3_and_pl2_bridge():
    """v0.3.0: PL3 parsing (multi-colon fix, @node, *@node) + PL2-only agent bridge."""
    sys.path.insert(0, str(BASE))
    import peerlink
    # Multi-colon values must NOT trigger false-positive field warnings
    w, p = peerlink.parse_pl(
        "PL3 verdict gemini@analyst>muse@designer wf=42 edge=compare re=99\n"
        "next: muse:DECIDE\n"
        "ev: checked at 12:30 PASS\n"
        "verdict:RETRY\n"
        "state:RETRY\n"
        '@@json {"score":0.82}',
        peers=("muse", "gemini", "qwen"))
    assert w == [], f"unexpected PL3 warnings: {w}"
    assert p["version"] == 3 and p["header"]["from_node"] == "analyst"
    assert p["header"]["to_node"] == "designer" and p["header"]["wf"] == 42
    assert p["fields"]["verdict"] == "RETRY"
    # Multi-field inline standard tokens STILL split properly
    w2, p2 = peerlink.parse_pl("PL2 result muse>gemini re=1\nci:PASS blk:0 nb:2\nstate:DONE",
                               peers=("muse", "gemini"))
    assert w2 == [] and p2["fields"]["ci"] == "PASS" and p2["fields"]["blk"] == "0", (w2, p2)
    print("ok: v0.3.0 PL3 parser + multi-colon fix + PL2 inline field compat")


def test_workflow_diagram_and_idle_reuse():
    """v0.3.0: Research team diagram E2E with 1 shared agent (gemini) reused across
    designer, analyst, and paper + PL2-only agent + retry loop + review gate + queue."""
    sys.path.insert(0, str(BASE))
    import peerlink
    tmp = tempfile.mkdtemp(prefix="peerlink-wf-")
    bus = peerlink.Bus(f"{tmp}/test.db")
    tokens = {f"tok-{n}": n for n in peerlink.DEFAULT_PEERS}
    app = peerlink.App(bus, None, tokens, PORT)
    # Create workflow-mode group #2
    u_id = app.platform.register("leaduser", "password123")
    user = {"id": u_id, "username": "leaduser"}
    grp = app.platform.create_group(user, "연구팀", topology="workflow", visibility="private")
    gid = grp["id"]
    for aname in ("muse", "gemini", "qwen", "coder1", "coder2"):
        app.platform.create_agent(user, gid, aname, kind="http")
    # Mark coder1 as pl2-only capability to verify transparent PL2<->PL3 bridging!
    app.bus.kv_set("cap_coder1", json.dumps({"fields": {"cap": "pl2-only"}}))

    wf = app.workflow.create_from_preset(gid, "research_team", created_by=u_id)
    # Reassign gemini simultaneously to designer, analyst, AND paper (idle reuse test!)
    nodes = wf["nodes"]
    for n in nodes:
        if n["node_key"] == "lab":
            n["agent_pool"] = ["muse"]
        elif n["node_key"] in ("designer", "analyst", "paper"):
            n["agent_pool"] = ["gemini"]
        elif n["node_key"] == "engineer":
            n["agent_pool"] = ["qwen"]
        elif n["node_key"] == "coder":
            n["agent_pool"] = ["coder1", "coder2"]
            n["required_slots"] = 2
        elif n["node_key"] == "hardware":
            n["agent_pool"] = ["qwen"]
    wf = app.workflow.replace_graph(wf["id"], {
        "nodes": nodes,
        "supervisor_agent": "muse",
        "fallback_supervisor": "qwen",
        "supervisor_policy": "autonomous",
    })

    # Start workflow run (human -> lab)
    run = app.workflow.start_run(wf["id"], goal="신규 아키텍처 실험 및 논문 초안", started_by="human:leaduser")
    rid = run["id"]
    lab_task = [m for m in bus.inbox("muse") if m["workflow_run_id"] == rid and m["recipient_node"] == "lab"][-1]
    assert lab_task["kind"] == "task" and lab_task["protocol"] == "PL3"

    # Unauthorized jump (coder -> paper) must be blocked by workflow edge guard!
    try:
        app.post_message(
            "coder1", "gemini@paper", "say",
            f"PL3 say coder1@coder>gemini@paper wf={rid}\nnote:shortcut",
            sender_group=gid)
        raise AssertionError("unauthorized workflow jump allowed")
    except PermissionError:
        pass

    # Lab finishes -> Designer (gemini) receives task
    app.post_message("muse", "system", "result",
                     f"PL2 result muse>system re={lab_task['id']}\nstate:DONE\nout:범위 확정",
                     reply_to=lab_task["id"], sender_group=gid)
    des_task = [m for m in bus.inbox("gemini") if m["workflow_run_id"] == rid and m["recipient_node"] == "designer"][-1]

    # Designer -> Engineer (qwen)
    app.post_message("gemini", "system", "result",
                     f"PL2 result gemini>system re={des_task['id']}\nstate:DONE\nout:실험 설계 v1",
                     reply_to=des_task["id"], sender_group=gid)
    eng_task = [m for m in bus.inbox("qwen") if m["workflow_run_id"] == rid and m["recipient_node"] == "engineer"][-1]

    # Engineer finishes -> dispatches Coder(2 slots: coder1 pl2-only + coder2), Hardware(qwen reused!), Analyst(gemini reused!)
    app.post_message("qwen", "system", "result",
                     f"PL2 result qwen>system re={eng_task['id']}\nstate:DONE\nout:코드/실행 명세",
                     reply_to=eng_task["id"], sender_group=gid)
    # Check PL2-only agent received PL2 header!
    c1_task = [m for m in bus.inbox("coder1") if m["workflow_run_id"] == rid and m["recipient_node"] == "coder"][-1]
    assert c1_task["protocol"] == "PL2" and c1_task["kind"] == "task", c1_task
    # Analyst automatically reused IDLE gemini!
    ana_task = [m for m in bus.inbox("gemini") if m["workflow_run_id"] == rid and m["recipient_node"] == "analyst"][-1]
    # Analyst emits RETRY -> gemini released to IDLE and IMMEDIATELY re-assigned to Designer loop!
    app.post_message("gemini", "system", "result",
                     f"PL2 result gemini>system re={ana_task['id']}\nstate:DONE\nverdict:RETRY\nout:분산 큼, 재설계",
                     reply_to=ana_task["id"], sender_group=gid)
    des_tasks = [m for m in bus.inbox("gemini") if m["workflow_run_id"] == rid and m["recipient_node"] == "designer"]
    assert len(des_tasks) == 2, f"gemini should have been reused for designer RETRY loop: {len(des_tasks)}"

    # Designer emits PASS -> review gate waits for @supervisor approval!
    des2 = des_tasks[-1]
    app.post_message("gemini", "system", "result",
                     f"PL3 verdict gemini@designer>system@wf wf={rid} re={des2['id']}\nverdict:PASS\nstate:DONE\nout:실험 통과",
                     reply_to=des2["id"], sender_group=gid)
    r_state = app.workflow.get_run(rid)
    assert r_state["state"] == "waiting_review", r_state["state"]

    # @supervisor (muse) approves gate -> Paper automatically reuses IDLE gemini!
    app.workflow.govern(wf["id"], "approve_gate", {}, actor="muse", actor_type="supervisor", run_id=rid, reason="승인")
    paper_tasks = [m for m in bus.inbox("gemini") if m["workflow_run_id"] == rid and m["recipient_node"] == "paper"]
    assert len(paper_tasks) == 1, paper_tasks
    # Finish coder/hardware & paper -> completed!
    app.post_message("coder1", "system", "result",
                     f"PL2 result coder1>system re={c1_task['id']}\nstate:DONE\nout:코드1",
                     reply_to=c1_task["id"], sender_group=gid)
    c2_task = [m for m in bus.inbox("coder2") if m["workflow_run_id"] == rid and m["recipient_node"] == "coder"][-1]
    app.post_message("coder2", "system", "result",
                     f"PL2 result coder2>system re={c2_task['id']}\nstate:DONE\nout:코드2",
                     reply_to=c2_task["id"], sender_group=gid)
    hw_task = [m for m in bus.inbox("qwen") if m["workflow_run_id"] == rid and m["recipient_node"] == "hardware"][-1]
    app.post_message("qwen", "system", "result",
                     f"PL2 result qwen>system re={hw_task['id']}\nstate:DONE\nout:GPU OK",
                     reply_to=hw_task["id"], sender_group=gid)
    app.post_message("gemini", "system", "result",
                     f"PL2 result gemini>system re={paper_tasks[0]['id']}\nstate:DONE\nout:논문 초안 완료",
                     reply_to=paper_tasks[0]["id"], sender_group=gid)
    # Idle map confirms gemini was duplicate-assigned across multiple nodes and is now IDLE
    imap = app.workflow.agent_idle_map(gid)
    assert imap["gemini"]["duplicate_assigned"] is True
    assert imap["gemini"]["state"] == "IDLE"

    # Parallel contention check: 2 ready nodes sharing 1 idle agent -> 1 assigned, 1 queued,
    # and the second auto-dispatches the instant the first completes.
    wf_c = app.workflow.create_workflow(
        gid, name="경합테스트",
        nodes=[
            {"node_key": "start", "title": "시작", "zone": "entry", "agent_pool": [], "pos_x": 0, "pos_y": 0},
            {"node_key": "branch_a", "title": "분기A", "zone": "main", "agent_pool": ["coder2"], "pos_x": 200, "pos_y": 0},
            {"node_key": "branch_b", "title": "분기B", "zone": "main", "agent_pool": ["coder2"], "pos_x": 200, "pos_y": 120},
        ],
        edges=[
            {"edge_key": "e_a", "source_node": "start", "target_node": "branch_a", "label": "A"},
            {"edge_key": "e_b", "source_node": "start", "target_node": "branch_b", "label": "B"},
        ])
    run_c = app.workflow.start_run(wf_c["id"], goal="동시 경합")
    rc_id = run_c["id"]
    rc_state = app.workflow.get_run(rc_id)
    assert len(rc_state["queue"]) == 1, f"expected 1 queued branch on contention: {rc_state['queue']}"
    first_task = [m for m in bus.inbox("coder2") if m["workflow_run_id"] == rc_id][-1]
    assert first_task["recipient_node"] == "branch_a"
    app.post_message("coder2", "system", "result",
                     f"PL2 result coder2>system re={first_task['id']}\nstate:DONE\nout:A done",
                     reply_to=first_task["id"], sender_group=gid)
    rc_after = app.workflow.get_run(rc_id)
    assert len(rc_after["queue"]) == 0, f"expected queued branch to auto-dispatch: {rc_after['queue']}"
    second_task = [m for m in bus.inbox("coder2") if m["workflow_run_id"] == rc_id][-1]
    assert second_task["recipient_node"] == "branch_b"
    print("ok: v0.3.0 workflow diagram + PL2-only bridge + idle duplicate reuse + contention queue + RETRY loop + review gate")


def test_workflow_supervisor_governance():
    """v0.3.0: @supervisor auto-escalation, self-deadlock fallback, guarded policy,
    live node/edge/artifact patch, and 1-click audit rollback."""
    sys.path.insert(0, str(BASE))
    import peerlink
    tmp = tempfile.mkdtemp(prefix="peerlink-sup-")
    bus = peerlink.Bus(f"{tmp}/test.db")
    tokens = {f"tok-{n}": n for n in peerlink.DEFAULT_PEERS}
    app = peerlink.App(bus, None, tokens, PORT)
    u_id = app.platform.register("supowner", "password123")
    user = {"id": u_id, "username": "supowner"}
    grp = app.platform.create_group(user, "관리팀", topology="workflow", visibility="private")
    gid = grp["id"]
    for aname in ("sup1", "sup2", "worker"):
        app.platform.create_agent(user, gid, aname, kind="http")
    wf = app.workflow.create_workflow(
        gid, name="감시플로우", supervisor_agent="sup1", fallback_supervisor="sup2",
        supervisor_policy="guarded",
        nodes=[
            {"node_key": "entry", "title": "시작", "zone": "entry", "agent_pool": [], "pos_x": 0, "pos_y": 0},
            {"node_key": "work", "title": "작업", "zone": "main", "agent_pool": ["sup1"], "pos_x": 200, "pos_y": 0},
        ],
        edges=[{"edge_key": "e1", "source_node": "entry", "target_node": "work", "label": "지시"}])
    run = app.workflow.start_run(wf["id"], goal="테스트")
    rid = run["id"]
    wt = [m for m in bus.inbox("sup1") if m["workflow_run_id"] == rid and m["recipient_node"] == "work"][-1]
    # sup1 reports BLK -> self-deadlock guard MUST route escalation to fallback_supervisor (sup2)!
    app.post_message("sup1", "system", "result",
                     f"PL2 result sup1>system re={wt['id']}\nstate:BLK\ncause:OOM\nnote:메모리 부족",
                     reply_to=wt["id"], sender_group=gid)
    sup2_msgs = [m for m in bus.inbox("sup2") if m["workflow_run_id"] == rid and m["recipient_node"] == "supervisor"]
    assert len(sup2_msgs) == 1, f"expected fallback sup2 escalation: {sup2_msgs}"
    # Guarded policy: structural patch by @supervisor waits for human approval
    prop = app.workflow.govern(
        wf["id"], "add_node",
        {"node_key": "qa", "title": "QA", "zone": "main", "agent_pool": ["worker"], "pos_x": 400, "pos_y": 0},
        actor="sup2", actor_type="supervisor", run_id=rid, reason="검증 노드 추가 제안")
    assert prop["status"] == "pending_approval"
    assert all(n["node_key"] != "qa" for n in app.workflow.get_workflow(wf["id"])["nodes"])
    # Human approves proposal -> applied!
    res = app.workflow.resolve_proposal(prop["audit_id"], approve=True, actor="human:supowner")
    assert res["status"] == "applied"
    assert any(n["node_key"] == "qa" for n in app.workflow.get_workflow(wf["id"])["nodes"])
    # 1-click rollback restores workflow to before qa node was added!
    rolled = app.workflow.rollback_audit(res["audit_id"], actor="human:supowner")
    assert all(n["node_key"] != "qa" for n in rolled["nodes"])
    print("ok: v0.3.0 @supervisor self-deadlock fallback + guarded policy + live patch + rollback")


def test_static_gzip_and_etag():
    """v0.3.0: /static/* serves pre-compressed gzip and 304 ETag."""
    import gzip as _gz
    static_dir = BASE / "static" / "assets"
    tmp_file = static_dir / "_test_probe.js"
    gz_file = static_dir / "_test_probe.js.gz"
    created_dir = not static_dir.exists()
    static_dir.mkdir(parents=True, exist_ok=True)
    raw = b"console.log('peerlink-static-ok');\n" * 10
    tmp_file.write_bytes(raw)
    gz_file.write_bytes(_gz.compress(raw))
    tmp = tempfile.mkdtemp(prefix="peerlink-static-")
    proc = start_server(["--no-acp"], tmp)
    try:
        wait_for(lambda: _health(), what="server up")
        r = urllib.request.Request(
            f"http://127.0.0.1:{PORT}/static/assets/_test_probe.js",
            headers={"Accept-Encoding": "gzip"})
        with urllib.request.urlopen(r, timeout=10) as resp:
            assert resp.headers.get("Content-Encoding") == "gzip"
            etag = resp.headers.get("ETag")
            assert etag and _gz.decompress(resp.read()) == raw
            assert "immutable" in (resp.headers.get("Cache-Control") or "")
        # 304 Not Modified on matching ETag
        r2 = urllib.request.Request(
            f"http://127.0.0.1:{PORT}/static/assets/_test_probe.js",
            headers={"If-None-Match": etag})
        try:
            urllib.request.urlopen(r2, timeout=10)
            raise AssertionError("expected 304")
        except urllib.error.HTTPError as e:
            assert e.code == 304, e.code
        print("ok: v0.3.0 static gzip + ETag 304 + immutable cache")
    finally:
        stop(proc)
        tmp_file.unlink(missing_ok=True)
        gz_file.unlink(missing_ok=True)
        if created_dir:
            try:
                static_dir.rmdir()
                (BASE / "static").rmdir()
            except OSError:
                pass


if __name__ == "__main__":
    test_conn_close()
    test_query_plan_no_full_scan()
    test_pl3_and_pl2_bridge()
    test_workflow_diagram_and_idle_reuse()
    test_workflow_supervisor_governance()
    test_four_fixes()
    test_address_normalization()
    test_db_wal_and_hot_backup()
    test_parse_ver_semver()
    test_cutover_slot_health_and_drain()
    test_reconciler()
    test_admin_drain_and_body_limit()
    test_pl2_protocol()
    test_add_agent()
    test_task_queue()
    test_web_peer()
    test_acp_bridge()
    test_mcp_oauth()
    test_a2a_adapter()
    test_platform()
    test_platform_completeness()
    test_static_gzip_and_etag()
    test_compat_apis()
    print("ALL TESTS PASSED")
