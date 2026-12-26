"""CLI client and argument parser for peerlink."""
from __future__ import annotations

import argparse
import json
import os
import socket as _socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

from . import AGENT_KINDS, DATA_DIR, DEFAULT_DB, DEFAULT_PORT, VERSION
from .http_api import serve
from .mcp_oauth import fmt_msg
from .protocol import apply_think_routing, lint_pl


def _tunnel_base():
    host = os.environ.get("PEERLINK_SSH_HOST", "").strip()
    if not host:
        cfg = DATA_DIR / "ssh-host.txt"
        host = cfg.read_text(encoding="utf-8").strip() if cfg.exists() else ""
    if not host:
        return None
    port = 18765

    def _up():
        try:
            with _socket.create_connection(("127.0.0.1", port), timeout=2):
                return True
        except OSError:
            return False

    if not _up():
        try:
            subprocess.Popen(
                ["ssh", "-F", str(Path.home() / ".ssh" / "config"),
                 "-o", "ServerAliveInterval=10", "-N",
                 "-L", f"{port}:127.0.0.1:8765", host],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                start_new_session=True)
        except OSError:
            return None
        for _ in range(20):
            if _up():
                break
            time.sleep(0.5)
    return f"http://127.0.0.1:{port}" if _up() else None


def api(args, method, path, payload=None):
    token = ""
    for name in ("token-muse.txt", "token.txt"):
        if (DATA_DIR / name).exists():
            token = (DATA_DIR / name).read_text(encoding="utf-8").strip()
            break
    server = args.server
    if not server and (DATA_DIR / "server-url.txt").exists():
        server = (DATA_DIR / "server-url.txt").read_text(encoding="utf-8").strip()
    base = (server or f"http://127.0.0.1:{args.port}").rstrip("/")
    if base.startswith("https://"):
        try:
            with urllib.request.urlopen(f"{base}/health", timeout=8) as r:
                r.read()
        except Exception:
            tunnel = _tunnel_base()
            if tunnel:
                print("peerlink 공개 경로 무응답, SSH 터널로 우회", file=sys.stderr)
                base = tunnel
    req = urllib.request.Request(
        f"{base}{path}", method=method,
        data=json.dumps(payload).encode() if payload is not None else None,
        headers={"Content-Type": "application/json",
                 "X-Peerlink-Token": token})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", "replace")
        try:
            detail = json.loads(detail).get("error", detail)
        except Exception:
            pass
        sys.exit(f"오류 ({e.code}): {detail}")
    except urllib.error.URLError as e:
        sys.exit(f"peerlink 서버에 연결 못 함 ({e}). 먼저 `peerlink.py serve` 실행.")


def agent_snippet(name, kind, token, public_url):
    pub = (public_url or "").rstrip("/")
    http_base = pub + "/peerlink" if pub.endswith(":8443") else pub
    lines = [f"피어 '{name}' 추가 완료 (kind={kind}). 토큰은 지금 한 번만 표시된다:",
             f"  PEERLINK_TOKEN={token}", ""]
    if kind == "mcp":
        lines += ["MCP 설정 (mcp_config.json 등):",
                  json.dumps({"mcpServers": {"peerlink": {
                      "serverUrl": f"{pub}/mcp",
                      "headers": {"Authorization": f"Bearer {token}"}}}},
                      ensure_ascii=False, indent=2),
                  "OAuth 클라이언트면: peerlink.py pair --peer " + name +
                  " 로 페어링 코드 발급 후 동의 화면에 입력.", ""]
    elif kind == "a2a":
        lines += [f"A2A Agent Card: {pub}/.well-known/agent-card.json",
                  f"엔드포인트: POST {pub}/a2a  (Authorization: Bearer <토큰>)",
                  "수신 피어는 message.metadata.to, 종류는 metadata.kind.", ""]
    elif kind == "openai":
        lines += [f"OpenAI 호환 base_url: {pub}/v1  api_key=<토큰>",
                  "model 이름 = 상대 피어 이름 (예: muse).", ""]
    elif kind == "claude":
        lines += [f"Claude 호환 base_url: {pub}  api_key=<토큰>",
                  "model 이름 = 상대 피어 이름 (예: muse).", ""]
    elif kind == "acp":
        lines += ["ACP 어댑터 환경변수:",
                  f"  PEERLINK_URL={http_base}",
                  "  PEERLINK_TOKEN=<토큰>",
                  "  PEERLINK_TARGET=muse",
                  "명령: python3 acp_adapter.py", ""]
    else:
        lines += [f"HTTP 베이스: {http_base}",
                  "인증 헤더: X-Peerlink-Token: <토큰>",
                  f'보내기: POST {http_base}/messages {{"to":"muse","kind":"ask","body":"PL3 ask {name}>muse\\nq:..."}}',
                  f"인박스: GET {http_base}/inbox?peer={name}&unread=1", ""]
    lines += ["공통: 본문은 PL3/PL2 형식(PROTOCOL.md, PL1 수신 허용).",
              f"제거: peerlink.py remove-agent {name}"]
    return "\n".join(lines)


def cli(args):
    if args.cmd == "add-agent":
        res = api(args, "POST", "/agents", {"name": args.name, "kind": args.kind})
        print(agent_snippet(res["name"], res["kind"], res["token"], res.get("public_url")))
        print("현재 피어:", ", ".join(res["peers"]))
        return 0
    if args.cmd == "remove-agent":
        res = api(args, "POST", "/agents/remove", {"name": args.name})
        print(f"피어 '{res['name']}' 제거 완료 (토큰 폐기). 현재 피어:",
              ", ".join(res["peers"]))
        return 0
    if args.cmd == "list-agents":
        for peer in api(args, "GET", "/health").get("peers", []):
            print(peer)
        return 0
    if args.cmd == "lint":
        body = sys.stdin.read()
        try:
            peers = api(args, "GET", "/health").get("peers")
        except SystemExit:
            peers = None
        errors, parsed = lint_pl(body, peers=peers)
        ver = parsed.get("version")
        if errors:
            for e in errors:
                print(f"PL{ver or '?'} 경고: {e}")
            return 1
        print(f"PL{ver} ok: {parsed['header']} fields={sorted(parsed['fields'])}"
              + (f" json={parsed['json']}" if parsed.get("json") else ""))
        return 0
    if args.cmd == "pair":
        res = api(args, "POST", "/pair", {"peer": args.peer})
        print(f"MCP URL: {res['mcp_url']}")
        print(f"페어링 코드: {res['pairing_code']} ({res['expires_in'] // 60}분 유효, 1회용)")
        return 0
    if args.cmd == "reset-code":
        res = api(args, "POST", "/password-reset-code", {"username": args.username})
        print(f"재설정 코드: {res['reset_code']} ({res['expires_in'] // 60}분 유효, 1회용)")
        print(f"{args.username} 본인에게만 직접 전달해줘. "
              "대시보드 로그인 화면 '비밀번호를 잊었어요'에서 "
              "아이디+코드+새 비밀번호로 재설정하면 돼.")
        return 0
    if args.cmd == "status":
        print(json.dumps(api(args, "GET", "/health"), ensure_ascii=False, indent=2))
        return 0
    if args.cmd in ("send", "ask", "task"):
        kind = {"send": "say", "ask": "ask", "task": "task"}[args.cmd]
        body = apply_think_routing(
            args.body, think=getattr(args, "think", None),
            think_floor=getattr(args, "think_floor", None),
            think_ceiling=getattr(args, "think_ceiling", None),
            think_budget=getattr(args, "think_budget", None))
        payload = {"from": args.sender, "to": args.to, "kind": kind, "body": body}
        if getattr(args, "prio", None) is not None:
            payload["prio"] = args.prio
        if getattr(args, "re", None) is not None:
            payload["re"] = args.re
            payload["reply_to"] = args.re
        res = api(args, "POST", "/messages", payload)
        mid = res["id"]
        print(f"보냄 #{mid} ({kind})")
        if args.wait:
            deadline = time.time() + args.wait
            seen = set()
            while time.time() < deadline:
                msgs = api(args, "GET", "/messages?limit=100")["messages"]
                replies = [m for m in msgs if m.get("reply_to") == mid]
                for r in replies:
                    if r["id"] not in seen:
                        seen.add(r["id"])
                        print("\n" + fmt_msg(r))
                orig = next((m for m in msgs if m["id"] == mid), None)
                if orig and orig["status"] in ("answered", "delivered"):
                    return 0
                time.sleep(1.0)
            print(f"(대기 시간 초과, #{mid}는 아직 처리 중일 수 있음)")
        return 0
    if args.cmd == "reply":
        payload = {"from": args.sender, "to": args.to, "kind": "result",
                   "body": args.body, "reply_to": args.id, "re": args.id}
        if getattr(args, "prio", None) is not None:
            payload["prio"] = args.prio
        res = api(args, "POST", "/messages", payload)
        print(f"답장 보냄 #{res['id']} (reply_to=#{args.id})")
        return 0
    if args.cmd == "inbox":
        path = f"/inbox?peer={args.peer}" + ("&unread=1" if args.unread else "")
        msgs = api(args, "GET", path)["messages"]
        if not msgs:
            print("인박스 비어 있음")
        for m in msgs:
            print(fmt_msg(m) + "\n")
            if args.mark_read:
                api(args, "POST", f"/messages/{m['id']}/read", {})
        return 0
    if args.cmd == "log":
        for m in api(args, "GET", f"/messages?limit={args.limit}")["messages"]:
            print(fmt_msg(m) + "\n")
        return 0
    if args.cmd == "tasks":
        path = f"/tasks?assignee={args.peer}" + ("" if args.open else "&open=0")
        print(json.dumps(api(args, "GET", path), ensure_ascii=False, indent=2))
        return 0
    if args.cmd in ("claim", "heartbeat"):
        res = api(args, "POST", f"/tasks/{args.cmd}",
                  {"message_id": args.id, "lease_seconds": args.lease_seconds})
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0
    return 0


def main():
    p = argparse.ArgumentParser(prog="peerlink", description=__doc__)
    p.add_argument("--port", type=int, default=DEFAULT_PORT)
    p.add_argument("--server", default=None, help="서버 베이스 URL")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("serve", help="서버 실행")
    s.add_argument("--db", default=str(DEFAULT_DB))
    s.add_argument("--bind", default="127.0.0.1")
    s.add_argument("--slot", choices=["a", "b"], default=None)
    s.add_argument("--admin-port", type=int, default=None)
    s.add_argument("--public-url", default=None)
    s.add_argument("--no-acp", action="store_true")
    s.add_argument("--acp-cmd", default=None)
    s.add_argument("--poll-interval", type=int, default=120)
    s.add_argument("--retry-interval", type=int, default=60)

    sub.add_parser("status", help="서버·피어 상태")
    sub.add_parser("version", help="버전 출력")
    c = sub.add_parser("add-agent", help="새 피어 추가")
    c.add_argument("name")
    c.add_argument("--kind", choices=list(AGENT_KINDS), default="http")
    c = sub.add_parser("remove-agent", help="추가 피어 제거")
    c.add_argument("name")
    sub.add_parser("list-agents", help="현재 피어 목록")
    c = sub.add_parser("pair", help="MCP 커넥터 페어링 코드 발급")
    c.add_argument("--peer", default="gemini")
    c = sub.add_parser("reset-code", help="대시보드 비밀번호 재설정 코드 발급")
    c.add_argument("username")
    sub.add_parser("lint", help="PL1/PL2/PL3 형식 검사 (stdin)")
    for name, help_ in [("send", "say 전송"), ("ask", "ask 전송"), ("task", "task 전송")]:
        c = sub.add_parser(name, help=help_)
        c.add_argument("body")
        c.add_argument("--from", dest="sender", default="muse")
        c.add_argument("--to", default="pickle")
        c.add_argument("--wait", type=int, default=0)
        c.add_argument("--think", choices=["auto", "off", "low", "med", "high"], default=None)
        c.add_argument("--think-floor", choices=["off", "low", "med", "high"], default=None)
        c.add_argument("--think-ceiling", choices=["off", "low", "med", "high"], default=None)
        c.add_argument("--think-budget", type=int, default=None)
        c.add_argument("--prio", type=int, choices=[0, 1, 2, 3], default=None)
        c.add_argument("--re", type=int, default=None)
    c = sub.add_parser("reply", help="ask/task에 답장")
    c.add_argument("id", type=int)
    c.add_argument("body")
    c.add_argument("--from", dest="sender", default="muse")
    c.add_argument("--to", default="pickle")
    c.add_argument("--prio", type=int, choices=[0, 1, 2, 3], default=None)
    c = sub.add_parser("inbox", help="인박스 확인")
    c.add_argument("--peer", default="muse")
    c.add_argument("--unread", action="store_true")
    c.add_argument("--mark-read", action="store_true")
    c = sub.add_parser("log", help="전체 메시지 로그")
    c.add_argument("--limit", type=int, default=50)
    c = sub.add_parser("tasks", help="피어별 열린 작업")
    c.add_argument("--peer", default="muse")
    c.add_argument("--open", action="store_true", default=True)
    c.add_argument("--all", dest="open", action="store_false")
    for name, help_ in [("claim", "작업 claim"), ("heartbeat", "작업 lease 연장")]:
        c = sub.add_parser(name, help=help_)
        c.add_argument("id", type=int)
        c.add_argument("--lease-seconds", type=int, default=None)

    args = p.parse_args()
    if args.cmd == "version":
        print(VERSION)
        return 0
    if args.cmd == "serve":
        serve(args)
        return 0
    return cli(args)
