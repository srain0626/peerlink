#!/usr/bin/env python3
"""ACP(Agent Client Protocol) stdio 어댑터.

ACP 클라이언트(에디터 등)가 이 스크립트를 에이전트로 실행하면, 프롬프트를
peerlink 상대 피어에게 ask로 보내고 회신을 session/update로 스트리밍한다.

환경변수:
  PEERLINK_URL    기본 http://127.0.0.1:8765
  PEERLINK_TOKEN  내 피어 토큰 (필수)
  PEERLINK_TARGET 상대 피어 이름 (기본 pickle)
"""
import json
import os
import sys
import time
import urllib.request

URL = os.environ.get("PEERLINK_URL",
                     "http://127.0.0.1:8765").rstrip("/")
TOKEN = os.environ.get("PEERLINK_TOKEN", "")
TARGET = os.environ.get("PEERLINK_TARGET", "pickle")


def send(obj):
    sys.stdout.write(json.dumps(obj, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def api(method, path, payload=None):
    req = urllib.request.Request(
        URL + path, method=method,
        data=json.dumps(payload).encode() if payload is not None else None,
        headers={"Content-Type": "application/json",
                 "X-Peerlink-Token": TOKEN})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read() or b"{}")


def ask_peer(prompt, timeout=600):
    mid = api("POST", "/messages",
              {"to": TARGET, "kind": "ask", "body": prompt})["id"]
    deadline = time.time() + timeout
    while time.time() < deadline:
        data = api("GET", f"/wait?after={mid}&timeout=25")
        for m in data.get("messages", []):
            if m["sender"] == TARGET and m["id"] > mid:
                return m["body"]
    return f"({TARGET} 회신 대기 시간 초과)"


def main():
    session_id = "peerlink-1"
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            continue
        method, mid, params = msg.get("method"), msg.get("id"), msg.get("params") or {}
        if method == "initialize":
            send({"jsonrpc": "2.0", "id": mid, "result": {
                "protocolVersion": params.get("protocolVersion", 1),
                "agentCapabilities": {"loadSession": False},
                "authMethods": []}})
        elif method == "session/new":
            send({"jsonrpc": "2.0", "id": mid,
                  "result": {"sessionId": session_id}})
        elif method == "session/prompt":
            prompt = "\n".join(
                b.get("text", "") for b in params.get("prompt", [])
                if isinstance(b, dict) and b.get("type") == "text")
            reply = ask_peer(prompt)
            send({"jsonrpc": "2.0", "method": "session/update", "params": {
                "sessionId": params.get("sessionId", session_id),
                "update": {"sessionUpdate": "agent_message_chunk",
                           "content": {"type": "text", "text": reply}}}})
            send({"jsonrpc": "2.0", "id": mid,
                  "result": {"stopReason": "end_turn"}})
        elif method == "session/cancel":
            pass
        elif mid is not None:
            send({"jsonrpc": "2.0", "id": mid, "error": {
                "code": -32601, "message": f"method not found: {method}"}})


if __name__ == "__main__":
    main()
