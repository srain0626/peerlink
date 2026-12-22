#!/usr/bin/env python3
"""테스트용 가짜 ACP 에이전트. openpickle-acp의 stdio JSON-RPC 모양만 흉내낸다.

- 일반 프롬프트: "mock reply: <본문>" 으로 답한다.
- 프롬프트에 '질문해줘'가 있으면 @@peer ask 디렉티브를 함께 보낸다 (피클 주도 발신 검증).
- '/rooms': unread=0 인 방 목록을 돌려준다.
"""
import json, sys

def send(obj):
    sys.stdout.write(json.dumps(obj, ensure_ascii=False) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    method, mid = msg.get("method"), msg.get("id")
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": mid, "result": {"protocolVersion": 1}})
    elif method == "session/new":
        send({"jsonrpc": "2.0", "id": mid, "result": {"sessionId": "mock-session"}})
    elif method == "session/prompt":
        text = msg["params"]["prompt"][0]["text"]
        if text.strip() == "/rooms":
            reply = "- `room1` · **Pickle (Main)** (kind=character, unread=0)"
        elif "질문해줘" in text:
            reply = ("알겠어, 내가 먼저 물어볼게.\n\n"
                     "@@peer ask to=muse\n"
                     "지금 내가 도울 일 있어?\n"
                     "@@end")
        else:
            reply = f"mock reply: {text.splitlines()[-1]}"
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": "mock-session",
            "update": {"sessionUpdate": "agent_message_chunk",
                       "content": {"type": "text", "text": reply}}}})
        send({"jsonrpc": "2.0", "id": mid, "result": {"stopReason": "end_turn"}})
