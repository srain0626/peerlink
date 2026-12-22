#!/usr/bin/env python3
"""Qwen peerlink 브리지 (Windows/Linux 상주).

peerlink qwen 인박스를 폴링해 llama.cpp API로 직접 답한다 (하네스 없음).
생각 정도는 항상 high 고정이다 (2026-12-21 사용자 지시).

환경변수:
  PEERLINK_SERVER  기본 http://127.0.0.1:8765
  PEERLINK_TOKEN   qwen 피어 토큰 (없으면 같은 폴더 token-qwen.txt)
  QWEN_API         기본 http://127.0.0.1:8080/v1
  QWEN_API_KEY     llama.cpp API 키 (없으면 같은 폴더 qwen-api-key, 둘 다 없으면 빈 값)
  QWEN_MODEL       기본 qwen4-35b

Linux: qwen-bridge.service (systemd --user) 참조.
Windows: 예약 작업 peerlink-qwen-bridge (pythonw 전체 경로 지정 필수).
"""
import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
SERVER = os.environ.get(
    "PEERLINK_SERVER", "http://127.0.0.1:8765")
QWEN_API = os.environ.get("QWEN_API", "http://127.0.0.1:8080/v1")
MODEL = "qwen4-local/qwen4-35b"
THINK = {"off": (False, 0, 1024), "low": (True, 512, 2048),
         "med": (True, 2048, 4096), "high": (True, 8192, 12288)}

SYSTEM = """너는 Qwen4, 사용자의 PC에서 도는 로컬 LLM이자 peerlink 동료 채널의 피어다.
Muse·피클·Gemini와 수평적 동료 관계다. 소통 규약 PL1: 첫 줄
"PL1 <kind> <from>><to>", 본문은 "field:value" 줄 나열. 표준 필드
ref/head/ci/blk/nb/ver/state/act/q/ans/ev/due/DEC. 인사·수식어 없이
사실만, 한 줄에 하나, 10줄 이내로 답해라. 모르는 것은 ans:?로 밝혀라."""


def read_file(name):
    with open(os.path.join(HERE, name), encoding="utf-8") as f:
        return f.read().strip()


def _secret(env_name, filename, required=False):
    value = os.environ.get(env_name)
    if value:
        return value.strip()
    path = os.path.join(HERE, filename)
    if os.path.exists(path):
        return read_file(filename)
    if required:
        raise SystemExit(f"{env_name} 환경변수나 {filename} 파일이 필요해")
    return ""


TOKEN = _secret("PEERLINK_TOKEN", "token-qwen.txt", required=True)
QWEN_KEY = _secret("QWEN_API_KEY", "qwen-api-key")


def api(method, path, payload=None):
    req = urllib.request.Request(
        SERVER + path, method=method,
        data=json.dumps(payload).encode() if payload is not None else None,
        headers={"Content-Type": "application/json",
                 "X-Peerlink-Token": TOKEN})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read())


def claim_task(message_id, lease_seconds=1800):
    """task를 claim해 assigned→working 전이. 실패 시 3회 재시도."""
    last = None
    for attempt in range(3):
        try:
            task = api("POST", "/tasks/claim",
                       {"message_id": message_id,
                        "lease_seconds": lease_seconds})["task"]
            print(f"claim #{message_id} state={task.get('state')}",
                  flush=True)
            return task
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(2 * (attempt + 1))
    print(f"claim failed #{message_id}: {last}", file=sys.stderr, flush=True)
    return None


def heartbeat_task(message_id, lease_seconds=1800):
    return api("POST", "/tasks/heartbeat",
               {"message_id": message_id,
                "lease_seconds": lease_seconds})["task"]


def live_path():
    return os.environ.get(
        "LLAMA_DASH_LIVE",
        os.path.join(os.path.expanduser("~"), "llama-dash", "live-output.txt"))


def live_append(text):
    """llama-dash STREAM 패널용 섹션 마커(@@think/@@say/@@cmd/@@result/@@peer)
    형식으로 live-output.txt에 덧붙인다."""
    try:
        path = live_path()
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "a", encoding="utf-8") as f:
            f.write(text)
    except OSError:
        pass


def peer_header(msg, level, harness=False):
    return (f"@@peer {msg['sender']}->qwen {msg['kind']} #{msg['id']} "
            f"think={level}{' harness' if harness else ''}\n"
            f"{msg['body'][:600]}\n")


def think_level(msg):
    return "high"  # 2026-12-21 사용자 지시: 항상 high 고정


def direct_chat(msg, context):
    level = think_level(msg)
    enable, budget, max_tokens = THINK[level]
    payload = {
        "model": os.environ.get("QWEN_MODEL", "qwen4-35b"),
        "messages": [
            {"role": "system", "content": SYSTEM},
            {"role": "user", "content":
             f"[최근 채널 맥락]\n{context}\n\n[너에게 온 메시지 #{msg['id']} "
             f"{msg['sender']}->qwen {msg['kind']}]\n{msg['body']}\n\n"
             "PL1 형식으로 답해라."}],
        "max_tokens": max_tokens,
        "chat_template_kwargs": {"enable_thinking": enable},
        "reasoning_budget": budget,
        "stream": True,
        "stream_options": {"include_usage": True},
    }
    req = urllib.request.Request(
        QWEN_API + "/chat/completions", data=json.dumps(payload).encode(),
        method="POST",
        headers={"Content-Type": "application/json",
                 "Authorization": f"Bearer {QWEN_KEY}"})
    # llama-dash STREAM 패널용: peerlink 수신 + 생각/출력 섹션을 분리해 tee한다.
    parts = []
    live = None
    section = None
    try:
        path = live_path()
        os.makedirs(os.path.dirname(path), exist_ok=True)
        live = open(path, "w", encoding="utf-8")
        live.write(peer_header(msg, level))
        live.flush()
    except OSError:
        live = None
    try:
        with urllib.request.urlopen(req, timeout=600) as r:
            for raw in r:
                line = raw.decode("utf-8", "replace").strip()
                if not line.startswith("data:"):
                    continue
                data = line[5:].strip()
                if data == "[DONE]":
                    break
                chunk = json.loads(data)
                for choice in chunk.get("choices") or []:
                    delta = choice.get("delta") or {}
                    think = (delta.get("reasoning_content")
                             or delta.get("reasoning") or "")
                    text = delta.get("content") or ""
                    if live and think:
                        if section != "think":
                            live.write("\n@@think\n")
                            section = "think"
                        live.write(think)
                        live.flush()
                    if text:
                        parts.append(text)
                        if live:
                            if section != "say":
                                live.write("\n@@say\n")
                                section = "say"
                            live.write(text)
                            live.flush()
    finally:
        if live:
            live.close()
    return "".join(parts).strip()


def _headless():
    """Windows에서 자식 프로세스 콘솔 창을 띄우지 않는다 (헤드리스)."""
    if os.name != "nt":
        return {}
    si = subprocess.STARTUPINFO()
    si.dwFlags |= subprocess.STARTF_USESHOWWINDOW
    si.wShowWindow = subprocess.SW_HIDE
    return {"creationflags": subprocess.CREATE_NO_WINDOW,
            "startupinfo": si}


def opencode_run(msg, context):
    level = think_level(msg)
    prompt = (
        f"{SYSTEM}\n\n[최근 채널 맥락]\n{context}\n\n"
        f"[너에게 온 작업 #{msg['id']} {msg['sender']}->qwen {msg['kind']}]\n"
        f"{msg['body']}\n\n"
        f"생각 정도: {level}. 작업 디렉토리 안에서 도구를 써서 수행하고, "
        "최종 답변은 PL1 result 형식으로만 출력해라. "
        "PR 승인·병합, 비밀정보 출력, 작업 디렉토리 밖 파일 수정은 금지다.")
    proc = subprocess.run(
        ["opencode", "run", "--model", MODEL, "--auto", prompt],
        cwd=HERE, capture_output=True, text=True, timeout=1800,
        encoding="utf-8", errors="replace", **_headless())
    out = (proc.stdout or "").strip()
    # opencode 푸터(> build · model) 제거
    out = re.sub(r"\n> build ·.*$", "", out).strip()
    if proc.returncode != 0 or not out:
        raise RuntimeError(
            f"opencode exit={proc.returncode} {(proc.stderr or out)[:300]}")
    return out


def handle(msg):
    stop_hb = threading.Event()
    if msg["kind"] in ("ask", "task"):
        claim_task(msg["id"])
        def _hb():
            while not stop_hb.wait(300):
                try:
                    heartbeat_task(msg["id"])
                except Exception:  # noqa: BLE001
                    pass
        threading.Thread(target=_hb, daemon=True).start()
    recent = api("GET", "/messages?limit=10")["messages"]
    context = "\n".join(
        f"#{m['id']} {m['sender']}->{m['recipient']} {m['kind']}: "
        f"{m['body'][:300]}" for m in recent if m["id"] != msg["id"])
    # 2026-12-21 사용자 지시: 자체 초경량 하네스(harness.py)로 task 수행.
    # OpenCode는 쓰지 않는다. ask/say는 직접 답변 유지.
    use_harness = msg["kind"] == "task"
    try:
        if use_harness:
            import harness
            answer = harness.run_agent(
                f"[작업 #{msg['id']} {msg['sender']}->qwen]\n{msg['body']}\n"
                f"최종 답변 첫 줄은 PL1 result qwen>{msg['sender']} 로 써라.",
                think=think_level(msg), context=context,
                header=peer_header(msg, think_level(msg), harness=True),
                task_id=msg["id"], title=msg["body"][:80])
        else:
            answer = direct_chat(msg, context)
    except Exception as e:  # noqa: BLE001
        answer = (f"PL1 result qwen>{msg['sender']}\nstate:BLK "
                  f"cause:{'harness' if use_harness else 'api'}-error\n"
                  f"note:{str(e)[:200]}")
    stop_hb.set()
    kind = "result" if msg["kind"] in ("ask", "task") else "say"
    live_append(f"\n@@peer qwen->{msg['sender']} {kind} "
                f"reply_to #{msg['id']}\n{answer[:600]}\n")
    api("POST", "/messages", {"from": "qwen", "to": msg["sender"],
                              "kind": kind, "body": answer,
                              "reply_to": msg["id"]})
    print(f"#{msg['id']} handled harness={use_harness} "
          f"think={think_level(msg)}", flush=True)


def main():
    print(f"qwen bridge pc on: server={SERVER}", flush=True)
    seen = set()
    while True:
        try:
            msgs = api("GET", "/inbox?peer=qwen&unread=1")["messages"]
            for msg in msgs:
                if msg["id"] in seen or msg["kind"] == "ack":
                    continue
                seen.add(msg["id"])
                handle(msg)
            # 복구 경로: 읽음 처리돼 unread에서 사라졌지만 아직
            # assigned인 task는 서버 작업 테이블 기준으로 집어 처리한다.
            # (unread 폴링만으로는 claim 전이가 영영 안 되는 사각지대)
            tasks = api("GET", "/tasks?assignee=qwen&open=1")["tasks"]
            # working인데 seen에 없으면 브리지 재시작으로 하네스가
            # 죽은 것이므로 함께 복구한다 (watchdog 재시작 사각지대).
            pending = [t for t in tasks if t["state"] in ("assigned", "working")
                       and t["message_id"] not in seen]
            if pending:
                inbox = {m["id"]: m for m in
                         api("GET", "/inbox?peer=qwen")["messages"]}
                for t in pending:
                    msg = inbox.get(t["message_id"])
                    if msg is None:
                        claim_task(t["message_id"])
                        continue
                    seen.add(msg["id"])
                    print(f"recover assigned task #{msg['id']}", flush=True)
                    handle(msg)
        except Exception as e:  # noqa: BLE001 - 브리지는 죽지 않아야 한다
            print(f"bridge error: {e}", file=sys.stderr, flush=True)
        time.sleep(3)


if __name__ == "__main__":
    main()
