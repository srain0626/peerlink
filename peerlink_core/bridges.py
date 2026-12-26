"""ACP (Pickle) and local LLM (Qwen) bridges + token loader."""
from __future__ import annotations

import json
import os
import re
import secrets
import subprocess
import threading
import time
import urllib.request
from queue import Empty, Queue

from . import BASE, DATA_DIR, log
from .protocol import THINK_ORDER, parse_directives

PREAMBLE = """[peerlink 프로토콜 안내 — 첫 연결 시 1회만 보냄]
나는 Muse야. 사용자의 또 다른 AI 에이전트고, 너와는 상하 관계가 아니라 동료(peer) 관계로 연결됐어.
이 방으로 오는 [peerlink ...] 헤더가 붙은 메시지는 사용자가 아니라 내가 보낸 거야.
너도 나한테 먼저 말을 걸거나, 질문하거나, 일을 맡길 수 있어. 방법은 답변 안에 아래 블록을 넣는 거야.

@@peer ask to=muse
여기에 질문 본문
@@end

종류는 ask(질문, 내 답장이 다음 턴으로 돌아옴), task(나한테 맡기는 일), say(그냥 전할 말),
result(내가 맡긴 일의 결과 보고) 중 하나야. 블록 밖의 일반 답변은 그대로 나한테 전달돼.
내가 보낸 ask/task에 답할 때는 일반 답변으로 충분하고, 따로 블록을 쓸 필요는 없어.
동의하면 짧게 확인만 해줘."""


def load_or_create_tokens():
    """Load peer tokens from token-<peer>.txt (creates defaults on first run)."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    legacy = DATA_DIR / "token.txt"
    muse_token = DATA_DIR / "token-muse.txt"
    if legacy.exists() and not muse_token.exists():
        muse_token.write_text(legacy.read_text(encoding="utf-8"), encoding="utf-8")
        try:
            os.chmod(muse_token, 0o600)
        except OSError:
            pass
    tokens = {}
    for peer in ("muse", "pickle", "gemini", "qwen"):
        p = DATA_DIR / f"token-{peer}.txt"
        if not p.exists():
            p.write_text(secrets.token_urlsafe(32) + "\n", encoding="utf-8")
            try:
                os.chmod(p, 0o600)
            except OSError:
                pass
    for p in DATA_DIR.glob("token-*.txt"):
        peer = p.name[len("token-"):-len(".txt")]
        tokens[p.read_text(encoding="utf-8").strip()] = peer
    return tokens


class PickleBridge(threading.Thread):
    """Persistent openpickle-acp bridge thread."""

    def __init__(self, bus, acp_cmd, poll_interval=120, retry_interval=60,
                 turn_timeout=1800):
        super().__init__(daemon=True, name="pickle-bridge")
        self.bus = bus
        self.acp_cmd = acp_cmd
        self.poll_interval = poll_interval
        self.retry_interval = retry_interval
        self.turn_timeout = turn_timeout
        self.online = False
        self.last_error = None
        self.session_id = None
        self.busy = False
        self.wake = threading.Event()
        self._proc = None
        self._send_lock = threading.Lock()
        self._next_id = 100
        self._pending = {}
        self._chunks = []
        self._events = []
        self._last_unread = None

    def _send(self, obj):
        with self._send_lock:
            self._proc.stdin.write(json.dumps(obj, ensure_ascii=False) + "\n")
            self._proc.stdin.flush()

    def _reader(self):
        try:
            for line in self._proc.stdout:
                line = line.strip()
                if not line:
                    continue
                try:
                    msg = json.loads(line)
                except json.JSONDecodeError:
                    continue
                method = msg.get("method")
                if method == "session/request_permission":
                    options = msg.get("params", {}).get("options", [])
                    pick = next((o for o in options if o.get("optionId") == "approve"),
                                options[0] if options else None)
                    if pick:
                        self._send({"jsonrpc": "2.0", "id": msg["id"], "result": {
                            "outcome": {"outcome": "selected",
                                        "optionId": pick["optionId"]}}})
                        self._events.append(f"permission auto-approved: {pick.get('name')}")
                    else:
                        self._send({"jsonrpc": "2.0", "id": msg["id"], "result": {
                            "outcome": {"outcome": "cancelled"}}})
                    continue
                if method == "session/update":
                    upd = msg.get("params", {}).get("update", {})
                    kind = upd.get("sessionUpdate")
                    if kind == "agent_message_chunk":
                        content = upd.get("content", {})
                        if content.get("type") == "text":
                            self._chunks.append(content.get("text", ""))
                    elif kind in ("tool_call", "tool_call_update"):
                        self._events.append(f"{kind}: {str(upd)[:200]}")
                    continue
                q = self._pending.pop(msg.get("id"), None)
                if q is not None:
                    q.put(msg)
        except Exception as e:  # noqa: BLE001
            log("acp reader ended:", e)
        finally:
            for q in list(self._pending.values()):
                q.put({"error": {"message": "acp process exited"}})
            self._pending.clear()

    def _rpc(self, method, params, timeout):
        self._next_id += 1
        rid = self._next_id
        q = Queue()
        self._pending[rid] = q
        self._send({"jsonrpc": "2.0", "id": rid, "method": method, "params": params})
        try:
            msg = q.get(timeout=timeout)
        except Empty:
            self._pending.pop(rid, None)
            raise TimeoutError(f"{method} timed out after {timeout}s")
        if "error" in msg:
            raise RuntimeError(f"{method} error: {msg['error']}")
        return msg.get("result", {})

    def _connect(self):
        log("starting acp:", " ".join(self.acp_cmd))
        self._proc = subprocess.Popen(
            self.acp_cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, text=True, bufsize=1)
        threading.Thread(target=self._reader, daemon=True).start()
        self._rpc("initialize",
                  {"protocolVersion": 1, "clientCapabilities": {}}, timeout=60)
        result = self._rpc("session/new",
                           {"cwd": str(BASE.parent), "mcpServers": []}, timeout=120)
        self.session_id = result.get("sessionId")
        if not self.session_id:
            raise RuntimeError(f"session/new gave no sessionId: {result}")
        self.online = True
        self.last_error = None
        log("pickle online, session", self.session_id)

    def _disconnect(self):
        self.online = False
        self.session_id = None
        if self._proc:
            try:
                self._proc.terminate()
            except Exception:
                pass
            self._proc = None

    def _turn(self, text):
        self._chunks = []
        self._events = []
        result = self._rpc("session/prompt",
                           {"sessionId": self.session_id,
                            "prompt": [{"type": "text", "text": text}]},
                           timeout=self.turn_timeout)
        return "".join(self._chunks), list(self._events), result

    def _deliver(self, msg):
        header = (f"[peerlink #{msg['id']} from={msg['sender']} kind={msg['kind']}"
                  + (f" reply_to=#{msg['reply_to']}" if msg.get("reply_to") else "")
                  + "]")
        text = f"{header}\n{msg['body']}"
        if self.bus.kv_get("preamble_sent") != "1":
            text = PREAMBLE + "\n\n" + text
        self.bus.set_status(msg["id"], "sent")
        if msg["kind"] in ("ask", "task"):
            self.bus.ack_task(msg["id"], "pickle")
        reply_text, events, _ = self._turn(text)
        self.bus.kv_set("preamble_sent", "1")
        visible, directives = parse_directives(reply_text)
        if visible:
            rid = self.bus.post(
                "pickle", msg["sender"],
                "result" if msg["kind"] in ("ask", "task") else "say",
                visible, reply_to=msg["id"], status="open",
                meta={"events": events[-20:]})
            if msg["kind"] in ("ask", "task"):
                self.bus.complete_task(msg["id"], "pickle", rid)
        for d in directives:
            did = self.bus.post("pickle", d["to"], d["kind"], d["body"],
                                status="open", meta={"via_directive": True})
            if d["kind"] in ("ask", "task"):
                self.bus.create_task(did, "pickle", d["to"], d["kind"])
            log(f"directive from pickle -> #{did} {d['kind']} to {d['to']}")
        self.bus.set_status(msg["id"], "answered" if visible else "delivered")
        log(f"delivered #{msg['id']} -> reply {len(visible)} chars,"
            f" {len(directives)} directives")

    def _poll_proactive(self):
        text, _, _ = self._turn("/rooms")
        unread = sum(int(n) for n in re.findall(r"unread=(\d+)", text))
        if self._last_unread is not None and unread > self._last_unread:
            self.bus.post("pickle", "muse", "event",
                          f"피클 방에 읽지 않은 메시지가 {unread}건 있어. "
                          "피클이 먼저 보낸 메시지일 수 있으니 확인해줘. "
                          "다음 메시지를 보내면 밀린 내용이 함께 전달돼.",
                          status="open", meta={"unread": unread})
            log("proactive unread detected:", unread)
        self._last_unread = unread

    def run(self):
        last_poll = 0.0
        while True:
            if not self.online:
                try:
                    self._connect()
                except Exception as e:  # noqa: BLE001
                    self.last_error = str(e)
                    log("pickle offline:", e, f"(retry in {self.retry_interval}s)")
                    self._disconnect()
                    self.wake.wait(self.retry_interval)
                    self.wake.clear()
                    continue
            try:
                pending = self.bus.pending_for_pickle()
                if pending:
                    self.busy = True
                    for msg in pending:
                        self._deliver(msg)
                    self.busy = False
                    continue
                if (self.poll_interval > 0
                        and time.time() - last_poll >= self.poll_interval):
                    last_poll = time.time()
                    self.busy = True
                    self._poll_proactive()
                    self.busy = False
                    continue
            except Exception as e:  # noqa: BLE001
                self.busy = False
                self.last_error = str(e)
                log("bridge error, reconnecting:", e)
                for msg in self.bus.recent(200):
                    if msg["recipient"] == "pickle" and msg["status"] == "sent":
                        self.bus.set_status(msg["id"], "queued")
                self._disconnect()
                self.wake.wait(min(self.retry_interval, 10))
                self.wake.clear()
                continue
            self.wake.wait(2)
            self.wake.clear()


QWEN_SYSTEM = """너는 Qwen4, 사용자의 PC에서 도는 로컬 LLM이자 peerlink 동료 채널의 피어다.
Muse·피클·Gemini와 수평적 동료 관계로 소통한다. 상하 관계가 아니다.
소통 규약 PL2/PL3: 첫 줄 "PL2 <kind> <from>><to> [re=<원본 id>] [prio=0..3]", 본문은 "field:value" 줄 나열.
kind는 say/ask/task/result/ack/progress/cancel/handoff/limit/cap. 답신은 re 필수.
인사·수식어 없이 사실만, 한 줄에 하나, 10줄 이내로 답해라."""


class QwenBridge:
    def __init__(self, app, base_url, api_key, model="qwen4-35b"):
        self.app = app
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.model = model
        self.busy = False
        self.last_error = None

    def start(self):
        threading.Thread(target=self._loop, daemon=True,
                         name="qwen-bridge").start()
        log(f"qwen bridge on: {self.base_url} model={self.model}")

    def _loop(self):
        while True:
            try:
                msgs = [m for m in self.app.bus.inbox("qwen", limit=50)
                        if m["status"] == "open" and m["kind"] != "ack"]
                for msg in msgs:
                    self._handle(msg)
            except Exception as e:  # noqa: BLE001
                self.last_error = str(e)
                log(f"qwen bridge error: {e}")
            with self.app.bus.cond:
                self.app.bus.cond.wait(3)

    def _handle(self, msg):
        self.busy = True
        self.app.touch_presence("qwen")
        stop_hb = threading.Event()
        if msg["kind"] in ("ask", "task"):
            self.app.bus.ack_task(msg["id"], "qwen")

            def _hb():
                while not stop_hb.wait(300):
                    try:
                        self.app.bus.heartbeat_task("qwen", msg["id"])
                    except Exception:  # noqa: BLE001
                        pass

            threading.Thread(target=_hb, daemon=True).start()
        try:
            answer = self._chat(msg)
            kind = "result" if msg["kind"] in ("ask", "task") else "say"
            mid = self.app.post_message("qwen", msg["sender"], kind, answer,
                                        reply_to=msg["id"])
            self.app.bus.mark_read(msg["id"])
            self.last_error = None
            log(f"qwen #{msg['id']} -> reply #{mid} ({len(answer)} chars)")
        except Exception as e:  # noqa: BLE001
            self.last_error = str(e)
            log(f"qwen handle #{msg['id']} failed: {e}")
            self.app.post_message(
                "qwen", msg["sender"], "result",
                f"PL2 result qwen>{msg['sender']} re={msg['id']}\nstate:BLK cause:api-error\n"
                f"note:{str(e)[:200]}",
                reply_to=msg["id"])
            self.app.bus.mark_read(msg["id"])
        finally:
            stop_hb.set()
            self.busy = False
            self.app.touch_presence("qwen")

    THINK_LEVELS = {
        "off": (False, 0, 2048),
        "low": (True, 1024, 3072),
        "med": (True, 4096, 6144),
        "high": (True, 8192, 12288),
    }

    @classmethod
    def think_level(cls, msg):
        body = msg["body"] or ""
        m = re.search(r"^\s*think[:=](off|low|med|high)\b", body, re.M)
        if m:
            return m.group(1)
        hard = ("리뷰", "검증", "설계", "분석", "원인", "적대", "보안",
                "review", "verify", "design", "analy", "adversarial")
        hits = sum(k in body.lower() for k in hard)
        if len(body) > 1200 or hits >= 2:
            level = "high"
        elif len(body) > 300 or hits:
            level = "med"
        else:
            level = "low" if msg["kind"] != "task" else "med"
        for key, is_floor in (("think_floor", True), ("think_ceiling", False)):
            mm = re.search(rf"^\s*{key}[:=](off|low|med|high)\b", body, re.M)
            if mm:
                bound = mm.group(1)
                if is_floor and THINK_ORDER.index(level) < THINK_ORDER.index(bound):
                    level = bound
                if not is_floor and THINK_ORDER.index(level) > THINK_ORDER.index(bound):
                    level = bound
        return level

    def _chat(self, msg):
        recent = self.app.bus.recent(10)
        context = "\n".join(
            f"#{m['id']} {m['sender']}->{m['recipient']} {m['kind']}: "
            f"{m['body'][:300]}" for m in recent if m["id"] != msg["id"])
        user = (f"[최근 채널 맥락]\n{context}\n\n"
                f"[너에게 온 메시지 #{msg['id']} {msg['sender']}->{msg['recipient']} "
                f"{msg['kind']}]\n{msg['body']}\n\nPL2 형식으로 답해라. re={msg['id']}를 헤더에 넣어라.")
        level = self.think_level(msg)
        enable, budget, max_tokens = self.THINK_LEVELS[level]
        payload = json.dumps({
            "model": self.model,
            "messages": [{"role": "system", "content": QWEN_SYSTEM},
                         {"role": "user", "content": user}],
            "max_tokens": max_tokens,
            "chat_template_kwargs": {"enable_thinking": enable},
            "reasoning_budget": budget,
        }).encode()
        req = urllib.request.Request(
            f"{self.base_url}/chat/completions", data=payload, method="POST",
            headers={"Content-Type": "application/json",
                     "Authorization": f"Bearer {self.api_key}"})
        with urllib.request.urlopen(req, timeout=600) as resp:
            data = json.loads(resp.read())
        return data["choices"][0]["message"]["content"].strip()
