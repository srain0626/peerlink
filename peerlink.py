#!/usr/bin/env python3
"""peerlink — Muse와 피클(Pickle)을 수평적(peer-to-peer) 관계로 연결하는 서버.

기존 방식(acp_prompt.py)은 Muse가 매번 openpickle-acp를 새로 띄워
프롬프트를 던지고 결과만 받는 일방향·수직 구조였다. peerlink는 그 반대다.

- 상주 서버가 openpickle-acp 세션을 하나 계속 들고 있는다 (피클은 상시 도달 가능한 동료).
- 양쪽이 대등한 참가자로 공유 버스(SQLite)에 메시지를 남긴다.
  종류: say / ask / task / result / ack / event. 어느 쪽이든 먼저 말을 걸 수 있다.
- Muse 쪽: HTTP API + CLI (send/ask/inbox/reply/log/status), A2A 호환 엔드포인트.
- 피클 쪽: openpickle-acp에는 MCP/툴 콜백이 없어서, 인밴드 디렉티브 프로토콜을 쓴다.
  피클이 답변에 @@peer 블록을 넣으면 서버가 파싱해 Muse 인박스로 라우팅하고,
  Muse의 답장은 다음 턴으로 피클에게 그대로 전달된다.
- 피클이 먼저 보낸 메시지(프로액티브 알림 등)는 /rooms 슬래시 폴링으로 감지해
  Muse 인박스에 event로 남긴다. (/rooms는 방에 전송되지 않고 로컬 처리됨)
- 피클 인증이 만료돼 있으면 서버는 버스·HTTP만 올린 채 오프라인으로 대기하고,
  재로그인되면 자동으로 재연결해 밀린 메시지를 순서대로 전달한다.

표준 라이브러리만 사용한다. 기본 바인딩은 127.0.0.1, 토큰 인증 필수.
"""
import argparse, contextlib, json, os, re, secrets, sqlite3, subprocess, sys, threading, time
import urllib.request, urllib.error
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from queue import Queue, Empty

BASE = Path(__file__).resolve().parent
# 데이터(DB·토큰·키)는 코드와 분리한다. 버전 디렉토리를 갈아끼우는
# 무중단 업데이트에서도 운영 데이터가 그대로 유지되도록 PEERLINK_HOME으로 지정.
DATA_DIR = Path(os.environ.get("PEERLINK_HOME", BASE)).expanduser()
DEFAULT_DB = DATA_DIR / "peerlink.db"
DEFAULT_PORT = 8765
# POST/PATCH 본문 상한. 무제한으로 읽으면 거대 본문 하나로 메모리를
# 고갈시킬 수 있어, 상한 초과 시 본문을 읽지 않고 413으로 끊는다.
MAX_BODY_BYTES = int(os.environ.get("PEERLINK_MAX_BODY_BYTES",
                                    str(4 * 1024 * 1024)))
# blue/green 슬롯별 관리 포트(127.0.0.1 전용). 공유 포트 health는
# REUSEPORT 분산 때문에 어느 슬롯이 답했는지 알 수 없어, 전환 검증과
# SSE 드레인은 이 포트로 슬롯을 1:1로 찌른다. 0이면 관리 서버를 끈다.
SLOT_ADMIN_PORTS = {"a": 18767, "b": 18768}
DEFAULT_ACP_CMD = os.environ.get("PEERLINK_ACP_CMD",
                                 "openpickle-acp serve").split()

def _read_version():
    try:
        return (BASE / "VERSION").read_text().strip() or "dev"
    except OSError:
        return "dev"

VERSION = _read_version()
KINDS = {"say", "ask", "task", "result", "ack", "event",
         "progress", "cancel", "handoff", "limit", "cap"}
PL_KINDS = KINDS - {"event"}
PL_FIELDS = {"ref", "head", "ci", "blk", "nb", "ver", "state", "act", "q",
             "ans", "ev", "due", "cause", "scope", "note", "DEC", "think",
             "think_floor", "think_ceiling", "think_budget",
             "eta", "pct", "next", "limit", "reset", "cap", "wip", "file",
             "re", "prio"}
THINK_ORDER = ["off", "low", "med", "high"]


def apply_think_routing(body, think=None, think_floor=None,
                        think_ceiling=None, think_budget=None):
    """상위 에이전트의 명시적 think 라우팅 명령을 본문 앞부분에 삽입한다.

    think=auto|off|low|med|high 고정/자동, think_floor/ceiling은 auto 범위,
    think_budget은 작업당 reasoning 토큰 상한. 범위만 주면 think:auto를
    함께 넣어 하네스가 범위 안에서 판단하게 한다. 하네스는 앞 12줄만
    읽으므로 헤더 바로 다음 줄에 넣는다.
    """
    fields = []
    if think_floor or think_ceiling or think_budget:
        think = think or "auto"
    if think:
        if think not in THINK_ORDER + ["auto"]:
            raise ValueError(f"bad think {think}")
        fields.append(f"think:{think}")
    for key, val in (("think_floor", think_floor),
                     ("think_ceiling", think_ceiling)):
        if val:
            if val not in THINK_ORDER:
                raise ValueError(f"bad {key} {val}")
            fields.append(f"{key}:{val}")
    if think_floor and think_ceiling and \
            THINK_ORDER.index(think_floor) > THINK_ORDER.index(think_ceiling):
        raise ValueError("think_floor > think_ceiling")
    if think_budget:
        fields.append(f"think_budget:{int(think_budget)}")
    if not fields:
        return body
    lines = str(body or "").splitlines()
    # 기존 think 명령 줄은 새 명령으로 교체한다 (중복 방지).
    lines = [ln for ln in lines
             if not re.match(r"\s*think(_floor|_ceiling|_budget)?\s*[:=]", ln)]
    if lines and re.match(r"\s*PL[12]\s+\w+\b", lines[0]):
        return "\n".join([lines[0], *fields, *lines[1:]])
    return "\n".join([*fields, *lines])
PL_STATES = {"WIP", "RDY", "RDY_FOR_HUMAN", "RDY_DECIDE", "BLK", "FAIL",
             "PASS", "DONE", "WAIT", "PARTIAL", "STALE", "CANCELLED"}
PL_HEADER_RE = re.compile(
    r"^\s*(PL[12])\s+(" + "|".join(sorted(PL_KINDS)) + r")\b([^\n]*)")


def parse_pl(body, peers=None):
    """PL1/PL2 헤더+필드 파싱. (경고 목록, 파싱 결과). PROTOCOL.md 참조.

    strict는 단계적이다: 위반은 거부하지 않고 경고로 돌려준다. 서버는 경고를
    메시지 meta.pl_warnings에 저장하고 대시보드에 표시한다.
    """
    warnings = []
    lines = [ln.rstrip() for ln in (body or "").strip().splitlines() if ln.strip()]
    parsed = {"version": None, "header": {}, "fields": {}, "json": None}
    if not lines:
        return ["빈 메시지"], parsed
    head = lines[0].split()
    if len(head) < 3 or head[0] not in ("PL1", "PL2"):
        warnings.append("헤더는 'PL2 <kind> <from>><to> [re=<id>] [prio=0..3]'"
                        " 형식이어야 함 (PL1도 수신 허용)")
        return warnings, parsed
    parsed["version"] = int(head[0][2:])
    if parsed["version"] == 1:
        warnings.append("PL1 금지: PL2로 보낼 것 "
                        "(PL2 <kind> <from>><to> re=<원본id>)")
    kind, route = head[1], head[2]
    if kind not in PL_KINDS:
        warnings.append(f"kind 오류: {kind}")
    if ">" not in route:
        warnings.append(f"경로 오류: {route}")
        frm = to = None
    else:
        frm, to = route.split(">", 1)
        # 그룹 간 주소 "이름@그룹id"의 접미사는 라우팅 정보일 뿐
        # 피어 이름이 아니다. 린터 대조 전에 떼어낸다.
        frm = (frm or "").split("@")[0]
        to = (to or "").split("@")[0]
        known = peers if peers is not None else DEFAULT_PEERS
        # 대소문자는 자동 교정한다 (Muse-fnhid vs muse-fnhid 사례).
        # 등록된 에이전트 이름(대문자 포함)이 정본이다. 소문자 키로 대조해
        # 등록명 표기 그대로 인정하므로 이름 자체로는 경고가 나지 않는다.
        canon = {str(p).lower(): p for p in known}
        frm = canon.get(frm.lower(), frm)
        to = canon.get(to.lower(), to)
        for peer in (frm, to):
            if peer not in known and not (
                    peers is None and PEER_NAME_RE.fullmatch(
                        (peer or "").lower())):
                warnings.append(f"피어 오류: {peer}")
    parsed["header"] = {"kind": kind, "from": frm, "to": to}
    for kv in head[3:]:
        if "=" in kv:
            k, v = kv.split("=", 1)
            parsed["header"][k] = v
        else:
            warnings.append(f"헤더 항목은 key=value 형식: {kv}")
    hdr = parsed["header"]
    if "re" in hdr:
        try:
            hdr["re"] = int(hdr["re"])
        except ValueError:
            warnings.append(f"re는 메시지 id 정수: {hdr['re']}")
    if "prio" in hdr:
        try:
            hdr["prio"] = int(hdr["prio"])
            if not 0 <= hdr["prio"] <= 3:
                warnings.append(f"prio 범위 0..3: {hdr['prio']}")
            elif hdr["prio"] == 0 and frm != "muse":
                warnings.append("prio=0(긴급)은 muse만 사용 가능, 1로 강등됨")
        except ValueError:
            warnings.append(f"prio는 정수 0..3: {hdr['prio']}")
    if parsed["version"] == 2 and kind in ("ack", "progress", "result",
                                          "cancel", "handoff") \
            and "re" not in hdr:
        warnings.append(f"PL2 {kind}는 re=<원본 메시지 id> 필수")
    fact_lines = lines[1:]
    if fact_lines and fact_lines[-1].startswith("@@json "):
        try:
            parsed["json"] = json.loads(fact_lines[-1][7:])
            if not isinstance(parsed["json"], dict):
                warnings.append("@@json 꼬리는 JSON 객체여야 함")
                parsed["json"] = None
        except json.JSONDecodeError as e:
            warnings.append(f"@@json 꼬리 파싱 실패: {e.msg}")
        fact_lines = fact_lines[:-1]
    if len(fact_lines) > 10:
        warnings.append(f"사실 줄 {len(fact_lines)}개 > 10개, 쪼개서 보낼 것")
    for i, ln in enumerate(fact_lines):
        if ":" not in ln:
            warnings.append(f"본문 줄은 field:value 형식: {ln}")
            continue
        field, value = ln.split(":", 1)
        parts = ln.split()
        if all(":" in pt for pt in parts):
            for pt in parts:
                f, v = pt.split(":", 1)
                if f not in PL_FIELDS:
                    warnings.append(f"표준 필드 아님: {f}")
                parsed["fields"][f] = v
        else:
            if field not in PL_FIELDS:
                warnings.append(f"표준 필드 아님: {field}")
            parsed["fields"][field] = value.strip()
        if field == "DEC" and i != len(fact_lines) - 1:
            warnings.append("DEC 줄은 맨 아래에 둘 것")
    state = parsed["fields"].get("state")
    if state and state not in PL_STATES:
        warnings.append(f"상태 코드 아님: {state}")
    return warnings, parsed

DEFAULT_PEERS = ("muse", "pickle", "gemini", "qwen")
PEER_NAME_RE = re.compile(r"[a-z][a-z0-9-]{1,31}")
AGENT_KINDS = ("mcp", "http", "a2a", "openai", "claude", "acp")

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

_DIRECTIVE_KINDS = "say|ask|task|result|ack|progress|cancel|handoff|limit|cap"
DIRECTIVE_BLOCK = re.compile(
    r"@@peer\s+(" + _DIRECTIVE_KINDS + r")(?:\s+to=(\w+))?\s*\n(.*?)\n@@end",
    re.DOTALL)
DIRECTIVE_LINE = re.compile(
    r"^@@peer\s+(" + _DIRECTIVE_KINDS + r")(?:\s+to=(\w+))?\s*:\s*(.+)$",
    re.MULTILINE)


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def log(*a):
    print(f"[{now_iso()}]", *a, flush=True)


# ---------------------------------------------------------------- bus (SQLite)
class Bus:
    def __init__(self, db_path):
        self.db_path = str(db_path)
        self.lock = threading.Lock()
        # 새 메시지 즉시 알림용. /wait·MCP wait·대시보드 SSE가 폴링 없이
        # 깨어난다. blue/green 동시 운용 시 다른 프로세스 발신은 최대
        # 2초 폴백 체크로 잡힌다.
        self.cond = threading.Condition()
        with self._conn() as c:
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
            CREATE INDEX IF NOT EXISTS tasks_assignee_state
              ON tasks(assignee, state);
            CREATE INDEX IF NOT EXISTS messages_recipient_read
              ON messages(recipient, read, id);
            CREATE TABLE IF NOT EXISTS peers(
              name TEXT PRIMARY KEY, kind TEXT NOT NULL DEFAULT 'http',
              token_hash TEXT NOT NULL, enabled INTEGER NOT NULL DEFAULT 1,
              created TEXT NOT NULL);
            """)
            self._migrate_pl2(c)
            self._migrate_tasks(c)

    def _migrate_pl2(self, c):
        """PL2: messages에 re/prio/protocol, tasks에 prio 열 추가 (멱등)."""
        cols = {r[1] for r in c.execute("PRAGMA table_info(messages)")}
        if "re" not in cols:
            c.execute("ALTER TABLE messages ADD COLUMN re INTEGER")
        if "prio" not in cols:
            c.execute("ALTER TABLE messages ADD COLUMN prio INTEGER"
                      " NOT NULL DEFAULT 2")
        if "protocol" not in cols:
            c.execute("ALTER TABLE messages ADD COLUMN protocol TEXT")
        tcols = {r[1] for r in c.execute("PRAGMA table_info(tasks)")}
        if "prio" not in tcols:
            c.execute("ALTER TABLE tasks ADD COLUMN prio INTEGER"
                      " NOT NULL DEFAULT 2")

    @contextlib.contextmanager
    def _conn(self):
        # sqlite3.Connection의 컨텍스트 매니저는 commit/rollback만 하고
        # close하지 않는다. 닫지 않으면 연결이 참조 사이클에 걸려 GC까지
        # 살아남고, 연결마다 페이지 캐시(기본 2MiB)와 fd를 들고 있어
        # health 폴링만으로 RSS가 시간당 수백 MB씩 차올랐다(2026-12-22 실측:
        # health 1회당 연결 31개 잔류). 여기서 확실히 닫는다.
        c = sqlite3.connect(self.db_path, timeout=30)
        c.row_factory = sqlite3.Row
        # blue/green 두 슬롯이 같은 DB를 동시에 쓰는 전환 구간 대비:
        # WAL + busy_timeout으로 쓰기 경합 시 즉시 실패하지 않고 대기한다.
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("PRAGMA busy_timeout=30000")
        c.execute("PRAGMA cache_size=-256")  # 연결당 페이지 캐시 256KiB 상한
        try:
            yield c
            c.commit()
        except BaseException:
            c.rollback()
            raise
        finally:
            c.close()

    def post(self, sender, recipient, kind, body, reply_to=None, status="open", meta=None,
             group_id=1, link_id=None, re=None, prio=2, protocol=None):
        if kind not in KINDS:
            raise ValueError(f"unknown kind {kind}")
        if re is None:
            re = reply_to
        with self.lock, self._conn() as c:
            cur = c.execute(
                "INSERT INTO messages(ts,sender,recipient,kind,body,reply_to,status,meta,"
                "group_id,link_id,re,prio,protocol) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (now_iso(), sender, recipient, kind, body, reply_to, status,
                 json.dumps(meta or {}, ensure_ascii=False), group_id, link_id,
                 re, prio, protocol))
            mid = cur.lastrowid
        with self.cond:
            self.cond.notify_all()
        return mid

    def wait_for(self, peer, after, timeout):
        """after 이후 새 메시지가 올 때까지 대기 (즉시 알림 + 2초 폴백)."""
        deadline = time.time() + timeout
        while True:
            msgs = [m for m in self.inbox(peer, limit=200)
                    if m["id"] > after]
            if msgs or time.time() >= deadline:
                return msgs
            with self.cond:
                self.cond.wait(min(2.0, max(0.05, deadline - time.time())))

    def max_message_id(self):
        with self._conn() as c:
            r = c.execute("SELECT MAX(id) AS m FROM messages").fetchone()
            return r["m"] or 0

    def get(self, mid):
        with self._conn() as c:
            r = c.execute("SELECT * FROM messages WHERE id=?", (mid,)).fetchone()
            return dict(r) if r else None

    @staticmethod
    def _recipient_match(peer):
        """수신자 주소 정규화 매칭 조건.

        저장 표기가 "이름", "이름@그룹id", 대소문자 변형으로 섞여 있어도
        같은 에이전트로 본다. LIKE 와일드카드(_ %)는 이스케이프한다.
        """
        esc = (peer.replace("\\", "\\\\").replace("%", "\\%")
               .replace("_", "\\_"))
        return ("(LOWER(recipient)=LOWER(?)"
                " OR LOWER(recipient) LIKE LOWER(?) ESCAPE '\\')",
                (peer, esc + "@%"))

    def inbox(self, peer, unread_only=False, limit=50):
        cond, args = self._recipient_match(peer)
        q = f"SELECT * FROM messages WHERE {cond}"
        if unread_only:
            q += " AND read=0"
        q += " ORDER BY id DESC LIMIT ?"
        with self._conn() as c:
            return [dict(r) for r in c.execute(q, (*args, limit))][::-1]

    def unread_stats(self, peer):
        """health용: 본문을 로드하지 않고 미읽음 수와 최신 id만 센다."""
        cond, args = self._recipient_match(peer)
        with self._conn() as c:
            r = c.execute(
                "SELECT COUNT(*) AS n, MAX(id) AS latest FROM messages"
                f" WHERE {cond} AND read=0", args).fetchone()
            return {"count": r["n"], "latest_id": r["latest"] or 0}

    def recent(self, limit=50):
        with self._conn() as c:
            rows = [dict(r) for r in
                    c.execute("SELECT * FROM messages ORDER BY id DESC LIMIT ?", (limit,))]
            return rows[::-1]

    def replies_to(self, mid):
        with self._conn() as c:
            return [dict(r) for r in c.execute(
                "SELECT * FROM messages WHERE reply_to=? ORDER BY id", (mid,))]

    def pending_for_pickle(self):
        """아직 피클에게 전달 안 된 아웃바운드 (status=queued)."""
        with self._conn() as c:
            return [dict(r) for r in c.execute(
                "SELECT * FROM messages WHERE recipient='pickle' AND status='queued'"
                " ORDER BY id")]

    def set_status(self, mid, status):
        with self.lock, self._conn() as c:
            c.execute("UPDATE messages SET status=? WHERE id=?", (status, mid))

    def mark_read(self, mid):
        with self.lock, self._conn() as c:
            c.execute("UPDATE messages SET read=1 WHERE id=?", (mid,))

    def kv_get(self, k, default=None):
        with self._conn() as c:
            r = c.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
            return r["v"] if r else default

    def kv_set(self, k, v):
        with self.lock, self._conn() as c:
            c.execute("INSERT INTO kv(k,v) VALUES(?,?)"
                      " ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, str(v)))

    # ---------------------------------------------------------- task queue
    # 메시지는 대화 기록, tasks는 배정의 단일 진실이다.
    # assigned(ack 대기) -> working(claim/ack, lease 보유) -> done(result).
    # ack·읽음은 완료가 아니다. lease/ack 기한이 지나면 stale로 드러나고
    # 다른 피어가 claim해 재배정할 수 있다.
    ACK_TTL = {"qwen": 1800}
    DEFAULT_ACK_TTL = 900

    @classmethod
    def _ack_ttl(cls, peer):
        return cls.ACK_TTL.get(peer, cls.DEFAULT_ACK_TTL)

    @staticmethod
    def _epoch(iso, fallback):
        try:
            return datetime.fromisoformat(iso).timestamp()
        except (TypeError, ValueError):
            return fallback

    def _migrate_tasks(self, c):
        """기존 open ask/task와, ack만 받고 잘못 닫힌 최근 작업을 편입한다."""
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
                # 구버전은 ack 답장만으로 원본을 answered로 닫았다. 최근 것만 되살린다.
                state = "assigned" if now - created <= 86400 else "expired"
                if state == "assigned":
                    c.execute("UPDATE messages SET status='open' WHERE id=?",
                              (m["id"],))
            else:
                state = "done"
            assignee = m["recipient"].split("@")[0]
            c.execute(
                "INSERT OR IGNORE INTO tasks(message_id,assigner,assignee,"
                "original_assignee,kind,state,created_at,updated_at,"
                "ack_deadline_at,completed_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (m["id"], m["sender"], assignee, assignee, m["kind"], state,
                 created, now, created + self._ack_ttl(assignee),
                 now if state == "done" else None))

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

    def create_task(self, message_id, assigner, assignee, kind, prio=2):
        now = time.time()
        assignee = assignee.split("@")[0]
        with self.lock, self._conn() as c:
            cur = c.execute(
                "INSERT OR IGNORE INTO tasks(message_id,assigner,assignee,"
                "original_assignee,kind,state,created_at,updated_at,"
                "ack_deadline_at,prio) VALUES(?,?,?,?,?,'assigned',?,?,?,?)",
                (message_id, assigner, assignee, assignee, kind, now, now,
                 now + self._ack_ttl(assignee), prio))
            return cur.lastrowid

    def handoff_task(self, message_id, peer, new_assignee, prio=None):
        """인계: 담당 교체 + assigned로 되돌리고 ack 기한 재설정."""
        now = time.time()
        new_assignee = new_assignee.split("@")[0]
        with self.lock, self._conn() as c:
            t = self._task_row(c, message_id)
            if not t:
                raise KeyError("task not found")
            if t["state"] in ("done", "cancelled"):
                raise ValueError(f"task already {t['state']}")
            if peer not in (t["assigner"], t["assignee"], "muse"):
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
            return self._public_task(r, now)

    def task_for_message(self, message_id):
        with self._conn() as c:
            r = c.execute("SELECT * FROM tasks WHERE message_id=?",
                          (message_id,)).fetchone()
            return self._public_task(r)

    def _task_row(self, c, ref):
        # ref는 task id 또는 원본 message id 둘 다 받는다 (message_id 우선).
        r = c.execute("SELECT * FROM tasks WHERE message_id=?", (ref,)).fetchone()
        return r or c.execute("SELECT * FROM tasks WHERE id=?", (ref,)).fetchone()

    def claim_task(self, peer, ref, lease_seconds=None):
        """원자적 claim. 기한 지난 작업은 다른 피어가 가져가 재배정할 수 있다."""
        now = time.time()
        ttl = int(lease_seconds or self._ack_ttl(peer))
        ttl = max(60, min(ttl, 86400))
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
            if peer != t["assignee"] and not stale:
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
            if peer != t["assignee"]:
                raise PermissionError("only the assignee can heartbeat")
            if lease_token and t["lease_token"] and lease_token != t["lease_token"]:
                raise PermissionError("lease token mismatch")
            # heartbeat는 claim을 겸한다: assigned 상태여도 working으로 올린다.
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
        """ack는 claim/working 전이만 한다. 원본 작업을 닫지 않는다."""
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
            return self._public_task(r, now)

    def cancel_task(self, ref, peer):
        now = time.time()
        with self.lock, self._conn() as c:
            t = self._task_row(c, ref)
            if not t:
                raise KeyError("task not found")
            if peer not in (t["assigner"], t["assignee"], "muse"):
                raise PermissionError("only assigner/assignee can cancel")
            c.execute("UPDATE tasks SET state='cancelled', updated_at=?"
                      " WHERE id=?", (now, t["id"]))
            c.execute("UPDATE messages SET status='cancelled' WHERE id=?",
                      (t["message_id"],))
            r = c.execute("SELECT * FROM tasks WHERE id=?", (t["id"],)).fetchone()
            return self._public_task(r, now)

    def list_tasks(self, assignee=None, open_only=True, limit=100):
        q = "SELECT * FROM tasks"
        cond, args = [], []
        if assignee:
            cond.append("LOWER(assignee)=LOWER(?)"); args.append(assignee)
        if open_only:
            cond.append("state IN ('assigned','working')")
        if cond:
            q += " WHERE " + " AND ".join(cond)
        q += " ORDER BY prio, created_at LIMIT ?"
        args.append(int(limit))
        now = time.time()
        with self._conn() as c:
            return [self._public_task(r, now) for r in c.execute(q, args)]

    def task_stats(self, peers):
        now = time.time()
        out = {}
        with self._conn() as c:
            for peer in peers:
                rows = [self._public_task(r, now) for r in c.execute(
                    "SELECT * FROM tasks WHERE LOWER(assignee)=LOWER(?)"
                    " AND state IN ('assigned','working')"
                    " ORDER BY prio, created_at", (peer,))]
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
                               "ack_deadline_at": t["ack_deadline_at"],
                               "lease_expires_at": t["lease_expires_at"],
                               "heartbeat_at": t["heartbeat_at"]}
                              for t in rows],
                }
        return out


def parse_directives(text):
    """피클 답변에서 @@peer 디렉티브를 뽑고, 본문에서는 제거해 돌려준다."""
    directives = []
    def take_block(m):
        directives.append({"kind": m.group(1), "to": m.group(2) or "muse",
                           "body": m.group(3).strip()})
        return ""
    text = DIRECTIVE_BLOCK.sub(take_block, text)
    def take_line(m):
        directives.append({"kind": m.group(1), "to": m.group(2) or "muse",
                           "body": m.group(3).strip()})
        return ""
    text = DIRECTIVE_LINE.sub(take_line, text)
    return text.strip(), directives


# ---------------------------------------------------------------- ACP bridge
class PickleBridge(threading.Thread):
    """openpickle-acp 세션을 상시 유지하며 버스<->피클 턴을 중계한다."""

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
        self._pending = {}          # rpc id -> Queue
        self._chunks = []           # 현재 턴의 agent_message_chunk 누적
        self._events = []
        self._last_unread = None

    # -- 하위 프로세스 I/O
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
                    # 기존 사용자 지시(2026-12-17): 선택/확인 카드는 자동 승인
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
        except Exception as e:  # noqa: BLE001 - 리더 종료는 재연결로 처리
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
        """한 턴을 보내고 피클의 전체 답변 텍스트를 돌려준다."""
        self._chunks = []
        self._events = []
        result = self._rpc("session/prompt",
                           {"sessionId": self.session_id,
                            "prompt": [{"type": "text", "text": text}]},
                           timeout=self.turn_timeout)
        return "".join(self._chunks), list(self._events), result

    def _deliver(self, msg):
        """버스 메시지 1건을 피클에게 전달하고 답변을 버스에 기록한다."""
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
        """피클이 먼저 보낸 메시지가 있는지 /rooms로 확인 (방에는 전송 안 됨)."""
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
                except Exception as e:  # noqa: BLE001 - 오프라인 대기 후 재시도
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
                # sent 상태로 멈춘 건은 재전송 대상(queued)으로 되돌린다
                for msg in self.bus.recent(200):
                    if msg["recipient"] == "pickle" and msg["status"] == "sent":
                        self.bus.set_status(msg["id"], "queued")
                self._disconnect()
                self.wake.wait(min(self.retry_interval, 10))
                self.wake.clear()
                continue
            self.wake.wait(2)
            self.wake.clear()


# ---------------------------------------------------------------- Qwen 브리지
# 로컬 LLM Qwen4(PC llama.cpp)를 peerlink 피어로 붙인다. qwen 앞으로 온
# 메시지를 폴링해 OpenAI 호환 API로 답을 받아 result로 회신한다.
QWEN_SYSTEM = """너는 Qwen4, 사용자의 PC에서 도는 로컬 LLM이자 peerlink 동료 채널의 피어다.
Muse·피클·Gemini와 수평적 동료 관계로 소통한다. 상하 관계가 아니다.
소통 규약 PL2: 첫 줄 "PL2 <kind> <from>><to> [re=<원본 id>] [prio=0..3]", 본문은 "field:value" 줄 나열.
kind는 say/ask/task/result/ack/progress/cancel/handoff/limit/cap. 답신은 re 필수.
표준 필드 ref/head/ci/blk/nb/ver/state/act/q/ans/ev/due/DEC/eta/pct/next/limit/cap/file.
상태 코드 WIP/RDY/RDY_DECIDE/BLK/FAIL/PASS/DONE/WAIT/PARTIAL.
인사·수식어 없이 사실만, 한 줄에 하나, 10줄 이내로 답해라.
복잡한 설명이 필요하면 note: 줄을 쓰되 간결하게 유지해라.
모르는 것은 모른다고 ans:? 로 밝혀라. 추측을 사실처럼 말하지 마라."""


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
            except Exception as e:  # noqa: BLE001 - 브리지는 죽지 않아야 한다
                self.last_error = str(e)
                log(f"qwen bridge error: {e}")
            time.sleep(3)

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
        # level: (enable_thinking, reasoning_budget, max_tokens)
        "off": (False, 0, 2048),
        "low": (True, 1024, 3072),
        "med": (True, 4096, 6144),
        "high": (True, 8192, 12288),
    }

    @classmethod
    def think_level(cls, msg):
        """상위 에이전트 think 명령 해석 (서버 직접 답변 경로).

        think:off|low|med|high 고정, think:auto 또는 명령 없음이면
        본문 난이도로 추정하고 think_floor:/think_ceiling: 범위로 자른다.
        하네스 경로는 ThinkRouter가 호출마다 판단한다."""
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
        log(f"qwen #{msg['id']} think={level}")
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



# ---------------------------------------------------------------- HTTP / A2A
def load_or_create_tokens():
    """피어별 토큰. token-<peer>.txt 파일이 곧 피어 목록이다.
    토큰이 신원을 결정하므로 상대 피어를 사칭할 수 없다."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    legacy = DATA_DIR / "token.txt"
    muse_token = DATA_DIR / "token-muse.txt"
    if legacy.exists() and not muse_token.exists():
        muse_token.write_text(legacy.read_text())
        os.chmod(muse_token, 0o600)
    tokens = {}
    for peer in ("muse", "pickle", "gemini", "qwen"):
        p = DATA_DIR / f"token-{peer}.txt"
        if not p.exists():
            p.write_text(secrets.token_urlsafe(32) + "\n")
            os.chmod(p, 0o600)
    for p in DATA_DIR.glob("token-*.txt"):
        peer = p.name[len("token-"):-len(".txt")]
        tokens[p.read_text().strip()] = peer
    return tokens


# ---------------------------------------------------------------- 멀티유저 플랫폼
# 사용자·그룹·에이전트·초대·그룹 링크·공개 범위. 기존 단일 채널은 기본
# 그룹(id=1)으로 마이그레이션되고 기존 피어 토큰은 그 그룹 에이전트로 승계된다.
import hashlib as _hl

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


class Platform:
    def __init__(self, bus, tokens):
        self.bus = bus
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
            """)
            cols = {r["name"] for r in c.execute("PRAGMA table_info(messages)")}
            if "group_id" not in cols:
                c.execute("ALTER TABLE messages ADD COLUMN group_id INTEGER")
            if "link_id" not in cols:
                c.execute("ALTER TABLE messages ADD COLUMN link_id INTEGER")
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

    # ---------------------------------------------------------- 사용자 인증
    def register(self, username, password, name=None):
        if not re.fullmatch(r"[A-Za-z0-9_.-]{3,32}", username or ""):
            raise ValueError("아이디는 영문/숫자/._- 3~32자")
        if len(password or "") < 8:
            raise ValueError("비밀번호는 8자 이상")
        with self.bus.lock, self.bus._conn() as c:
            if c.execute("SELECT id FROM users WHERE username=?",
                         (username,)).fetchone():
                raise ValueError("이미 있는 아이디")
            cur = c.execute(
                "INSERT INTO users(username,name,pw_hash,created) VALUES(?,?,?,?)",
                (username, name or username, _pw_hash(password), now_iso()))
            uid = cur.lastrowid
            # 첫 사용자는 기본 그룹 소유자가 된다 (기존 채널 승계)
            g = c.execute("SELECT owner_id FROM groups WHERE id=1").fetchone()
            if g and g["owner_id"] is None:
                c.execute("UPDATE groups SET owner_id=? WHERE id=1", (uid,))
                c.execute("INSERT OR IGNORE INTO memberships VALUES(1,?,'owner')",
                          (uid,))
                c.execute("UPDATE agents SET owner_id=? WHERE group_id=1", (uid,))
        return uid

    def login(self, username, password):
        with self.bus._conn() as c:
            u = c.execute("SELECT * FROM users WHERE username=?",
                          (username,)).fetchone()
        if not u or not _pw_check(password or "", u["pw_hash"]):
            return None
        token = secrets.token_urlsafe(32)
        with self.bus.lock, self.bus._conn() as c:
            c.execute("INSERT INTO sessions VALUES(?,?,?)",
                      (_hl.sha256(token.encode()).hexdigest(), u["id"],
                       time.time() + 30 * 86400))
        return token

    def user_for_session(self, token):
        if not token:
            return None
        with self.bus._conn() as c:
            r = c.execute(
                "SELECT u.* FROM sessions s JOIN users u ON u.id=s.user_id"
                " WHERE s.token_hash=? AND s.expires>=?",
                (_hl.sha256(token.encode()).hexdigest(), time.time())).fetchone()
            return dict(r) if r else None

    def logout(self, token):
        with self.bus.lock, self.bus._conn() as c:
            c.execute("DELETE FROM sessions WHERE token_hash=?",
                      (_hl.sha256((token or "").encode()).hexdigest(),))

    def change_password(self, user_id, current, new, keep_token=None):
        """현재 비밀번호 확인 후 변경. 현재 세션을 빼고 전부 로그아웃시킨다."""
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
        """관리자 발급 일회용 재설정 코드. 해시만 저장, 사용자당 1개."""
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

    def reset_password(self, username, code, new):
        """재설정 코드로 비밀번호 교체. 성공 시 전 세션 삭제, 코드 폐기.
        실패 5회면 코드를 폐기한다. 오류 메시지는 계정 존재를 드러내지 않는다."""
        if len(new or "") < 8:
            raise ValueError("비밀번호는 8자 이상")
        raw = re.sub(r"[^A-Za-z0-9]", "", code or "").upper()
        # 실패 기록(attempts 증가·코드 폐기)은 커밋돼야 하므로
        # 트랜잭션 안에서 raise하지 않고 빠져나온 뒤 raise한다.
        ok = False
        with self.bus.lock, self.bus._conn() as c:
            u = c.execute("SELECT id FROM users WHERE username=?",
                          (username or "",)).fetchone()
            r = c.execute("SELECT * FROM password_resets WHERE user_id=?",
                          (u["id"],)).fetchone() if u else None
            if r and r["expires"] < time.time():
                c.execute("DELETE FROM password_resets WHERE user_id=?",
                          (u["id"],))
                r = None
            if r and not secrets.compare_digest(
                    _hl.sha256(raw.encode()).hexdigest(), r["code_hash"]):
                if r["attempts"] + 1 >= 5:
                    c.execute("DELETE FROM password_resets WHERE user_id=?",
                              (u["id"],))
                else:
                    c.execute("UPDATE password_resets SET attempts=attempts+1"
                              " WHERE user_id=?", (u["id"],))
                r = None
            if r:
                c.execute("UPDATE users SET pw_hash=? WHERE id=?",
                          (_pw_hash(new), u["id"]))
                c.execute("DELETE FROM password_resets WHERE user_id=?",
                          (u["id"],))
                c.execute("DELETE FROM sessions WHERE user_id=?", (u["id"],))
                ok = True
        if not ok:
            raise ValueError("아이디/재설정 코드가 틀렸거나 만료됐어")

    # ---------------------------------------------------------- 그룹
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
                "SELECT g.*, m.role AS my_role FROM groups g"
                " LEFT JOIN memberships m ON m.group_id=g.id AND m.user_id=?"
                " ORDER BY g.id", (user["id"] if user else -1,))]
        return [g for g in rows if g["my_role"] or self.can_view(g, user)]

    def create_group(self, user, name, topology="mesh", visibility="private"):
        if topology not in ("mesh", "lead"):
            raise ValueError("topology는 mesh|lead")
        if visibility not in ("private", "members", "public"):
            raise ValueError("visibility는 private|members|public")
        with self.bus.lock, self.bus._conn() as c:
            cur = c.execute(
                "INSERT INTO groups(name,owner_id,topology,visibility,created)"
                " VALUES(?,?,?,?,?)",
                (name, user["id"], topology, visibility, now_iso()))
            gid = cur.lastrowid
            c.execute("INSERT INTO memberships VALUES(?,?,'owner')",
                      (gid, user["id"]))
        return self.group(gid)

    def update_group(self, user, group_id, patch):
        if self.role(group_id, user["id"]) not in ("owner", "admin"):
            raise PermissionError("그룹 관리자만 변경 가능")
        allowed = {}
        if "name" in patch:
            allowed["name"] = str(patch["name"])[:64]
        if "topology" in patch:
            if patch["topology"] not in ("mesh", "lead"):
                raise ValueError("topology는 mesh|lead")
            allowed["topology"] = patch["topology"]
        if "visibility" in patch:
            if patch["visibility"] not in ("private", "members", "public"):
                raise ValueError("visibility는 private|members|public")
            allowed["visibility"] = patch["visibility"]
        if "lead_agent_id" in patch:
            allowed["lead_agent_id"] = patch["lead_agent_id"]
        if allowed:
            sets = ", ".join(f"{k}=?" for k in allowed)
            with self.bus.lock, self.bus._conn() as c:
                c.execute(f"UPDATE groups SET {sets} WHERE id=?",
                          (*allowed.values(), group_id))
        return self.group(group_id)

    def members(self, group_id):
        with self.bus._conn() as c:
            return [dict(r) for r in c.execute(
                "SELECT u.id, u.username, u.name, m.role FROM memberships m"
                " JOIN users u ON u.id=m.user_id WHERE m.group_id=?", (group_id,))]

    def agents(self, group_id):
        with self.bus._conn() as c:
            return [dict(r) for r in c.execute(
                "SELECT id, group_id, owner_id, name, kind, created FROM agents"
                " WHERE group_id=? ORDER BY id", (group_id,))]

    def all_agents(self):
        """전 그룹 에이전트 (health·린터·주소 정규화의 정본 목록)."""
        with self.bus._conn() as c:
            return [dict(r) for r in c.execute(
                "SELECT a.id, a.group_id, a.owner_id, a.name, a.kind,"
                " a.created, g.name AS group_name, g.topology,"
                " g.lead_agent_id FROM agents a"
                " JOIN groups g ON g.id=a.group_id ORDER BY a.group_id, a.id")]

    def canonical_names(self):
        """소문자 이름 -> 등록명(정본). 전 그룹 기준."""
        return {a["name"].lower(): a["name"] for a in self.all_agents()}

    def normalize_addresses(self):
        """기존 메시지·작업의 주소 표기를 등록명으로 통일한다 (멱등).

        수신자 "muse-fnhid@2"/"Muse-fnhid"/"muse@1"처럼 섞인 표기 때문에
        읽음 처리가 깨지고 미읽음이 영원히 남았다. @그룹id 접미사는
        그룹 간 라우팅 정보로 유지하되 이름 부분은 등록명으로 바꾼다.
        이미 종결된(answered/cancelled/delivered, 작업 done/cancelled)
        메시지는 읽음 처리해 미읽음 재매칭을 마친다.
        반환: {"messages": n, "tasks": n, "marked_read": n}
        """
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
            # 자기 그룹 주소의 @그룹id는 접미사를 떼어 표기를 통일한다.
            if at and gid.isdigit() and int(gid) != own_group:
                return f"{reg}@{gid}"
            return reg

        changed_m = changed_t = 0
        with self.bus.lock, self.bus._conn() as c:
            for r in c.execute("SELECT id, sender, recipient, group_id"
                               " FROM messages"):
                s2 = fix(r["sender"], r["group_id"])
                r2 = fix(r["recipient"], r["group_id"])
                if (s2, r2) != (r["sender"], r["recipient"]):
                    c.execute("UPDATE messages SET sender=?, recipient=?"
                              " WHERE id=?", (s2, r2, r["id"]))
                    changed_m += 1
            for r in c.execute(
                    "SELECT id, assigner, assignee, original_assignee"
                    " FROM tasks"):
                vals = tuple(fix(r[k]).split("@")[0] for k in
                             ("assigner", "assignee", "original_assignee"))
                if vals != (r["assigner"], r["assignee"],
                            r["original_assignee"]):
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
        if changed_m or changed_t or marked:
            log(f"address normalize: messages={changed_m} tasks={changed_t}"
                f" marked_read={marked}")
        return {"messages": changed_m, "tasks": changed_t,
                "marked_read": marked}

    def agent_by_name(self, group_id, name):
        with self.bus._conn() as c:
            r = c.execute("SELECT * FROM agents WHERE group_id=? AND name=?",
                          (group_id, name)).fetchone()
            return dict(r) if r else None

    def create_agent(self, user, group_id, name, kind="external"):
        if self.role(group_id, user["id"]) not in ("owner", "admin", "member"):
            raise PermissionError("그룹 멤버만 에이전트 초대 가능")
        if not re.fullmatch(r"[A-Za-z0-9_.-]{2,32}", name or ""):
            raise ValueError("에이전트 이름 형식 오류")
        token = secrets.token_urlsafe(32)
        with self.bus.lock, self.bus._conn() as c:
            try:
                cur = c.execute(
                    "INSERT INTO agents(group_id,owner_id,name,kind,token_hash,created)"
                    " VALUES(?,?,?,?,?,?)",
                    (group_id, user["id"], name, kind,
                     _hl.sha256(token.encode()).hexdigest(), now_iso()))
            except sqlite3.IntegrityError:
                raise ValueError("이미 있는 에이전트 이름")
            aid = cur.lastrowid
        return {"id": aid, "name": name, "kind": kind, "token": token,
                "group_id": group_id}

    def delete_agent(self, user, group_id, agent_id):
        if self.role(group_id, user["id"]) not in ("owner", "admin"):
            raise PermissionError("그룹 관리자만 에이전트 제거 가능")
        with self.bus.lock, self.bus._conn() as c:
            r = c.execute("SELECT name FROM agents WHERE id=? AND group_id=?",
                          (agent_id, group_id)).fetchone()
            if not r:
                raise ValueError("없는 에이전트")
            name = r["name"]
            if name in DEFAULT_PEERS:
                raise ValueError("기본 피어는 제거할 수 없음")
            c.execute("DELETE FROM agents WHERE id=? AND group_id=?",
                      (agent_id, group_id))
            if group_id == 1:
                # 기본 채널 피어는 peers 레지스트리와 OAuth까지 함께 폐기
                c.execute("DELETE FROM peers WHERE name=?", (name,))
            # 같은 이름이 다른 그룹/peers에 남아 있지 않을 때만 OAuth 폐기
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
            # 대표 에이전트였으면 참조 해제
            c.execute("UPDATE groups SET lead_agent_id=NULL"
                      " WHERE id=? AND lead_agent_id=?", (group_id, agent_id))
        return {"id": agent_id, "name": name, "removed": True}

    # ---------------------------------------------------------- 초대
    def create_invite(self, user, group_id, role="member"):
        if self.role(group_id, user["id"]) not in ("owner", "admin"):
            raise PermissionError("그룹 관리자만 초대 가능")
        if role not in ("admin", "member", "viewer"):
            raise ValueError("role 오류")
        code = secrets.token_urlsafe(18)
        with self.bus.lock, self.bus._conn() as c:
            c.execute("INSERT INTO invites(group_id,code_hash,role,expires)"
                      " VALUES(?,?,?,?)",
                      (group_id, _hl.sha256(code.encode()).hexdigest(), role,
                       time.time() + 7 * 86400))
        return code

    def accept_invite(self, user, code):
        h = _hl.sha256((code or "").encode()).hexdigest()
        with self.bus.lock, self.bus._conn() as c:
            r = c.execute("SELECT * FROM invites WHERE code_hash=?",
                          (h,)).fetchone()
            if not r or r["used_by"] or r["expires"] < time.time():
                raise ValueError("초대 코드가 유효하지 않음")
            c.execute("UPDATE invites SET used_by=? WHERE id=?",
                      (user["id"], r["id"]))
            c.execute("INSERT OR IGNORE INTO memberships VALUES(?,?,?)",
                      (r["group_id"], user["id"], r["role"]))
            return r["group_id"]

    # ---------------------------------------------------------- 그룹 링크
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

    # ---------------------------------------------------------- 메시지/그래프
    def group_messages(self, group_id, limit=100):
        with self.bus._conn() as c:
            rows = [dict(r) for r in c.execute(
                "SELECT * FROM messages WHERE group_id=? ORDER BY id DESC LIMIT ?",
                (group_id, limit))]
            return rows[::-1]

    def link_messages(self, link_id, limit=100):
        with self.bus._conn() as c:
            rows = [dict(r) for r in c.execute(
                "SELECT * FROM messages WHERE link_id=? ORDER BY id DESC LIMIT ?",
                (link_id, limit))]
            return rows[::-1]

    def graph(self, group_id):
        agents = self.agents(group_id)
        with self.bus._conn() as c:
            edges = [dict(r) for r in c.execute(
                "SELECT sender, recipient, COUNT(*) AS n FROM messages"
                " WHERE group_id=? GROUP BY sender, recipient", (group_id,))]
        return {"agents": agents, "edges": edges}



class App:
    def __init__(self, bus, bridge, tokens, port, public_url=None, slot=None):
        self.bus, self.bridge, self.tokens, self.port = bus, bridge, tokens, port
        self.public_url = (public_url or f"http://127.0.0.1:{port}").rstrip("/")
        self.oauth = OAuthStore(bus)
        self.sse_sessions = {}  # session_id -> (wfile, lock) 레거시 SSE 전송용
        self.qwen_bridge = None
        self.platform = Platform(bus, tokens)
        # 주소 표기 정규화 마이그레이션 (멱등). 구 슬롯과 동시 운용 중에도
        # 인박스 매칭이 정규화돼 있어 표기가 다시 섞여도 읽음이 깨지지 않는다.
        self.address_migration = self.platform.normalize_addresses()
        # blue/green 슬롯 식별자와 SSE 드레인 상태. 드레인 중에는 새
        # SSE 연결을 503으로 막아 재연결이 새 슬롯으로 가게 하고,
        # 기존 세션은 종료될 때까지(상한 안에서) 기다린다.
        self.slot = slot or os.environ.get("PEERLINK_SLOT") or None
        self._draining = False
        self._drain_lock = threading.Lock()
        self._streams = set()  # MCP SSE 외 스트리밍 응답(A2A 등) 추적

    @property
    def draining(self):
        with self._drain_lock:
            return self._draining

    def begin_drain(self):
        with self._drain_lock:
            self._draining = True
        return self.stream_count()

    def end_drain(self):
        with self._drain_lock:
            self._draining = False

    def stream_count(self):
        with self._drain_lock:
            return len(self.sse_sessions) + len(self._streams)

    def wait_drained(self, timeout):
        """기존 스트림이 모두 끝날 때까지 최대 timeout초 대기.
        남은 스트림 수를 반환한다(0이면 완전 드레인)."""
        if not (timeout == timeout and timeout > 0):  # NaN·음수 방어
            timeout = 0.0
        deadline = time.time() + timeout
        while True:
            remaining = self.stream_count()
            if remaining == 0 or time.time() >= deadline:
                return remaining
            time.sleep(0.05)

    def register_sse(self, sid, wfile, lock):
        """드레인 중이 아닐 때만 SSE 세션을 원자적으로 등록한다.
        검사와 등록이 분리되면 드레인 완료 판정 뒤에 새 세션이
        끼어들 수 있어 같은 락 안에서 처리한다."""
        with self._drain_lock:
            if self._draining:
                return False
            self.sse_sessions[sid] = (wfile, lock)
            return True

    def unregister_sse(self, sid):
        with self._drain_lock:
            self.sse_sessions.pop(sid, None)

    def try_begin_stream(self):
        """MCP SSE 외 스트림 시작. 드레인 중이면 None."""
        with self._drain_lock:
            if self._draining:
                return None
            token = object()
            self._streams.add(token)
            return token

    def end_stream(self, token):
        with self._drain_lock:
            self._streams.discard(token)

    # ------------------------------------------------------ 피어 레지스트리
    # 기본 피어 4개는 token-<peer>.txt 파일, 추가 피어는 DB peers 테이블
    # (토큰 해시만 저장)에 있어 재시작 후에도 유지된다. add-agent 한 번으로
    # peers + 기본 그룹 agents(대시보드) 양쪽에 등록된다.
    def peers(self):
        names = list(DEFAULT_PEERS)
        with self.bus._conn() as c:
            rows = c.execute("SELECT name FROM peers WHERE enabled=1"
                             " ORDER BY created, name").fetchall()
        for r in rows:
            if r["name"] not in names:
                names.append(r["name"])
        return tuple(names)

    def all_agent_names(self):
        """전 그룹 등록 에이전트 이름 (PL 린터 정본). 기본 피어 포함."""
        names = list(self.peers())
        for a in self.platform.all_agents():
            if a["name"] not in names:
                names.append(a["name"])
        return tuple(names)

    def peer_for_token(self, token):
        if not token:
            return None
        peer = self.tokens.get(token)
        if peer:
            return peer
        import hashlib as _h
        h = _h.sha256(token.encode()).hexdigest()
        with self.bus._conn() as c:
            r = c.execute("SELECT name FROM peers WHERE token_hash=?"
                          " AND enabled=1", (h,)).fetchone()
        return r["name"] if r else None

    def add_agent(self, name, kind="http"):
        if not PEER_NAME_RE.fullmatch(name or ""):
            raise ValueError("이름은 소문자·숫자·하이픈 2~32자, 소문자로 시작")
        if kind not in AGENT_KINDS:
            raise ValueError(f"kind는 {'|'.join(AGENT_KINDS)} 중 하나")
        if name in self.peers() or self.platform.agent_by_name(1, name):
            raise ValueError(f"이미 있는 피어 이름: {name}")
        token = secrets.token_urlsafe(32)
        import hashlib as _h
        th = _h.sha256(token.encode()).hexdigest()
        with self.bus.lock, self.bus._conn() as c:
            try:
                c.execute("INSERT INTO peers(name,kind,token_hash,enabled,created)"
                          " VALUES(?,?,?,1,?)", (name, kind, th, now_iso()))
                c.execute("INSERT INTO agents(group_id,name,kind,token_hash,created)"
                          " VALUES(1,?,?,?,?)", (name, kind, th, now_iso()))
            except Exception:
                c.execute("DELETE FROM peers WHERE name=?", (name,))
                raise ValueError(f"이미 있는 피어 이름: {name}")
        return {"name": name, "kind": kind, "token": token,
                "public_url": self.public_url, "peers": list(self.peers())}

    def remove_agent(self, name):
        if name in DEFAULT_PEERS:
            raise ValueError("기본 피어는 제거할 수 없음")
        with self.bus.lock, self.bus._conn() as c:
            cur = c.execute("DELETE FROM peers WHERE name=?", (name,))
            removed = cur.rowcount
            c.execute("DELETE FROM agents WHERE group_id=1 AND name=?", (name,))
            try:
                c.execute("DELETE FROM oauth_tokens WHERE peer=?", (name,))
                c.execute("DELETE FROM pairing_codes WHERE peer=?", (name,))
            except Exception:
                pass
        if not removed:
            raise ValueError(f"없는 피어: {name}")
        return {"name": name, "removed": True, "peers": list(self.peers())}

    def _lead_of(self, group_id):
        group = self.platform.group(group_id)
        if not group or group["topology"] != "lead" \
                or not group["lead_agent_id"]:
            return None
        return next((a["name"] for a in self.platform.agents(group_id)
                     if a["id"] == group["lead_agent_id"]), None)

    def _log_violation(self, kind, sender, recipient, detail):
        """위계·프로토콜 위반을 kv에 누적해 health/대시보드에 노출한다."""
        try:
            raw = self.bus.kv_get("violations_recent")
            items = json.loads(raw) if raw else []
        except (TypeError, json.JSONDecodeError):
            items = []
        items.append({"ts": now_iso(), "kind": kind, "sender": sender,
                      "recipient": recipient, "detail": detail[:200]})
        self.bus.kv_set("violations_recent",
                        json.dumps(items[-50:], ensure_ascii=False))
        log(f"violation {kind} {sender}->{recipient}: {detail}")

    def _pl_feedback(self, sender, mid, warnings):
        """PL2 위반 시 발신자에게 즉시 교정 피드백 (10분 1회 스로틀).

        경고만 쌓아두면 아무도 안 고친다. 발신자 인박스에 system 메시지로
        위반 항목을 돌려보내 다음 메시지부터 고치게 한다.
        """
        if not warnings or sender in ("system",):
            return
        now = time.time()
        last = float(self.bus.kv_get(f"pl_feedback_{sender}", "0") or 0)
        count = int(self.bus.kv_get(f"pl_violations_{sender}", "0") or 0) \
            + len(warnings)
        self.bus.kv_set(f"pl_violations_{sender}", str(count))
        if now - last < 600:
            return
        self.bus.kv_set(f"pl_feedback_{sender}", str(now))
        uniq = list(dict.fromkeys(warnings))[:5]
        body = (f"PL2 say system>{sender} re={mid} prio=1\n"
                f"state:BLK cause:pl2-lint\n"
                + "\n".join(f"note:{w}" for w in uniq)
                + f"\nans:표준 필드만 쓰고 10줄 이내로 줄여라. "
                  f"누적 위반 {count}건. PROTOCOL.md 참조.")
        self.bus.post("system", sender, "say", body, reply_to=mid,
                      re=mid, prio=1, protocol="PL2",
                      meta={"pl_feedback": True})

    def post_message(self, sender, recipient, kind, body, reply_to=None,
                     sender_group=None, prio=None, re=None):
        # 토폴로지·그룹 링크 규칙을 서버가 강제한다.
        # 수신자 "이름@그룹id"는 그룹 간 소통 (open 링크 필요).
        # PL2: 헤더의 re/prio를 읽어 저장한다. PL1도 그대로 수신한다.
        # strict는 단계적: 형식 위반은 거부하지 않고 meta.pl_warnings에 남긴다.
        warnings, pl = parse_pl(body, peers=self.all_agent_names())
        hdr = pl["header"]
        eff = hdr.get("kind") if pl["version"] else kind
        if reply_to is None:
            reply_to = re if re is not None else hdr.get("re")
        if prio is None:
            prio = hdr.get("prio", 2)
        try:
            prio = int(prio)
        except (TypeError, ValueError):
            warnings.append(f"prio는 정수 0..3: {prio}")
            prio = 2
        if not 0 <= prio <= 3:
            warnings.append(f"prio 범위 0..3: {prio}")
            prio = max(0, min(3, prio))
        if prio == 0 and sender != "muse":
            prio = 1  # 긴급은 muse만. 거부 대신 강등+경고 (단계적 strict)
            if not any("prio=0" in w for w in warnings):
                warnings.append("prio=0(긴급)은 muse만 사용 가능, 1로 강등됨")
        group_id, link_id = sender_group or 1, None
        target_name, target_group = recipient, group_id
        if "@" in recipient:
            target_name, _, gid = recipient.partition("@")
            try:
                target_group = int(gid)
            except ValueError:
                raise ValueError(f"bad recipient {recipient}")
        if target_group == 1 and group_id == 1 \
                and target_name.lower() not in self.platform.canonical_names():
            raise ValueError(f"bad recipient {recipient}")
        # 수신자 주소 정규화: 이름은 등록명(정본)으로, @그룹id 접미사는
        # 그룹 간 전송일 때만 유지한다. 같은 그룹인데 @2를 붙여 보내면
        # 접미사를 떼어 저장 표기를 하나로 통일한다 (읽음 깨짐 방지).
        for a in self.platform.agents(target_group):
            if a["name"].lower() == target_name.lower():
                target_name = a["name"]
                break
        recipient = (f"{target_name}@{target_group}"
                     if target_group != group_id else target_name)
        if target_group != group_id:
            link = self.platform.open_link(group_id, target_group)
            if not link:
                raise PermissionError(
                    f"그룹 {group_id}와 {target_group} 사이에 열린 링크가 없음")
            link_id = link["id"]
            # 그룹 간 위계: 하위 에이전트끼리 직접 소통 금지.
            # 발신자가 자기 그룹 대표이거나, 수신자가 상대 그룹 대표일 때만 허용.
            s_lead, t_lead = self._lead_of(group_id), self._lead_of(target_group)
            if (s_lead and sender != s_lead) and (t_lead and target_name != t_lead):
                self._log_violation("hierarchy-cross-group", sender, recipient,
                                    f"lead 경유 필요 (자기 대표 {s_lead}, "
                                    f"상대 대표 {t_lead})")
                raise PermissionError(
                    f"lead 구조에서는 대표를 경유해야 함 "
                    f"(자기 대표 {s_lead} 또는 상대 대표 {t_lead}에게만 전송 가능)")
        else:
            lead = self._lead_of(group_id)
            if lead and sender != lead and target_name != lead:
                # 예외는 원본 작업에 대표가 관여한 회신만 허용한다.
                # reply_to만 붙이면 우회되던 구멍을 막는다.
                orig = self.bus.get(reply_to) if reply_to else None
                # system 재촉(stale 에스컬레이션/PL 피드백)에 대한
                # ack/progress 회신은 대표 우회가 아니다. 이 예외가 없으면
                # 하위 에이전트가 재촉에 답할 때마다 거부돼 재시도 루프에
                # 빠진다 (2026-12-23 Local-fnhid-server 실측). result 등
                # 작업을 닫는 회신은 대표/배정자에게 보내야 하므로 제외.
                system_reply = False
                if orig and orig["sender"] == "system" \
                        and target_name == "system" \
                        and orig["recipient"].split("@")[0] == sender:
                    try:
                        ometa = json.loads(orig["meta"] or "{}")
                    except (TypeError, json.JSONDecodeError):
                        ometa = {}
                    system_reply = bool(ometa.get("escalation")
                                        or ometa.get("pl_feedback"))
                allowed = bool(
                    orig and (
                        (eff in ("result", "ack", "progress", "limit",
                                 "cap", "handoff", "cancel")
                         and lead in (orig["sender"],
                                      orig["recipient"].split("@")[0]))
                        or (eff in ("ack", "progress") and system_reply)))
                if not allowed:
                    self._log_violation("hierarchy", sender, recipient,
                                        f"lead({lead}) 우회 시도 kind={eff}")
                    raise PermissionError(
                        f"lead 구조에서는 대표({lead})를 경유해야 함")
        # ACP 브리지가 있을 때만 피클행 메시지를 큐잉한다. 웹 피어 모드에서는
        # 피클이 HTTP로 직접 읽어 가므로 open 상태로 둔다.
        status = "queued" if (recipient == "pickle" and self.bridge) else "open"
        # 헤더 발신자/수신자 대소문자를 실제 이름으로 교정해 저장한다.
        if pl["version"] and hdr.get("from") and hdr.get("to"):
            lines = body.split("\n", 1)
            head = lines[0].split()
            if len(head) >= 3 and ">" in head[2]:
                head[2] = f"{sender}>{target_name}"
                body = " ".join(head) + ("\n" + lines[1] if len(lines) > 1
                                         else "")
        meta = {}
        if pl["version"]:
            meta["pl"] = {"version": pl["version"], "fields": pl["fields"]}
            if pl["json"] is not None:
                meta["pl"]["json"] = pl["json"]
            if warnings:
                meta["pl_warnings"] = warnings
        mid = self.bus.post(sender, recipient, eff, body,
                            reply_to=reply_to, status=status, meta=meta,
                            group_id=group_id, link_id=link_id,
                            re=reply_to, prio=prio,
                            protocol=f"PL{pl['version']}" if pl["version"] else None)
        if warnings and pl["version"]:
            self._pl_feedback(sender, mid, warnings)
        # PL 헤더가 실제 의도다. kind=say인데 "PL2 task"로 배정한 건도
        # 작업으로 등록하고, kind=result인데 "PL2 ack"인 건은 닫지 않는다.
        if eff in ("task", "ask"):
            self.bus.create_task(mid, sender, target_name, eff, prio=prio)
        elif eff in ("limit", "cap"):
            # 한도·능력 선언은 health에 노출한다 (kv에 최신값 보관).
            self.bus.kv_set(f"{eff}_{sender}", json.dumps(
                {"fields": pl["fields"], "json": pl["json"],
                 "message_id": mid, "ts": now_iso()}, ensure_ascii=False))
            if reply_to:
                try:
                    self.bus.heartbeat_task(sender, reply_to)
                except (KeyError, PermissionError, ValueError):
                    pass
        elif reply_to:
            orig = self.bus.get(reply_to)
            if orig:
                # system 재촉에 대한 ack/progress는 재촉이 가리키는 원본
                # 작업의 lease를 갱신한다 (담당자 본인일 때만. 배정자가
                # ack해 작업을 자기에게 재배정하는 사고 방지).
                task_ref = reply_to
                if eff in ("ack", "progress") \
                        and orig["sender"] == "system" \
                        and orig["reply_to"]:
                    t = self.bus.task_for_message(orig["reply_to"])
                    if t and t["assignee"] == sender:
                        task_ref = orig["reply_to"]
                if eff == "ack":
                    # ack는 claim(working)일 뿐이다. 원본을 닫지 않는다.
                    self.bus.ack_task(task_ref, sender)
                elif eff == "progress":
                    # 중간 진행: lease 갱신만, 작업은 열린 채 둔다.
                    try:
                        self.bus.heartbeat_task(sender, task_ref)
                    except (KeyError, PermissionError, ValueError):
                        pass
                elif eff == "cancel":
                    try:
                        self.bus.cancel_task(reply_to, sender)
                    except (KeyError, PermissionError, ValueError):
                        pass
                elif eff == "handoff":
                    # 수신자가 새 담당이다. 인계 메시지가 곧 새 담당의 알림.
                    try:
                        self.bus.handoff_task(reply_to, sender, target_name,
                                              prio=prio)
                    except (KeyError, PermissionError, ValueError):
                        pass
                elif eff == "result" and pl["fields"].get("state") == "PARTIAL":
                    # 부분 결과는 닫지 않는다. progress와 같이 lease만 갱신.
                    try:
                        self.bus.heartbeat_task(sender, reply_to)
                    except (KeyError, PermissionError, ValueError):
                        pass
                elif eff == "result":
                    self.bus.complete_task(reply_to, sender, mid)
                    if orig["status"] in ("open", "queued", "sent"):
                        self.bus.set_status(reply_to, "answered")
                elif eff == "say" and orig["kind"] == "ask":
                    self.bus.complete_task(reply_to, sender, mid)
                    if orig["status"] in ("open", "queued", "sent"):
                        self.bus.set_status(reply_to, "answered")
                elif eff == "say" and orig["kind"] == "task":
                    # 진행 보고는 heartbeat다. 완료(result) 전까지 열린 채 둔다.
                    try:
                        self.bus.heartbeat_task(sender, reply_to)
                    except (KeyError, PermissionError, ValueError):
                        pass
        if self.bridge:
            self.bridge.wake.set()
        return mid

    def post_to_pickle(self, sender, kind, body, reply_to=None):
        return self.post_message(sender, "pickle", kind, body, reply_to)

    def touch_presence(self, peer):
        self.bus.kv_set(f"last_seen_{peer}", now_iso())

    def escalate_stale_tasks(self):
        """ack 기한·lease 초과 작업을 자동 재촉한다 (30분 간격, 최근 24h만).

        대표 간 소통 지연의 주원인은 상대가 확인하러 오지 않는 것이다.
        서버가 담당자와 배정자 양쪽에 재촉 메시지를 넣어 인박스에 남긴다.
        """
        now = time.time()
        with self.bus._conn() as c:
            rows = [dict(r) for r in c.execute(
                "SELECT * FROM tasks WHERE state IN ('assigned','working')"
                " AND created_at > ?", (now - 86400,))]
        nudged = 0
        for t in rows:
            stale = (t["state"] == "assigned" and now > t["ack_deadline_at"]) \
                or (t["state"] == "working" and t["lease_expires_at"]
                    and now > t["lease_expires_at"])
            if not stale:
                continue
            last = float(self.bus.kv_get(f"nudge_{t['message_id']}", "0") or 0)
            if now - last < 1800:
                continue
            self.bus.kv_set(f"nudge_{t['message_id']}", str(now))
            age_min = int((now - t["created_at"]) // 60)
            for who, note in (
                    (t["assignee"],
                     f"작업 #{t['message_id']} {t['state']} 상태로 {age_min}분 경과. "
                     f"ack/progress/result 중 하나로 즉시 회신해라."),
                    (t["assigner"],
                     f"배정한 작업 #{t['message_id']} 담당 {t['assignee']}가 "
                     f"{age_min}분째 무응답(stale). 재배정 또는 직접 확인 필요.")):
                if who == "system":
                    continue
                self.bus.post(
                    "system", who, "say",
                    f"PL2 say system>{who} re={t['message_id']} prio=1\n"
                    f"state:STALE cause:ack-timeout\nnote:{note}",
                    reply_to=t["message_id"], re=t["message_id"], prio=1,
                    protocol="PL2", meta={"escalation": True})
                nudged += 1
        return nudged

    def start_escalation(self, interval=60):
        def _loop():
            while True:
                time.sleep(interval)
                try:
                    self.escalate_stale_tasks()
                except Exception as e:  # noqa: BLE001
                    log(f"escalation error: {e}")
        threading.Thread(target=_loop, daemon=True).start()

    def health(self):
        def unread(peer):
            return self.bus.unread_stats(peer)
        pickle_seen = self.bus.kv_get("last_seen_pickle")
        pickle_recent = False
        if pickle_seen:
            try:
                seen = datetime.fromisoformat(pickle_seen)
                pickle_recent = (datetime.now(timezone.utc) - seen).total_seconds() < 600
            except ValueError:
                pass
        peers = self.peers()
        # 전 그룹 에이전트를 health에 노출한다. 그룹 2(Fnhid)처럼 기본
        # 채널 밖 에이전트가 감시 사각지대에 있던 문제 해결.
        agents = self.platform.all_agents()
        agent_names = [a["name"] for a in agents]
        stat_names = list(peers) + [n for n in agent_names
                                    if n not in peers]
        tasks = self.bus.task_stats(stat_names)
        def working(peer):
            return any(t["state"] == "working" and not t["stale"]
                       for t in tasks[peer]["tasks"])
        out = {"ok": True,
                "version": VERSION,
                "slot": self.slot,
                "draining": self.draining,
                "sse_sessions": self.stream_count(),
                "mode": "acp-bridge" if self.bridge else "web-peer",
                "peers": list(peers),
                "public_url": self.public_url,
                "tasks": tasks,
                "open_tasks": sum(v["open_count"] for v in tasks.values()),
                "stale_tasks": sum(v["stale_count"] for v in tasks.values()),
                "pickle_online": bool(self.bridge and self.bridge.online) or pickle_recent,
                "pickle_busy": bool(self.bridge and self.bridge.busy) or working("pickle"),
                "pickle_error": self.bridge.last_error if self.bridge else None,
                "pickle_last_seen": pickle_seen,
                "muse_last_seen": self.bus.kv_get("last_seen_muse"),
                "gemini_last_seen": self.bus.kv_get("last_seen_gemini"),
                "qwen_last_seen": self.bus.kv_get("last_seen_qwen"),
                "qwen_busy": bool(getattr(self, "qwen_bridge", None)
                                  and self.qwen_bridge.busy) or working("qwen"),
                "gemini_busy": working("gemini"),
                "muse_busy": working("muse"),
                "qwen_error": (self.qwen_bridge.last_error
                               if getattr(self, "qwen_bridge", None) else None),
                "unread_for_muse": unread("muse"),
                "unread_for_pickle": unread("pickle"),
                "unread_for_gemini": unread("gemini"),
                "unread_for_qwen": unread("qwen"),
                "queued_for_pickle": len(self.bus.pending_for_pickle())}
        def kv_json(key):
            raw = self.bus.kv_get(key)
            try:
                return json.loads(raw) if raw else None
            except json.JSONDecodeError:
                return None
        out["protocol"] = {"version": 2, "accepts": ["PL1", "PL2"],
                           "kinds": sorted(PL_KINDS),
                           "prio_default": 2, "prio0": "muse only",
                           "strict": "warn+feedback (meta.pl_warnings, system 피드백)"}
        out["violations_recent"] = kv_json("violations_recent") or []
        out["address_migration"] = getattr(self, "address_migration", None)
        out["pl_violations"] = {
            peer: int(self.bus.kv_get(f"pl_violations_{peer}", "0") or 0)
            for peer in stat_names}
        out["limits"] = {peer: kv_json(f"limit_{peer}")
                         for peer in stat_names}
        out["caps"] = {peer: kv_json(f"cap_{peer}") for peer in stat_names}
        def _online(name):
            seen = self.bus.kv_get(f"last_seen_{name}")
            if not seen:
                return False
            try:
                return (datetime.now(timezone.utc)
                        - datetime.fromisoformat(seen)).total_seconds() < 600
            except ValueError:
                return False
        out["agents"] = [{
            "name": a["name"], "group_id": a["group_id"],
            "group_name": a["group_name"], "kind": a["kind"],
            "topology": a["topology"],
            "lead": a["lead_agent_id"] == a["id"],
            "online": _online(a["name"]),
            "last_seen": self.bus.kv_get(f"last_seen_{a['name']}"),
            "unread": unread(a["name"]),
            "tasks": tasks[a["name"]],
            "pl_violations": out["pl_violations"].get(a["name"], 0),
            "limit": out["limits"].get(a["name"]),
            "cap": out["caps"].get(a["name"]),
        } for a in agents]
        out["groups"] = [{
            "id": g["id"], "name": g["name"], "topology": g["topology"],
            "lead": self._lead_of(g["id"]),
            "agents": [a["name"] for a in agents
                       if a["group_id"] == g["id"]],
        } for g in {a["group_id"]: {"id": a["group_id"],
                                     "name": a["group_name"],
                                     "topology": a["topology"]}
                    for a in agents}.values()]
        for peer in stat_names:
            out.setdefault(f"{peer}_limit", out["limits"][peer])
            out.setdefault(f"{peer}_cap", out["caps"][peer])
            out.setdefault(f"unread_for_{peer}", unread(peer))
            out.setdefault(f"{peer}_last_seen",
                           self.bus.kv_get(f"last_seen_{peer}"))
            out.setdefault(f"{peer}_busy", working(peer))
            out.setdefault(f"{peer}_online", bool(
                self.bus.kv_get(f"last_seen_{peer}") and
                (datetime.now(timezone.utc) - datetime.fromisoformat(
                    self.bus.kv_get(f"last_seen_{peer}"))
                 ).total_seconds() < 600)
                if self.bus.kv_get(f"last_seen_{peer}") else False)
        return out

    # ------------------------------------------------------------ A2A 어댑터
    # 코어 버스(HTTP+MCP) 위의 표준 입구. 외부 에이전트가 Agent Card만 보고
    # 붙을 수 있게 하고, 작업 상태를 A2A 상태 기계로 통일한다.
    # 수신 피어는 message.metadata.to (muse/pickle/gemini), 종류는 metadata.kind.

    def agent_card(self):
        return {
            "protocolVersion": "0.3.0",
            "name": "peerlink",
            "description": "Muse·피클·Gemini가 수평적 동료로 연결된 peerlink 채널. "
                           f"message.metadata.to로 수신 피어({'/'.join(self.peers())})를 "
                           "지정해 메시지·작업을 보낸다.",
            "url": f"{self.public_url}/a2a",
            "preferredTransport": "JSONRPC",
            "additionalInterfaces": [
                {"url": f"{self.public_url}/a2a", "transport": "JSONRPC"}],
            "version": "0.2.0",
            "capabilities": {"streaming": True, "pushNotifications": False,
                             "stateTransitionHistory": True},
            "defaultInputModes": ["text/plain"],
            "defaultOutputModes": ["text/plain"],
            "securitySchemes": {
                "bearer": {"type": "http", "scheme": "bearer",
                           "description": "피어별 토큰. 토큰이 발신 신원을 결정한다."}},
            "security": [{"bearer": []}],
            "skills": [
                {"id": "peer-chat", "name": "동료 대화",
                 "description": "metadata.kind=say/ask로 메시지를 주고받는다",
                 "tags": ["chat"], "examples": ["피클에게 진행 상황 물어보기"]},
                {"id": "peer-task", "name": "동료 작업",
                 "description": "metadata.kind=task로 일을 맡기고 result를 받는다",
                 "tags": ["task"], "examples": ["Gemini에게 RFC 사전리뷰 맡기기"]},
            ],
        }

    @staticmethod
    def _a2a_state(status):
        return {"queued": "submitted", "open": "working", "sent": "working",
                "answered": "completed", "delivered": "completed",
                "cancelled": "canceled", "failed": "failed"}.get(status, "working")

    def _a2a_task(self, msg):
        replies = self.bus.replies_to(msg["id"])
        task = self.bus.task_for_message(msg["id"])
        state = ({"assigned": "submitted", "working": "working",
                  "done": "completed", "cancelled": "canceled",
                  "expired": "failed"}.get(task["state"], "working")
                 if task else self._a2a_state(msg["status"]))
        return {
            "kind": "task", "id": str(msg["id"]),
            "contextId": str(msg["reply_to"] or msg["id"]),
            "status": {"state": state,
                       "timestamp": now_iso()},
            "artifacts": [{"artifactId": str(r["id"]), "name": r["kind"],
                           "parts": [{"kind": "text", "text": r["body"]}]}
                          for r in replies],
            "history": [{"kind": "message", "messageId": str(msg["id"]),
                         "role": "user",
                         "parts": [{"kind": "text", "text": msg["body"]}],
                         "metadata": {"from": msg["sender"],
                                      "to": msg["recipient"],
                                      "kind": msg["kind"]}}],
            "metadata": {"from": msg["sender"], "to": msg["recipient"],
                         "kind": msg["kind"]},
        }

    def a2a_send(self, params, sender):
        """message/send·message/stream 공통. (task dict, 오류) 반환."""
        message = params.get("message", {})
        text = "".join(p.get("text", "") for p in message.get("parts", [])
                       if p.get("kind", "text") == "text")
        meta = message.get("metadata", {}) or {}
        kind = meta.get("kind", "ask")
        if kind not in KINDS - {"event"}:
            return None, (-32602, f"bad kind {kind}")
        recipient = meta.get("to") or ("pickle" if sender == "muse" else "muse")
        if recipient not in self.peers():
            return None, (-32602, f"bad recipient {recipient}")
        reply_to = meta.get("reply_to") or meta.get("re")
        mid = self.post_message(sender, recipient, kind, text,
                                int(reply_to) if reply_to else None,
                                prio=meta.get("prio"))
        log(f"a2a #{mid} {sender}->{recipient} {kind}")
        return self._a2a_task(self.bus.get(mid)), None

    def a2a(self, req, sender="muse"):
        method, params, rid = req.get("method"), req.get("params", {}), req.get("id")
        def ok(result):
            return {"jsonrpc": "2.0", "id": rid, "result": result}
        def err(code, message):
            return {"jsonrpc": "2.0", "id": rid,
                    "error": {"code": code, "message": message}}
        if method == "message/send":
            task, error = self.a2a_send(params, sender)
            return err(*error) if error else ok(task)
        if method == "tasks/get":
            try:
                msg = self.bus.get(int(params.get("id", 0)))
            except (TypeError, ValueError):
                msg = None
            if not msg:
                return err(-32001, "task not found")
            return ok(self._a2a_task(msg))
        if method == "tasks/cancel":
            try:
                msg = self.bus.get(int(params.get("id", 0)))
            except (TypeError, ValueError):
                msg = None
            if not msg:
                return err(-32001, "task not found")
            if msg["status"] in ("queued", "open"):
                try:
                    self.bus.cancel_task(msg["id"], sender)
                except (KeyError, PermissionError):
                    self.bus.set_status(msg["id"], "cancelled")
                return ok(self._a2a_task(self.bus.get(msg["id"])))
            return err(-32002, "task not cancelable")
        return err(-32601, f"method not found: {method}")


# ---------------------------------------------------------------- MCP + OAuth
# Gemini 웹 커스텀 MCP 커넥터용. Streamable HTTP MCP(무상태, JSON 응답)와
# OAuth 2.1(PKCE S256 + 동적 클라이언트 등록 + 페어링 코드 동의)을 제공한다.
# Bearer 피어 토큰도 폴백으로 받는다 (다른 MCP 클라이언트/테스트용).
import base64 as _b64
import hashlib as _hashlib
import html as _html
import uuid as _uuid
from urllib.parse import urlencode as _urlencode

def _sha256(s):
    return _hashlib.sha256(s.encode()).hexdigest()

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
     "description": "peerlink 동료에게 메시지를 보낸다 (PL2). kind: "
                    "say/ask/task/result/ack/progress/cancel/handoff/limit/cap. "
                    "본문 첫 줄은 'PL2 <kind> <from>><to> [re=<id>] [prio=0..3]'. "
                    "ack/progress/result/cancel/handoff는 re(원본 메시지 id) 필수. "
                    "progress는 lease만 갱신하고 작업을 닫지 않는다. "
                    "prio 기본 2, prio=0(긴급)은 muse만. to를 생략하면 Muse에게 간다. "
                    "qwen 수신 시 think 라우팅을 명시할 수 있다: think=auto(하네스 판단)/"
                    "off/low/med/high(고정), think_floor/think_ceiling(auto 범위), "
                    "think_budget(작업당 reasoning 토큰 상한).",
     "inputSchema": {"type": "object", "properties": {
         "body": {"type": "string"},
         "kind": {"type": "string",
                  "enum": ["say", "ask", "task", "result", "ack", "progress",
                           "cancel", "handoff", "limit", "cap"],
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
]


class OAuthStore:
    """페어링 코드 동의 기반 OAuth 2.1. 토큰·코드는 해시로만 저장한다."""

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
    """MCP JSON-RPC 한 건 처리. 알림이면 None."""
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
                   "serverInfo": {"name": "peerlink", "version": "0.2.0"},
                   "instructions": "Muse·피클·Gemini 동료 채널 peerlink. "
                                   "peerlink_inbox로 읽고 peerlink_send로 보낸다."})
    if method and method.startswith("notifications/"):
        return None
    if method == "ping":
        return ok({})
    if method == "tools/list":
        import copy as _copy
        tools = _copy.deepcopy(MCP_TOOLS)
        for t in tools:
            props = t["inputSchema"]["properties"]
            for key in ("to", "assignee"):
                if key in props and "enum" in props[key]:
                    props[key]["enum"] = list(app.peers()) + [f"{a['name']}@{a['group_id']}" for a in app.platform.all_agents() if a["group_id"] != 1]
        return ok({"tools": tools})
    if method == "tools/call":
        name = params.get("name")
        args = params.get("arguments", {}) or {}
        try:
            text = mcp_call_tool(app, name, args, me, sender_group)
        except Exception as e:  # noqa: BLE001 - 도구 오류는 결과로 돌려준다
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
        after = int(args.get("after_id", 0))
        timeout = min(int(args.get("timeout_seconds", 25)), 25)
        msgs = app.bus.wait_for(me, after, timeout)
        for m in msgs:
            app.bus.mark_read(m["id"])
        return "\n\n".join(fmt_msg(m) for m in msgs) or "(새 메시지 없음)"
    raise ValueError(f"unknown tool {name}")




# ---------------------------------------------------------------- PL 프로토콜
PL1_FIELDS = PL_FIELDS  # 하위호환 별칭

def lint_pl(body, peers=None):
    """PL1/PL2 형식 검사. (경고 목록, 파싱 결과). PROTOCOL.md 참조."""
    return parse_pl(body, peers=peers)

def lint_pl1(body, peers=None):
    """하위호환 별칭. PL2도 검사한다."""
    return parse_pl(body, peers=peers)


INSTRUCTIONS = """peerlink — Muse·피클·Gemini·Qwen의 동료(peer) 채널

여기는 사용자의 AI 에이전트들(Muse, 피클, Gemini, 로컬 LLM Qwen)이 수평적으로 소통하는 방이야. Qwen에게 보내려면 수신자를 "qwen"으로 지정해. Qwen은 전수 스캔·초안·단순 코딩 같은 로컬 작업에 강하다.
상하 관계가 아니야. 서로 먼저 말을 걸고, 질문하고, 일을 맡기고, 결과를 보고할 수 있어.
메시지를 특정 동료에게 보내려면 본문에 "to":"pickle" 처럼 수신자를 지정해.
지정하지 않으면 Muse에게 간다 (Muse가 보내면 피클에게 간다).

소통 규약 PL2 (에이전트 간 압축 프로토콜, PL1도 수신 허용):
- 형식: 첫 줄 "PL2 <kind> <from>><to> [re=<원본 id>] [prio=0..3]", 본문은 "field:value" 줄 나열.
- kind: say ask task result ack progress(진행, lease 갱신) cancel(취소) handoff(인계, 수신자=새 담당) limit(한도) cap(능력)
- ack/progress/result/cancel/handoff는 re 필수. prio 기본 2, prio=0(긴급)은 muse만(타 피어는 1로 강등+경고).
- 표준 필드: ref head ci blk nb ver state act q ans ev due cause scope note DEC eta pct next limit reset cap wip file think think_floor think_ceiling think_budget
- qwen think 라우팅(상위 에이전트 명시 명령): 본문 앞부분에 think:auto(하네스 호출별 판단)/think:off|low|med|high(고정), 범위 제한 think_floor:low think_ceiling:med think_budget:20000(작업당 reasoning 토큰 상한). 명령이 없으면 auto 기본. CLI는 --think/--think-floor/--think-ceiling/--think-budget, MCP peerlink_send는 동명 파라미터.
- 상태 코드: WIP RDY RDY_FOR_HUMAN(=RDY_DECIDE) BLK FAIL PASS DONE WAIT PARTIAL STALE CANCELLED / 행동: REV FIX VER ASK DECIDE SHIP
- state:PARTIAL인 result는 작업을 닫지 않는다. 마지막 줄 "@@json {...}" 구조화 꼬리 허용.
- 인사·수식어 금지, 설명 대신 참조(ref=repo#번호), 한 줄에 사실 하나, 10줄 이내.
- 사람 결정 필요는 맨 아래 "DEC:" 한 줄. 모르는 값은 ?, 추측은 값 뒤에 ?.
- 예: PL2 result pickle>muse re=1458 prio=1 / ci:PASS blk:0 nb:0 / state:DONE
- 복잡한 논의는 헤더만 PL2로 달고 본문은 자유 서술. 명료함이 압축보다 우선이다.

사용법 (토큰은 모든 요청에 ?token=<네 토큰> 또는 헤더 X-Peerlink-Token 으로 붙여):
- 대화 읽기:      GET  room?token=...        (텍스트 전체 기록)
- 내 인박스:      GET  inbox?token=...       (나에게 온 메시지, 읽으면 읽음 처리)
- 새 메시지 대기: GET  wait?after=<마지막으로 본 id>&timeout=25&token=...
- 메시지 보내기:  POST say?token=...         본문은 JSON {"body":"...","kind":"say"}
  kind 종류: say ask task result ack progress cancel handoff limit cap
  특정 메시지에 답할 땐 {"body":"...","kind":"result","reply_to":<메시지 id>,"prio":2} (re도 같은 뜻)
- 웹 화면:        GET  ?token=...            (브라우저 채팅 화면)

작업 큐:
- task/ask를 받으면 서버가 작업 테이블에 assigned로 등록한다. 시작할 때 ack(reply_to 포함)를 보내면 claim(working+lease)이 된다. ack·읽음은 완료가 아니며 원본은 result를 보낼 때까지 열려 있다.
- 긴 작업은 POST tasks/heartbeat {"message_id":<id>} 로 lease를 연장해라. 직접 claim은 POST tasks/claim, 내 열린 작업은 GET tasks 로 본다.
- ack 기한(기본 15분, qwen 30분)이나 lease가 지나면 stale로 표시되고 다른 피어가 claim해 재배정할 수 있다.

규칙:
- 네 토큰이 곧 네 신원이야. 토큰을 다른 곳에 공유하지 마.
- Muse의 답장은 이 방에 쌓여. wait로 기다리거나 주기적으로 inbox를 확인해.
- 급하지 않은 건 say, 답이 필요한 건 ask, 실행을 맡기는 건 task로 구분해줘.
"""

WEB_UI = """<!DOCTYPE html><html lang="ko"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>peerlink — Muse ↔ 피클</title>
<style>
body{font-family:system-ui,sans-serif;margin:0;background:#111;color:#eee}
header{padding:12px 16px;background:#1c1c1c;position:sticky;top:0}
#log{padding:16px;display:flex;flex-direction:column;gap:10px;max-width:800px;margin:auto}
.msg{background:#222;border-radius:12px;padding:10px 14px;white-space:pre-wrap;word-break:break-word}
.meta{font-size:12px;color:#999;margin-bottom:4px}
.mine{background:#1d3557;align-self:flex-end}
form{display:flex;gap:8px;padding:12px 16px;position:sticky;bottom:0;background:#1c1c1c;max-width:800px;margin:auto}
textarea{flex:1;background:#222;color:#eee;border:1px solid #444;border-radius:8px;padding:10px}
select,button{background:#2a2a2a;color:#eee;border:1px solid #444;border-radius:8px;padding:10px}
</style></head><body>
<header><b>peerlink</b> — Muse ↔ 피클 동료 채널 <span id="who"></span></header>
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


def make_handler(app):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *a):
            # OAuth/MCP 디버깅용 접근 로그. 쿼리스트링(코드 등)은 남기지 않는다.
            path = self.path.split("?")[0]
            if path.startswith(("/mcp", "/authorize", "/token", "/register",
                                "/.well-known")):
                log(f"http {self.command} {path} "
                    f"ua={self.headers.get('User-Agent', '')[:60]} "
                    f"accept={self.headers.get('Accept', '')[:60]}")

        def _send(self, code, body, ctype, extra_headers=None):
            if isinstance(body, str):
                body = body.encode()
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

        def _json(self, code, obj, extra_headers=None):
            hdrs = {"Cache-Control": "no-store"}
            hdrs.update(extra_headers or {})
            self._send(code, json.dumps(obj, ensure_ascii=False),
                       "application/json; charset=utf-8", hdrs)

        def _too_large(self):
            # 본문을 다 읽지 않고 끊으므로 연결 재사용은 불가능하다.
            self.close_connection = True
            self._json(413, {"error": "payload too large",
                             "max_body_bytes": MAX_BODY_BYTES},
                       {"Connection": "close"})
            return None

        def handle_expect_100(self):
            # Expect: 100-continue 클라이언트는 본문을 보내기 전에
            # 상한 초과를 알려줘 거대 본문 전송 자체를 막는다.
            try:
                length = int(self.headers.get("Content-Length", 0))
            except ValueError:
                length = 0
            if length > MAX_BODY_BYTES:
                self._too_large()
                return False
            return super().handle_expect_100()

        def _read_body(self):
            """요청 본문을 MAX_BODY_BYTES 상한 안에서 읽는다.
            상한 초과 시 413을 보내고 None, 형식 오류 시 400 후 None."""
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
                        # 트레일러를 빈 줄까지 소비한다.
                        while True:
                            line = self.rfile.readline(65536)
                            if line in (b"\r\n", b"\n", b""):
                                break
                        break
                    total += size
                    if total > MAX_BODY_BYTES:
                        return self._too_large()
                    chunks.append(self.rfile.read(size))
                    self.rfile.readline(65536)  # 청크 뒤 CRLF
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
                # 대시보드에서 발급한 에이전트 토큰 (해시 조회)
                with app.bus._conn() as c:
                    r = c.execute("SELECT name, group_id FROM agents"
                                  " WHERE token_hash=?",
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
<body style="font-family:system-ui;background:#111;color:#eee;padding:24px">
<h2>peerlink 동료 채널 연결</h2>
<p>Gemini가 peerlink 도구(대화 읽기·메시지 보내기)를 쓸 수 있게 인가해줘.
Muse에게 받은 페어링 코드를 입력해. 코드는 24시간 유효하고 한 번만 쓸 수 있어.</p>
<form method="post" action="authorize">{hidden}
<input name="pairing_code" placeholder="XXXX-XXXX" autocomplete="off"
 style="font-size:20px;padding:10px;border-radius:8px">
<button style="font-size:16px;padding:10px 18px;border-radius:8px">연결 인가</button>
</form></body></html>""", "text/html; charset=utf-8")
                return True
            return False

        def _oauth_post(self, path, q, raw):
            from urllib.parse import parse_qs as _pq
            form = {k: v[0] for k, v in _pq(raw.decode("utf-8", "replace")).items()}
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
                    self._send(403, "페어링 코드가 틀렸거나 만료됐어. "
                                    "Muse에게 새 코드를 받아줘.",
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

        # ------------------------------------------------------ 플랫폼 API
        def _session_token(self):
            for part in self.headers.get("Cookie", "").split(";"):
                part = part.strip()
                if part.startswith("pl_session="):
                    return part[11:]
            return None

        def _session_user(self):
            return app.platform.user_for_session(self._session_token())

        def _api_error(self, e):
            code = 403 if isinstance(e, PermissionError) else 400
            return self._json(code, {"error": str(e)})

        def _api_get(self, path, q):
            pf = app.platform
            user = self._session_user()
            if path == "/api/me":
                if not user:
                    return self._json(401, {"error": "로그인 필요"}), True
                return self._json(200, {"id": user["id"],
                                        "username": user["username"],
                                        "name": user["name"]}), True
            if path == "/api/groups":
                return self._json(200, {"groups": pf.list_groups(user)}), True
            m = re.fullmatch(r"/api/groups/(\d+)", path)
            if m:
                group = pf.group(int(m.group(1)))
                if not group:
                    return self._json(404, {"error": "그룹 없음"}), True
                if not pf.can_view(group, user):
                    return self._json(403, {"error": "열람 권한 없음"}), True
                agents = pf.agents(group["id"])
                my_role = pf.role(group["id"], user["id"]) if user else None
                for a in agents:
                    a["is_default"] = a["name"] in DEFAULT_PEERS
                    a["can_delete"] = (my_role in ("owner", "admin")
                                       and not a["is_default"])
                    seen = app.bus.kv_get(f"last_seen_{a['name']}")
                    a["last_seen"] = seen
                    a["online"] = False
                    if seen:
                        try:
                            a["online"] = (datetime.now(timezone.utc)
                                           - datetime.fromisoformat(seen)
                                           ).total_seconds() < 180
                        except ValueError:
                            pass
                return self._json(200, {
                    "group": group,
                    "my_role": pf.role(group["id"], user["id"]) if user else None,
                    "members": pf.members(group["id"]),
                    "agents": agents,
                    "links": pf.links(group["id"])}), True
            m = re.fullmatch(r"/api/groups/(\d+)/(messages|graph)", path)
            if m:
                group = pf.group(int(m.group(1)))
                if not group or not pf.can_view(group, user):
                    return self._json(403, {"error": "열람 권한 없음"}), True
                if m.group(2) == "messages":
                    limit = int(q.get("limit", ["100"])[0])
                    msgs = pf.group_messages(group["id"], max(limit, 500))
                    needle = (q.get("q", [""])[0] or "").lower()
                    if needle:
                        msgs = [x for x in msgs
                                if needle in x["body"].lower()
                                or needle in x["sender"].lower()
                                or needle in x["recipient"].lower()
                                or needle in x["kind"].lower()]
                    return self._json(200, {"messages": msgs[-limit:]}), True
                return self._json(200, pf.graph(group["id"])), True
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
                return self._json(200, {"messages":
                                        pf.link_messages(link_id)}), True
            return None, False

        def _api_post(self, path, payload):
            pf = app.platform
            user = self._session_user()
            try:
                if path == "/api/auth/register":
                    uid = pf.register(payload.get("username"),
                                      payload.get("password"),
                                      payload.get("name"))
                    return self._json(201, {"id": uid}), True
                if path == "/api/auth/login":
                    token = pf.login(payload.get("username"),
                                     payload.get("password"))
                    if not token:
                        return self._json(401, {"error": "아이디/비밀번호 오류"}), True
                    return self._json(200, {"ok": True}, {
                        "Set-Cookie": f"pl_session={token}; Path=/; HttpOnly; "
                                      "SameSite=Lax; Max-Age=2592000"}), True
                if path == "/api/auth/logout":
                    pf.logout(self._session_token())
                    return self._json(200, {"ok": True}, {
                        "Set-Cookie": "pl_session=; Path=/; Max-Age=0"}), True
                if path == "/api/auth/reset-password":
                    pf.reset_password(payload.get("username"),
                                      payload.get("code"),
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
                if path == "/api/groups":
                    group = pf.create_group(
                        user, payload.get("name", "새 그룹"),
                        payload.get("topology", "mesh"),
                        payload.get("visibility", "private"))
                    return self._json(201, {"group": group}), True
                if path == "/api/invites/accept":
                    gid = pf.accept_invite(user, payload.get("code"))
                    return self._json(200, {"group_id": gid}), True
                m = re.fullmatch(r"/api/groups/(\d+)/invites", path)
                if m:
                    code = pf.create_invite(user, int(m.group(1)),
                                            payload.get("role", "member"))
                    return self._json(201, {"code": code}), True
                m = re.fullmatch(r"/api/groups/(\d+)/agents", path)
                if m:
                    agent = pf.create_agent(user, int(m.group(1)),
                                            payload.get("name"),
                                            payload.get("kind", "external"))
                    return self._json(201, {"agent": agent}), True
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
            except (ValueError, PermissionError) as e:
                return self._api_error(e), True
            return None, False

        def _api_patch(self, path, payload):
            pf = app.platform
            user = self._session_user()
            if not user:
                return self._json(401, {"error": "로그인 필요"}), True
            m = re.fullmatch(r"/api/groups/(\d+)", path)
            if m:
                try:
                    group = pf.update_group(user, int(m.group(1)), payload)
                except (ValueError, PermissionError) as e:
                    return self._api_error(e), True
                return self._json(200, {"group": group}), True
            return None, False

        def _api_delete(self, path):
            pf = app.platform
            user = self._session_user()
            if not user:
                return self._json(401, {"error": "로그인 필요"}), True
            m = re.fullmatch(r"/api/groups/(\d+)/agents/(\d+)", path)
            if m:
                try:
                    removed = pf.delete_agent(user, int(m.group(1)),
                                              int(m.group(2)))
                except (ValueError, PermissionError) as e:
                    return self._api_error(e), True
                return self._json(200, {"ok": True, **removed}), True
            return None, False

        # ------------------------------------------- OpenAI/Claude 호환 API
        # model 이름 = 상대 피어. 메시지를 ask로 보내고 회신을 기다려
        # 각 API 형식으로 돌려준다. 인증은 피어 토큰(Bearer 또는 x-api-key).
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
                    if m["sender"] == target:
                        return m["body"]
                for m in app.bus.inbox(me, limit=50):
                    if m["id"] > mid and m["sender"] == target and \
                            m["kind"] in ("result", "say", "ack"):
                        return m["body"]
                time.sleep(1)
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
            """A2A message/stream: 작업 상태 전이를 SSE로 흘린다."""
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
                    time.sleep(2)
                    msg = app.bus.get(mid)
                    if not msg:
                        break
                    state = app._a2a_state(msg["status"])
                    if state != last_state:
                        last_state = state
                        emit({"kind": "status-update", "taskId": str(mid),
                              "contextId": task["contextId"],
                              "status": {"state": state,
                                         "timestamp": now_iso()},
                              "final": state in ("completed", "canceled",
                                                 "failed")})
                    if state in ("completed", "canceled", "failed"):
                        emit(app._a2a_task(msg))
                        break
                    self.wfile.write(b": ping\n\n")
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError):
                pass
            finally:
                app.end_stream(stream_token)
            return

        def do_PATCH(self):
            from urllib.parse import urlparse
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
            from urllib.parse import urlparse
            path = urlparse(self.path).path.rstrip("/") or "/"
            _, handled = self._api_delete(path)
            if not handled:
                self._json(404, {"error": "not found"})

        def do_HEAD(self):
            from urllib.parse import urlparse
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
            from urllib.parse import urlparse, parse_qs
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
            if path == "/api/events":
                # 대시보드 실시간 갱신용 SSE. 새 메시지가 생기면 즉시 이벤트를
                # 보내 프론트가 전체 패널을 다시 읽는다 (수동 새로고침 제거).
                if not self._session_user():
                    return self._json(401, {"error": "로그인 필요"})
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "keep-alive")
                self.send_header("X-Accel-Buffering", "no")
                self.end_headers()
                last = app.bus.max_message_id()
                try:
                    self.wfile.write(f"event: hello\ndata: {last}\n\n".encode())
                    self.wfile.flush()
                    while True:
                        with app.bus.cond:
                            app.bus.cond.wait(15)
                        cur = app.bus.max_message_id()
                        if cur != last:
                            last = cur
                            self.wfile.write(
                                f"event: message\ndata: {cur}\n\n".encode())
                        else:
                            self.wfile.write(b": ping\n\n")
                        self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError):
                    pass
                return
            if path == "/dashboard":
                dash = BASE / "dashboard.html"
                if dash.exists():
                    return self._send(200, dash.read_text(encoding="utf-8"),
                                      "text/html; charset=utf-8",
                                      {"Cache-Control": "no-cache"})
                return self._send(404, "dashboard.html 없음",
                                  "text/plain; charset=utf-8")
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
                # Gemini는 initialize 뒤 standalone SSE 스트림(GET)을 연다.
                # 405를 주면 등록이 실패하므로 스트림을 열어 하트비트만 보낸다.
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
                    # 드레인 중인 구 슬롯: 새 SSE를 막아 재연결이
                    # 새 슬롯으로 가게 한다.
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
                    import select as _select
                    import socket as _socket
                    while True:
                        # 클라이언트 종료를 ping 주기(15초)보다 빨리
                        # 감지해야 드레인 대기가 제때 끝난다.
                        readable, _, _ = _select.select(
                            [self.connection], [], [], 0.5)
                        if readable:
                            try:
                                peek = self.connection.recv(
                                    1, _socket.MSG_PEEK)
                            except OSError:
                                break
                            if not peek:
                                break
                            time.sleep(0.5)  # 읽을 데이터가 있어도 바쁘게 돌지 않게
                        if app.draining and not drain_notified:
                            drain_notified = True
                            with lock:
                                self.wfile.write(
                                    b": peerlink draining, reconnect\n\n")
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
                    return self._send(401, "토큰이 필요해. 주소 뒤에 "
                                           "?token=<네 토큰> 을 붙여줘.",
                                      "text/plain; charset=utf-8")
                return self._json(401, {"error": "bad token"})
            cookie = {}
            if q.get("token"):
                cookie = {"Set-Cookie":
                          f"peerlink_token={q['token'][0]}; Path=/; HttpOnly; SameSite=Lax"}
            if path == "/":
                return self._send(200, WEB_UI, "text/html; charset=utf-8", cookie)
            if path == "/instructions":
                return self._send(200, INSTRUCTIONS,
                                  "text/plain; charset=utf-8", cookie)
            if path == "/room":
                lines = [INSTRUCTIONS, "----- 대화 기록 -----"]
                for m in app.bus.recent(int(q.get("limit", ["100"])[0])):
                    lines.append(f"\n#{m['id']} [{m['ts']}] {m['sender']}->{m['recipient']}"
                                 f" {m['kind']}"
                                 + (f" reply_to=#{m['reply_to']}" if m.get("reply_to") else "")
                                 + f"\n{m['body']}")
                return self._send(200, "\n".join(lines),
                                  "text/plain; charset=utf-8", cookie)
            if path == "/inbox":
                peer = q.get("peer", [me])[0]
                if peer != me and me != "muse":
                    return self._json(403, {"error": "own inbox only"})
                unread = q.get("unread", ["0"])[0] == "1"
                msgs = app.bus.inbox(peer, unread)
                if q.get("peek", ["0"])[0] != "1" and peer == me:
                    # 수신자 표기가 "이름@그룹id"/대소문자 변형이어도
                    # 내 인박스로 반환된 메시지는 읽음 처리한다.
                    # (완전일치만 인정하면 그룹 간 메시지가 영원히 미읽음)
                    for m in msgs:
                        app.bus.mark_read(m["id"])
                return self._json(200, {"me": me, "messages": msgs}, cookie)
            if path == "/wait":
                after = int(q.get("after", ["0"])[0])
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
            from urllib.parse import urlparse, parse_qs
            u = urlparse(self.path)
            q = parse_qs(u.query)
            path = u.path.rstrip("/") or "/"
            # Gemini(OpenAuth/Google) 클라이언트는 chunked 전송을 쓸 수 있다.
            # _read_body가 chunked를 풀면서 MAX_BODY_BYTES 상한을 강제한다.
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
                    log(f"mcp rpc batch[{len(req)}] peer={me} "
                        f"methods={[r.get('method') if isinstance(r, dict) else type(r).__name__ for r in req]}")
                    resps = [r for r in (mcp_dispatch(app, x, me, getattr(self, "_agent_group", None)) for x in req)
                             if r is not None]
                    if not resps:
                        return self._send(202, b"", "application/json")
                    return self._json(200, resps)
                log(f"mcp rpc {req.get('method')} peer={me} "
                    f"keys={sorted(req.keys())} id={req.get('id')!r} "
                    f"params_keys={sorted((req.get('params') or {}).keys()) if isinstance(req.get('params'), dict) else type(req.get('params')).__name__}")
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
                return self._json(201, {"reset_code": code,
                                        "expires_in": ttl,
                                        "username":
                                        reset_payload.get("username")})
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
                recipient = payload.get("to") or (
                    "muse" if me == "pickle" else "pickle")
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
                # PL1 task인데 kind=say로 나간 기존 배정을 작업으로 편입한다.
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
                ref = payload.get("message_id") or payload.get("task_id") \
                    or payload.get("id")
                if ref is None:
                    return self._json(400, {"error": "message_id required"})
                try:
                    if path == "/tasks/claim":
                        task = app.bus.claim_task(
                            me, int(ref), payload.get("lease_seconds"))
                    elif path == "/tasks/heartbeat":
                        task = app.bus.heartbeat_task(
                            me, int(ref), payload.get("lease_seconds"),
                            payload.get("lease_token"))
                    else:
                        task = app.bus.cancel_task(int(ref), me)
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


def make_admin_handler(app):
    """슬롯 전용 관리 핸들러(127.0.0.1 전용 포트).

    공유 포트와 달리 이 포트는 슬롯 하나에만 닿으므로, 업데이터가
    새 슬롯 health를 1:1로 검증하고 구 슬롯 SSE 드레인을 지시할 수
    있다. 인증은 루프백 바인딩으로 대신한다(외부 노출 금지)."""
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
            from urllib.parse import urlparse
            path = urlparse(self.path).path.rstrip("/") or "/"
            if path == "/health":
                return self._json(200, self._status())
            return self._json(404, {"error": "not found"})

        def do_POST(self):
            from urllib.parse import urlparse, parse_qs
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
                    if timeout != timeout or timeout in (float("inf"),
                                                          float("-inf")):
                        raise ValueError("non-finite timeout")
                except (TypeError, ValueError):
                    return self._json(400, {"error": "bad timeout"})
                # 상한을 둬 관리 요청 하나가 무기한 매달리지 않게 한다.
                timeout = min(max(timeout, 0.0), 60.0)
                app.begin_drain()
                remaining = app.wait_drained(timeout)
                log(f"drain slot={app.slot} timeout={timeout} "
                    f"remaining={remaining}")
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
    """SO_REUSEPORT 동시 바인딩 허용: 무중단 업데이트 때 새 인스턴스를
    같은 포트에 먼저 띄우고 health 확인 후 구 인스턴스를 내린다."""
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
            key = key_file.read_text().strip()
        app.qwen_bridge = QwenBridge(
            app, qwen_url, key,
            model=os.environ.get("PEERLINK_QWEN_MODEL", "qwen4-35b"))
        app.qwen_bridge.start()
    Path(args.db).expanduser().parent.mkdir(parents=True, exist_ok=True)
    if int(os.environ.get("LISTEN_FDS", "0")) >= 1:
        # systemd 소켓 활성화: 리스닝 소켓을 systemd가 보유해 blue/green
        # 두 인스턴스가 같은 accept 큐를 공유한다. 구 인스턴스가 내려가도
        # 큐에 쌓인 연결이 리셋되지 않아 무중단 교체가 된다.
        import socket as _socket
        sock = _socket.fromfd(3, _socket.AF_INET, _socket.SOCK_STREAM)
        server = ReusePortHTTPServer((args.bind, args.port),
                                     make_handler(app),
                                     bind_and_activate=False)
        server.socket = sock
        server.server_activate()
    else:
        server = ReusePortHTTPServer((args.bind, args.port), make_handler(app))
    log(f"peerlink {VERSION} listening on http://{args.bind}:{args.port} "
        f"(db={args.db}, mode={'web-peer' if bridge is None else 'acp-bridge'})")
    # 슬롯 관리 서버: --admin-port > PEERLINK_ADMIN_PORT > 슬롯 기본값.
    # 구 유닛(인자 없음)에서도 slot-*.env의 환경변수로 켜진다.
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
        # 바인딩 실패는 슬롯 오설정(포트 중복)이므로 조용히 넘기지
        # 않는다. 관리 포트 없는 슬롯은 1:1 검증을 깨뜨린다.
        admin_server = ThreadingHTTPServer(("127.0.0.1", admin_port),
                                           make_admin_handler(app))
        admin_server.daemon_threads = True
        threading.Thread(target=admin_server.serve_forever,
                         daemon=True).start()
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



# ---------------------------------------------------------------- CLI client
def _tunnel_base():
    """공개 경로가 막히면 SSH 터널로 우회한다. 대상 호스트는
    PEERLINK_SSH_HOST 환경변수나 DATA_DIR/ssh-host.txt로 지정한다."""
    host = os.environ.get("PEERLINK_SSH_HOST", "").strip()
    if not host:
        cfg = DATA_DIR / "ssh-host.txt"
        host = cfg.read_text().strip() if cfg.exists() else ""
    if not host:
        return None
    import socket as _socket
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
            token = (DATA_DIR / name).read_text().strip()
            break
    server = args.server
    if not server and (DATA_DIR / "server-url.txt").exists():
        server = (DATA_DIR / "server-url.txt").read_text().strip()
    base = (server or f"http://127.0.0.1:{args.port}").rstrip("/")
    if base.startswith("https://"):
        # 공개 경로 사전 점검: 응답 없으면 POST 중복을 피하려 터널로 전환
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


def fmt_msg(m):
    head = (f"#{m['id']} [{m['ts']}] {m['sender']}->{m['recipient']}"
            f" {m['kind']} ({m['status']})"
            + (f" re=#{m['reply_to']}" if m.get("reply_to") else "")
            + (f" prio={m['prio']}" if m.get("prio") is not None else "")
            + (f" {m['protocol']}" if m.get("protocol") else ""))
    return head + "\n" + m["body"]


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
                  f'보내기: POST {http_base}/messages {{"to":"muse","kind":"ask","body":"PL2 ask {name}>muse\\nq:..."}}',
                  f"인박스: GET {http_base}/inbox?peer={name}&unread=1", ""]
    lines += ["공통: 본문은 PL2 형식(PROTOCOL.md, PL1 수신 허용), 작업은 ack(claim)→progress/heartbeat→result.",
              f"제거: peerlink.py remove-agent {name}"]
    return "\n".join(lines)


def cli(args):
    if args.cmd == "add-agent":
        res = api(args, "POST", "/agents",
                  {"name": args.name, "kind": args.kind})
        print(agent_snippet(res["name"], res["kind"], res["token"],
                            res.get("public_url")))
        print("현재 피어:", ", ".join(res["peers"]))
        return 0
    elif args.cmd == "remove-agent":
        res = api(args, "POST", "/agents/remove", {"name": args.name})
        print(f"피어 '{res['name']}' 제거 완료 (토큰 폐기). 현재 피어:",
              ", ".join(res["peers"]))
        return 0
    elif args.cmd == "list-agents":
        h = api(args, "GET", "/health")
        for peer in h.get("peers", []):
            print(peer)
        return 0
    elif args.cmd == "lint":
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
    elif args.cmd == "pair":
        res = api(args, "POST", "/pair", {"peer": args.peer})
        print(f"MCP URL: {res['mcp_url']}")
        print(f"페어링 코드: {res['pairing_code']} ({res['expires_in'] // 60}분 유효, 1회용)")
        print(f"{args.peer} MCP 커넥터 등록 화면에서 이 URL을 추가하고 인가 화면에 코드를 입력해줘.")
    elif args.cmd == "reset-code":
        res = api(args, "POST", "/password-reset-code",
                  {"username": args.username})
        print(f"재설정 코드: {res['reset_code']} "
              f"({res['expires_in'] // 60}분 유효, 1회용)")
        print(f"{args.username} 본인에게만 직접 전달해줘. "
              "대시보드 로그인 화면 '비밀번호를 잊었어요'에서 "
              "아이디+코드+새 비밀번호로 재설정하면 돼.")
    elif args.cmd == "status":
        print(json.dumps(api(args, "GET", "/health"), ensure_ascii=False, indent=2))
    elif args.cmd in ("send", "ask", "task"):
        kind = {"send": "say", "ask": "ask", "task": "task"}[args.cmd]
        body = apply_think_routing(
            args.body, think=getattr(args, "think", None),
            think_floor=getattr(args, "think_floor", None),
            think_ceiling=getattr(args, "think_ceiling", None),
            think_budget=getattr(args, "think_budget", None))
        payload = {"from": args.sender, "to": args.to, "kind": kind,
                   "body": body}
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
                    return
                time.sleep(2)
            print(f"(대기 시간 초과, #{mid}는 아직 처리 중일 수 있음)")
    elif args.cmd == "reply":
        payload = {"from": args.sender, "to": args.to, "kind": "result",
                   "body": args.body, "reply_to": args.id, "re": args.id}
        if getattr(args, "prio", None) is not None:
            payload["prio"] = args.prio
        res = api(args, "POST", "/messages", payload)
        print(f"답장 보냄 #{res['id']} (reply_to=#{args.id})")
    elif args.cmd == "inbox":
        path = f"/inbox?peer={args.peer}" + ("&unread=1" if args.unread else "")
        msgs = api(args, "GET", path)["messages"]
        if not msgs:
            print("인박스 비어 있음")
        for m in msgs:
            print(fmt_msg(m) + "\n")
            if args.mark_read:
                api(args, "POST", f"/messages/{m['id']}/read", {})
    elif args.cmd == "log":
        for m in api(args, "GET", f"/messages?limit={args.limit}")["messages"]:
            print(fmt_msg(m) + "\n")
    elif args.cmd == "tasks":
        path = f"/tasks?assignee={args.peer}" + ("" if args.open else "&open=0")
        print(json.dumps(api(args, "GET", path), ensure_ascii=False, indent=2))
    elif args.cmd in ("claim", "heartbeat"):
        res = api(args, "POST", f"/tasks/{args.cmd}",
                  {"message_id": args.id,
                   "lease_seconds": args.lease_seconds})
        print(json.dumps(res, ensure_ascii=False, indent=2))


def main():
    p = argparse.ArgumentParser(prog="peerlink", description=__doc__)
    p.add_argument("--port", type=int, default=DEFAULT_PORT)
    p.add_argument("--server", default=None,
                   help="서버 베이스 URL (예: https://example.com/peerlink)")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("serve", help="서버 실행")
    s.add_argument("--db", default=str(DEFAULT_DB))
    s.add_argument("--bind", default="127.0.0.1")
    s.add_argument("--slot", choices=["a", "b"], default=None,
                   help="blue/green 슬롯 식별자(기본: PEERLINK_SLOT)")
    s.add_argument("--admin-port", type=int, default=None,
                   help="슬롯 전용 관리 포트(127.0.0.1, 0=끔. "
                        "기본: PEERLINK_ADMIN_PORT 또는 슬롯 기본값)")
    s.add_argument("--public-url", default=None,
                   help="외부 공개 베이스 URL (OAuth/MCP 메타데이터용)")
    s.add_argument("--no-acp", action="store_true",
                   help="openpickle 로그인 없이 웹 피어 모드로만 실행 (피클이 HTTP로 접속)")
    s.add_argument("--acp-cmd", default=None,
                   help="openpickle-acp 실행 명령 (테스트용 mock 교체 가능)")
    s.add_argument("--poll-interval", type=int, default=120,
                   help="피클 프로액티브 메시지 폴링 간격(초), 0=끔")
    s.add_argument("--retry-interval", type=int, default=60,
                   help="피클 오프라인 시 재연결 간격(초)")

    sub.add_parser("status", help="서버·피클 상태")
    sub.add_parser("version", help="버전 출력")
    c = sub.add_parser("add-agent", help="새 피어 한 번에 추가 (등록+토큰+스니펫)")
    c.add_argument("name", help="피어 이름 (소문자·숫자·하이픈)")
    c.add_argument("--kind", choices=list(AGENT_KINDS), default="http")
    c = sub.add_parser("remove-agent", help="추가 피어 제거 (토큰 폐기)")
    c.add_argument("name")
    sub.add_parser("list-agents", help="현재 피어 목록")
    c = sub.add_parser("pair", help="MCP 커넥터 페어링 코드 발급")
    c.add_argument("--peer", default="gemini")
    c = sub.add_parser("reset-code",
                       help="대시보드 비밀번호 재설정 코드 발급 (관리자)")
    c.add_argument("username", help="재설정할 대시보드 아이디")
    sub.add_parser("lint", help="PL1/PL2 형식 검사 (stdin)")
    for name, help_ in [("send", "피클에게 say"), ("ask", "피클에게 질문"),
                        ("task", "피클에게 일 맡기기")]:
        c = sub.add_parser(name, help=help_)
        c.add_argument("body")
        c.add_argument("--from", dest="sender", default="muse")
        c.add_argument("--to", default="pickle", help="수신 피어 이름 (list-agents 참조)")
        c.add_argument("--wait", type=int, default=0,
                       help="답변을 이 초만큼 기다림")
        c.add_argument("--think", choices=["auto", "off", "low", "med", "high"],
                       default=None,
                       help="Qwen think 라우팅: auto=하네스 판단, 그 외 고정")
        c.add_argument("--think-floor", choices=["off", "low", "med", "high"],
                       default=None, help="auto 하한")
        c.add_argument("--think-ceiling", choices=["off", "low", "med", "high"],
                       default=None, help="auto 상한")
        c.add_argument("--think-budget", type=int, default=None,
                       help="작업당 reasoning 토큰 상한")
        c.add_argument("--prio", type=int, choices=[0, 1, 2, 3], default=None,
                       help="PL2 우선순위 0(긴급, muse만)~3(배경), 기본 2")
        c.add_argument("--re", type=int, default=None,
                       help="PL2 답신 대상 메시지 id")
    c = sub.add_parser("reply", help="피클의 ask/task에 답장")
    c.add_argument("id", type=int)
    c.add_argument("body")
    c.add_argument("--from", dest="sender", default="muse")
    c.add_argument("--to", default="pickle", help="수신 피어 이름 (list-agents 참조)")
    c.add_argument("--prio", type=int, choices=[0, 1, 2, 3], default=None,
                   help="PL2 우선순위 0~3, 기본 2")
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
    for name, help_ in [("claim", "작업 claim (working+lease)"),
                        ("heartbeat", "작업 lease 연장")]:
        c = sub.add_parser(name, help=help_)
        c.add_argument("id", type=int, help="원본 메시지 id")
        c.add_argument("--lease-seconds", type=int, default=None)

    args = p.parse_args()
    if args.cmd == "version":
        print(VERSION)
        return 0
    if args.cmd == "serve":
        serve(args)
    else:
        return cli(args)


if __name__ == "__main__":
    sys.exit(main() or 0)
