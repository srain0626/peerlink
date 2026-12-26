"""PL1 / PL2 / PL3 protocol parser, linter, formatter, and think routing."""
from __future__ import annotations

import json
import re

from . import DEFAULT_PEERS, PEER_NAME_RE, NODE_KEY_RE

KINDS = {
    # PL1 / PL2
    "say", "ask", "task", "result", "ack", "event",
    "progress", "cancel", "handoff", "limit", "cap",
    # PL3 workflow & governance extensions
    "stage", "artifact", "verdict", "consult", "escalate", "govern",
}
PL_KINDS = KINDS - {"event"}

PL_FIELDS = {
    # PL1
    "ref", "head", "ci", "blk", "nb", "ver", "state", "act", "q",
    "ans", "ev", "due", "cause", "scope", "note", "DEC", "think",
    "think_floor", "think_ceiling", "think_budget",
    # PL2
    "eta", "pct", "next", "limit", "reset", "cap", "wip", "file",
    "re", "prio",
    # PL3
    "wf", "edge", "node", "role", "goal", "in", "art", "out",
    "verdict", "iter", "slot", "target", "op", "policy", "gate", "reason",
}
PL1_FIELDS = PL_FIELDS  # backward-compat alias

THINK_ORDER = ["off", "low", "med", "high"]

PL_STATES = {
    # PL1 / PL2
    "WIP", "RDY", "RDY_FOR_HUMAN", "RDY_DECIDE", "BLK", "FAIL",
    "PASS", "DONE", "WAIT", "PARTIAL", "STALE", "CANCELLED",
    # PL3 workflow / idle / supervisor states
    "ASSIGNED", "QUEUED", "REVIEW", "APPROVED", "REJECTED",
    "RETRY", "IDLE", "BUSY", "PAUSED",
}

PL_HEADER_RE = re.compile(
    r"^\s*(PL[123])\s+(" + "|".join(sorted(PL_KINDS)) + r")\b([^\n]*)")

_DIRECTIVE_KINDS = "|".join(sorted(PL_KINDS))
DIRECTIVE_BLOCK = re.compile(
    r"@@peer\s+(" + _DIRECTIVE_KINDS + r")(?:\s+to=([^\s]+))?\s*\n(.*?)\n@@end",
    re.DOTALL)
DIRECTIVE_LINE = re.compile(
    r"^@@peer\s+(" + _DIRECTIVE_KINDS + r")(?:\s+to=([^\s:]+))?\s*:\s*(.+)$",
    re.MULTILINE)


def split_endpoint(addr: str) -> tuple[str, str | None, int | None]:
    """Parse peer endpoint into (name, node_key, group_id).

    Supports:
      - "muse"              -> ("muse", None, None)
      - "Muse-fnhid@2"      -> ("Muse-fnhid", None, 2)
      - "gemini@analyst"    -> ("gemini", "analyst", None)
      - "*@designer"        -> ("*", "designer", None)
      - "*@supervisor"      -> ("*", "supervisor", None)
    Numeric suffixes are always group_id; non-numeric suffixes matching
    NODE_KEY_RE are workflow node keys.
    """
    raw = str(addr or "").strip()
    if "@" not in raw:
        return raw, None, None
    name, suffix = raw.split("@", 1)
    if suffix.isdigit():
        return name, None, int(suffix)
    return name, (suffix or None), None


def apply_think_routing(body, think=None, think_floor=None,
                        think_ceiling=None, think_budget=None):
    """Insert explicit think routing directives near the top of a message."""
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
    lines = [ln for ln in lines
             if not re.match(r"\s*think(_floor|_ceiling|_budget)?\s*[:=]", ln)]
    if lines and re.match(r"\s*PL[123]\s+\w+\b", lines[0]):
        return "\n".join([lines[0], *fields, *lines[1:]])
    return "\n".join([*fields, *lines])


def parse_pl(body, peers=None):
    """Parse and lint PL1 / PL2 / PL3 messages.

    Returns (warnings, parsed_dict). Never rejects on lint warnings;
    callers decide whether to attach meta.pl_warnings and feedback.
    """
    warnings = []
    lines = [ln.rstrip() for ln in (body or "").strip().splitlines() if ln.strip()]
    parsed = {"version": None, "header": {}, "fields": {}, "json": None}
    if not lines:
        return ["빈 메시지"], parsed
    head = lines[0].split()
    if len(head) < 3 or head[0] not in ("PL1", "PL2", "PL3"):
        warnings.append("헤더는 'PL3/PL2 <kind> <from>><to> [re=<id>] [prio=0..3]'"
                        " 형식이어야 함 (PL1/PL2 수신 허용)")
        return warnings, parsed
    ver = int(head[0][2:])
    parsed["version"] = ver
    if ver == 1:
        warnings.append("PL1 금지: PL2/PL3로 보낼 것 "
                        "(PL2 <kind> <from>><to> re=<원본id>)")
    kind, route = head[1], head[2]
    if kind not in PL_KINDS:
        warnings.append(f"kind 오류: {kind}")
    if ">" not in route:
        warnings.append(f"경로 오류: {route}")
        frm = to = None
        frm_node = to_node = None
        frm_gid = to_gid = None
    else:
        raw_frm, raw_to = route.split(">", 1)
        frm, frm_node, frm_gid = split_endpoint(raw_frm)
        to, to_node, to_gid = split_endpoint(raw_to)
        known = peers if peers is not None else DEFAULT_PEERS
        canon = {str(p).lower(): p for p in known}
        if frm != "*":
            frm = canon.get(frm.lower(), frm)
        if to != "*":
            to = canon.get(to.lower(), to)
        for label, peer, node in (("from", frm, frm_node), ("to", to, to_node)):
            if peer == "*":
                if ver < 3 or not node:
                    warnings.append(f"와일드카드 '*' 주소는 PL3 @<node>와 함께 사용해야 함: {label}")
            elif peer not in known and not (
                    peers is None and PEER_NAME_RE.fullmatch(
                        (peer or "").lower())):
                warnings.append(f"피어 오류: {peer}")
            if node is not None and not NODE_KEY_RE.fullmatch(node):
                warnings.append(f"노드 키 오류: {node}")
    hdr = {"kind": kind, "from": frm, "to": to}
    if frm_node:
        hdr["from_node"] = frm_node
    if to_node:
        hdr["to_node"] = to_node
    if frm_gid is not None:
        hdr["from_group"] = frm_gid
    if to_gid is not None:
        hdr["to_group"] = to_gid
    parsed["header"] = hdr

    for kv in head[3:]:
        if "=" in kv:
            k, v = kv.split("=", 1)
            hdr[k] = v
        else:
            warnings.append(f"헤더 항목은 key=value 형식: {kv}")

    if "re" in hdr:
        try:
            hdr["re"] = int(hdr["re"])
        except ValueError:
            warnings.append(f"re는 메시지 id 정수: {hdr['re']}")
    if "wf" in hdr:
        try:
            hdr["wf"] = int(hdr["wf"])
        except ValueError:
            warnings.append(f"wf는 워크플로우 실행 id 정수: {hdr['wf']}")
    if "prio" in hdr:
        try:
            hdr["prio"] = int(hdr["prio"])
            if not 0 <= hdr["prio"] <= 3:
                warnings.append(f"prio 범위 0..3: {hdr['prio']}")
            elif hdr["prio"] == 0 and frm != "muse":
                warnings.append("prio=0(긴급)은 muse만 사용 가능, 1로 강등됨")
        except ValueError:
            warnings.append(f"prio는 정수 0..3: {hdr['prio']}")
    if ver >= 2 and kind in ("ack", "progress", "result", "cancel",
                             "handoff", "verdict") and "re" not in hdr:
        if not (ver >= 3 and kind == "verdict" and "wf" in hdr):
            warnings.append(f"PL{ver} {kind}는 re=<원본 메시지 id> 필수")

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
        field_clean = field.strip()
        # PL3 multi-colon fix: only split whitespace-separated tokens into
        # separate fields when EVERY token's prefix before ':' is a known
        # standard PL field (prevents "next: muse:DECIDE" or "ev: 12:30 ok"
        # false positives while keeping "ci:PASS blk:0 nb:2" working).
        parts = ln.split()
        multi_ok = (
            len(parts) > 1
            and all(":" in pt and pt.split(":", 1)[0] in PL_FIELDS for pt in parts)
        )
        if multi_ok:
            for pt in parts:
                f, v = pt.split(":", 1)
                if f not in PL_FIELDS:
                    warnings.append(f"표준 필드 아님: {f}")
                parsed["fields"][f] = v.strip()
        else:
            if field_clean not in PL_FIELDS:
                warnings.append(f"표준 필드 아님: {field_clean}")
            parsed["fields"][field_clean] = value.strip()
        if field_clean == "DEC" and i != len(fact_lines) - 1:
            warnings.append("DEC 줄은 맨 아래에 둘 것")

    state = parsed["fields"].get("state")
    if state and state not in PL_STATES:
        warnings.append(f"상태 코드 아님: {state}")
    return warnings, parsed


def format_pl3(kind: str, frm: str, to: str, fields: dict | None = None,
               json_payload: dict | None = None, wf: int | None = None,
               edge: str | None = None, re_id: int | None = None,
               prio: int = 2, version: int = 3) -> str:
    """Format a structured PL3 (or PL2) message deterministically."""
    hdr = [f"PL{version}", kind, f"{frm}>{to}"]
    if wf is not None and version >= 3:
        hdr.append(f"wf={int(wf)}")
    if edge and version >= 3:
        hdr.append(f"edge={edge}")
    if re_id is not None:
        hdr.append(f"re={int(re_id)}")
    if prio is not None and int(prio) != 2:
        hdr.append(f"prio={int(prio)}")
    lines = [" ".join(hdr)]
    dec_val = None
    for k, v in (fields or {}).items():
        if v is None or v == "":
            continue
        if k == "DEC":
            dec_val = v
            continue
        lines.append(f"{k}:{v}")
    if dec_val is not None:
        lines.append(f"DEC:{dec_val}")
    if json_payload is not None:
        lines.append("@@json " + json.dumps(json_payload, ensure_ascii=False, separators=(",", ":")))
    return "\n".join(lines)


def lint_pl(body, peers=None):
    """PL1/PL2/PL3 format check. Returns (warnings, parsed)."""
    return parse_pl(body, peers=peers)


def lint_pl1(body, peers=None):
    """Backward-compatible alias."""
    return parse_pl(body, peers=peers)


def parse_directives(text):
    """Extract @@peer directives from ACP replies and strip them from body."""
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
