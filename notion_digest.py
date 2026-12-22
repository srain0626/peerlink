#!/usr/bin/env python3
"""peerlink 메시지를 사람이 읽을 수 있는 다이제스트로 정리한다.

출력: 마크다운. Notion 페이지 본문으로 그대로 넣을 수 있다.
사용법: notion_digest.py [--limit 200] [--since-id N]
"""
import argparse
import json
import re
import subprocess
import sys
from collections import defaultdict
from datetime import datetime, timezone, timedelta
from pathlib import Path

BASE = Path(__file__).resolve().parent
KST = timezone(timedelta(hours=9))
KIND_LABEL = {"say": "공지", "ask": "질문", "task": "작업 지시",
              "result": "결과", "ack": "확인", "event": "이벤트"}


def fetch(limit):
    out = subprocess.run(
        [sys.executable, str(BASE / "peerlink.py"), "log", "--limit", str(limit)],
        capture_output=True, text=True, check=True).stdout
    return out


def parse(text):
    msgs, cur = [], None
    header = re.compile(
        r"^#(\d+) \[([^\]]+)\] (\S+?)->(\S+?) (\S+)(?:\s|$)")
    for line in text.splitlines():
        match = header.match(line)
        if match:
            mid, ts, sender, recipient, kind = match.groups()
            cur = {"id": int(mid), "ts": ts, "sender": sender,
                   "recipient": recipient, "kind": kind, "body": []}
            msgs.append(cur)
        elif cur is not None and line.strip():
            cur["body"].append(line)
    return msgs


def humanize(body_lines):
    """PL1 본문을 읽기 쉬운 문장으로 푼다."""
    out = []
    for line in body_lines:
        if line.startswith(("PL1 ", "PL2 ")):
            continue
        key, sep, val = line.partition(":")
        if sep and key.replace("_", "").isalnum() and len(key) <= 12:
            label = {"ref": "대상", "head": "커밋", "ci": "CI", "blk": "차단",
                     "nb": "비차단", "ver": "검증", "state": "상태",
                     "act": "행동", "q": "질문", "ans": "답변", "ev": "증거",
                     "note": "내용", "DEC": "결정 필요", "cause": "원인",
                     "scope": "범위", "due": "기한", "think": "생각 정도"}.get(key, key)
            out.append(f"- **{label}**: {val.strip()}")
        else:
            out.append(line)
    return "\n".join(out)


def digest(msgs):
    by_day = defaultdict(list)
    for m in msgs:
        try:
            day = datetime.fromisoformat(m["ts"]).astimezone(KST).strftime("%Y-%m-%d")
        except ValueError:
            day = "날짜 미상"
        by_day[day].append(m)
    lines = []
    for day in sorted(by_day):
        lines.append(f"## {day}")
        for m in by_day[day]:
            try:
                when = datetime.fromisoformat(m["ts"]).astimezone(KST).strftime("%H:%M")
            except ValueError:
                when = ""
            lines.append(f"### {when} {m['sender']} → {m['recipient']} "
                         f"({KIND_LABEL.get(m['kind'], m['kind'])})")
            lines.append(humanize(m["body"]))
            lines.append("")
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=200)
    ap.add_argument("--since-id", type=int, default=0)
    args = ap.parse_args()
    msgs = [m for m in parse(fetch(args.limit)) if m["id"] > args.since_id]
    print(digest(msgs))


if __name__ == "__main__":
    main()
