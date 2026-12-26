"""Core App orchestrator: message routing, hierarchy + workflow edge guards,
PL2<->PL3 bridge, batched /health snapshot, A2A adapter, drain control."""
from __future__ import annotations

import hashlib as _h
import json
import os
import secrets
import threading
import time
from datetime import datetime, timezone

from . import AGENT_KINDS, DEFAULT_PEERS, PEER_NAME_RE, VERSION, bare_peer, log, now_iso
from .mcp_oauth import OAuthStore
from .platform import Platform
from .protocol import KINDS, PL_KINDS, parse_pl, split_endpoint
from .workflow import WorkflowEngine


class App:
    def __init__(self, bus, bridge, tokens, port, public_url=None, slot=None):
        self.bus, self.bridge, self.tokens, self.port = bus, bridge, tokens, port
        self.public_url = (public_url or f"http://127.0.0.1:{port}").rstrip("/")
        self.oauth = OAuthStore(bus)
        self.sse_sessions = {}
        self.qwen_bridge = None
        self.platform = Platform(bus, tokens)
        self.workflow = WorkflowEngine(self)
        self.address_migration = self.platform.normalize_addresses()
        self.slot = slot or os.environ.get("PEERLINK_SLOT") or None
        self._draining = False
        self._drain_lock = threading.Lock()
        self._streams = set()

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
        if not (timeout == timeout and timeout > 0):
            timeout = 0.0
        deadline = time.time() + timeout
        while True:
            remaining = self.stream_count()
            if remaining == 0 or time.time() >= deadline:
                return remaining
            time.sleep(0.05)

    def register_sse(self, sid, wfile, lock):
        with self._drain_lock:
            if self._draining:
                return False
            self.sse_sessions[sid] = (wfile, lock)
            return True

    def unregister_sse(self, sid):
        with self._drain_lock:
            self.sse_sessions.pop(sid, None)

    def try_begin_stream(self):
        with self._drain_lock:
            if self._draining:
                return None
            token = object()
            self._streams.add(token)
            return token

    def end_stream(self, token):
        with self._drain_lock:
            self._streams.discard(token)

    # ------------------------------------------------------ peer registry
    def peers(self, conn=None):
        names = list(DEFAULT_PEERS)
        sql = "SELECT name FROM peers WHERE enabled=1 ORDER BY created, name"
        if conn is not None:
            rows = conn.execute(sql).fetchall()
        else:
            with self.bus._conn() as c:
                rows = c.execute(sql).fetchall()
        for r in rows:
            if r["name"] not in names:
                names.append(r["name"])
        return tuple(names)

    def all_agent_names(self):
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
        h = _h.sha256(token.encode()).hexdigest()
        with self.bus._conn() as c:
            r = c.execute("SELECT name FROM peers WHERE token_hash=? AND enabled=1",
                          (h,)).fetchone()
        return r["name"] if r else None

    def add_agent(self, name, kind="http"):
        if not PEER_NAME_RE.fullmatch(name or ""):
            raise ValueError("이름은 소문자·숫자·하이픈 2~32자, 소문자로 시작")
        if kind not in AGENT_KINDS:
            raise ValueError(f"kind는 {'|'.join(AGENT_KINDS)} 중 하나")
        if name in self.peers() or self.platform.agent_by_name(1, name):
            raise ValueError(f"이미 있는 피어 이름: {name}")
        token = secrets.token_urlsafe(32)
        th = _h.sha256(token.encode()).hexdigest()
        with self.bus.lock, self.bus._conn() as c:
            try:
                c.execute("INSERT INTO peers(name,kind,token_hash,enabled,created)"
                          " VALUES(?,?,?,1,?)", (name, kind, th, now_iso()))
                c.execute("INSERT INTO agents(group_id,name,kind,token_hash,created,enabled)"
                          " VALUES(1,?,?,?, ?,1)", (name, kind, th, now_iso()))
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

    def _lead_of(self, group_id, agents_cache=None):
        group = self.platform.group(group_id)
        if not group or group["topology"] != "lead" or not group["lead_agent_id"]:
            return None
        items = agents_cache if agents_cache is not None else self.platform.agents(group_id)
        return next((a["name"] for a in items
                     if a["group_id"] == group_id and a["id"] == group["lead_agent_id"]), None)

    def _log_violation(self, kind, sender, recipient, detail):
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
        if not warnings or sender in ("system",) or sender.startswith("human:"):
            return
        now = time.time()
        last = float(self.bus.kv_get(f"pl_feedback_{sender}", "0") or 0)
        count = int(self.bus.kv_get(f"pl_violations_{sender}", "0") or 0) + len(warnings)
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
        """Post message with PL1/PL2/PL3 parsing, hierarchy + workflow edge
        guards, transparent PL2<->PL3 bridging, and idle scheduler hooks."""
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
        if prio == 0 and sender != "muse" and not sender.startswith("human:"):
            prio = 1
            if not any("prio=0" in w for w in warnings):
                warnings.append("prio=0(긴급)은 muse만 사용 가능, 1로 강등됨")

        group_id, link_id = sender_group or 1, None
        orig = self.bus.get(reply_to) if reply_to else None
        wf_run_id = hdr.get("wf") or (orig.get("workflow_run_id") if orig else None)
        sender_node = hdr.get("from_node") or (orig.get("recipient_node") if orig else None)
        edge_key = hdr.get("edge")

        # Parse recipient endpoint: name, name@group_id, name@node_key, or *@node_key
        raw_name, recip_node, explicit_gid = split_endpoint(recipient)
        target_name = raw_name
        target_group = explicit_gid if explicit_gid is not None else group_id
        recipient_node = recip_node or hdr.get("to_node") or (orig.get("sender_node") if orig else None)

        # Resolve wildcard PL3 addressing (*@node / *@supervisor)
        if target_name == "*" and recipient_node:
            if not wf_run_id:
                raise ValueError("와일드카드 '*@node' 주소에는 wf=<run_id>가 필요해")
            run = self.workflow.get_run(int(wf_run_id), include_details=False)
            if not run:
                raise ValueError(f"없는 워크플로우 실행: wf={wf_run_id}")
            wf = self.workflow.get_workflow(run["workflow_id"])
            if recipient_node == "supervisor":
                sup, _ = self.workflow.resolve_supervisor_target(wf, failing_agent=sender)
                if not sup:
                    raise PermissionError("현재 가용한 관리 에이전트가 없어 사람 개입이 필요함")
                target_name = sup
            else:
                node = next((n for n in wf["nodes"] if n["node_key"] == recipient_node), None)
                if not node or not node["agent_pool"]:
                    raise ValueError(f"노드 '{recipient_node}'에 할당된 에이전트가 없어")
                chosen = self.workflow.find_idle_agent(run["group_id"], node["agent_pool"])
                target_name = chosen or node["agent_pool"][0]
            target_group = run["group_id"]

        if target_group == 1 and group_id == 1 \
                and target_name.lower() not in self.platform.canonical_names() \
                and target_name not in ("system",) \
                and not target_name.startswith("human:"):
            raise ValueError(f"bad recipient {recipient}")

        # Canonicalize registered casing
        for a in self.platform.agents(target_group):
            if a["name"].lower() == target_name.lower():
                target_name = a["name"]
                break
        stored_recipient = (f"{target_name}@{target_group}"
                            if target_group != group_id else target_name)

        group_obj = self.platform.group(group_id)
        if target_group != group_id:
            link = self.platform.open_link(group_id, target_group)
            if not link:
                raise PermissionError(
                    f"그룹 {group_id}와 {target_group} 사이에 열린 링크가 없음")
            link_id = link["id"]
            s_lead, t_lead = self._lead_of(group_id), self._lead_of(target_group)
            if (s_lead and sender != s_lead) and (t_lead and target_name != t_lead):
                self._log_violation("hierarchy-cross-group", sender, stored_recipient,
                                    f"lead 경유 필요 (자기 대표 {s_lead}, 상대 대표 {t_lead})")
                raise PermissionError(
                    f"lead 구조에서는 대표를 경유해야 함 "
                    f"(자기 대표 {s_lead} 또는 상대 대표 {t_lead}에게만 전송 가능)")
        elif group_obj and group_obj["topology"] == "workflow" and wf_run_id and not orig:
            # Workflow edge communication guard (bypassed for replies, humans,
            # system messages, support zone nodes, and @supervisor).
            if (sender not in ("system",) and not sender.startswith("human:")
                    and sender_node and recipient_node):
                ok_edge, detail = self.workflow.can_nodes_communicate(
                    group_id, int(wf_run_id), sender_node, recipient_node)
                if not ok_edge:
                    self._log_violation("workflow-edge", sender, stored_recipient, detail)
                    raise PermissionError(detail)
                if detail and not edge_key:
                    edge_key = detail
        else:
            lead = self._lead_of(group_id)
            if lead and sender != lead and target_name != lead and not sender.startswith("human:"):
                system_reply = False
                if orig and orig["sender"] == "system" \
                        and target_name == "system" \
                        and bare_peer(orig["recipient"]) == sender:
                    try:
                        ometa = json.loads(orig["meta"] or "{}")
                    except (TypeError, json.JSONDecodeError):
                        ometa = {}
                    system_reply = bool(ometa.get("escalation") or ometa.get("pl_feedback"))
                allowed = bool(
                    orig and (
                        (eff in ("result", "ack", "progress", "limit",
                                 "cap", "handoff", "cancel", "verdict", "artifact")
                         and lead in (orig["sender"], bare_peer(orig["recipient"])))
                        or (eff in ("ack", "progress") and system_reply)))
                if not allowed:
                    self._log_violation("hierarchy", sender, stored_recipient,
                                        f"lead({lead}) 우회 시도 kind={eff}")
                    raise PermissionError(f"lead 구조에서는 대표({lead})를 경유해야 함")

        status = "queued" if (stored_recipient == "pickle" and self.bridge) else "open"
        # Fix sender/recipient casing in PL header line (preserving @node suffixes)
        if pl["version"] and hdr.get("from") and hdr.get("to"):
            lines = body.split("\n", 1)
            head = lines[0].split()
            if len(head) >= 3 and ">" in head[2]:
                f_disp = f"{sender}@{sender_node}" if (pl["version"] >= 3 and hdr.get("from_node")) else sender
                t_disp = f"{target_name}@{recipient_node}" if (pl["version"] >= 3 and hdr.get("to_node")) else target_name
                head[2] = f"{f_disp}>{t_disp}"
                body = " ".join(head) + ("\n" + lines[1] if len(lines) > 1 else "")

        meta = {}
        if pl["version"]:
            meta["pl"] = {"version": pl["version"], "fields": pl["fields"]}
            if pl["json"] is not None:
                meta["pl"]["json"] = pl["json"]
            if warnings:
                meta["pl_warnings"] = warnings
        mid = self.bus.post(
            sender, stored_recipient, eff, body,
            reply_to=reply_to, status=status, meta=meta,
            group_id=group_id, link_id=link_id,
            re=reply_to, prio=prio,
            protocol=f"PL{pl['version']}" if pl["version"] else None,
            workflow_run_id=int(wf_run_id) if wf_run_id else None,
            sender_node=sender_node,
            recipient_node=recipient_node,
            edge_key=edge_key)

        if warnings and pl["version"]:
            self._pl_feedback(sender, mid, warnings)

        # Task lifecycle transitions
        released_agent = False
        if eff in ("task", "ask", "stage", "consult"):
            self.bus.create_task(
                mid, sender, target_name, eff, prio=prio, group_id=group_id,
                workflow_run_id=int(wf_run_id) if wf_run_id else None,
                node_key=recipient_node)
        elif eff in ("limit", "cap"):
            self.bus.kv_set(f"{eff}_{sender}", json.dumps(
                {"fields": pl["fields"], "json": pl["json"],
                 "message_id": mid, "ts": now_iso()}, ensure_ascii=False))
            if reply_to:
                try:
                    self.bus.heartbeat_task(sender, reply_to)
                except (KeyError, PermissionError, ValueError):
                    pass
            # If agent reports exhausted quota during a workflow run, escalate
            if eff == "limit" and wf_run_id and str(pl["fields"].get("limit", "")).lower() in ("exhausted", "0", "out"):
                run = self.workflow.get_run(int(wf_run_id), include_details=False)
                if run:
                    wf = self.workflow.get_workflow(run["workflow_id"])
                    if wf:
                        self.workflow.escalate_to_supervisor(
                            wf, int(wf_run_id), trigger="limit_exhausted",
                            summary=f"{sender} 한도 소진 보고 ({pl['fields'].get('reset', '?')})",
                            failing_agent=sender, node_key=sender_node)
        elif orig:
            task_ref = reply_to
            if eff in ("ack", "progress") and orig["sender"] == "system" and orig["reply_to"]:
                t = self.bus.task_for_message(orig["reply_to"])
                if t and t["assignee"].lower() == sender.lower():
                    task_ref = orig["reply_to"]
            if eff == "ack":
                self.bus.ack_task(task_ref, sender)
            elif eff == "progress":
                try:
                    self.bus.heartbeat_task(sender, task_ref)
                except (KeyError, PermissionError, ValueError):
                    pass
            elif eff == "cancel":
                try:
                    self.bus.cancel_task(reply_to, sender)
                    released_agent = True
                except (KeyError, PermissionError, ValueError):
                    pass
            elif eff == "handoff":
                try:
                    self.bus.handoff_task(reply_to, sender, target_name, prio=prio)
                    released_agent = True
                except (KeyError, PermissionError, ValueError):
                    pass
            elif eff == "result" and pl["fields"].get("state") == "PARTIAL":
                try:
                    self.bus.heartbeat_task(sender, reply_to)
                except (KeyError, PermissionError, ValueError):
                    pass
            elif eff in ("result", "verdict", "artifact", "escalate") or (
                    eff == "say" and orig["kind"] == "ask"):
                # Release the agent to IDLE *before* workflow schedules next edge
                # so the same agent can seamlessly execute downstream nodes!
                self.bus.complete_task(reply_to, sender, mid)
                if orig["status"] in ("open", "queued", "sent"):
                    self.bus.set_status(reply_to, "answered")
                released_agent = True
                if orig.get("workflow_run_id"):
                    self.workflow.on_agent_reply(
                        sender, orig, mid, eff, body, pl["fields"], pl.get("json"))
            elif eff == "say" and orig["kind"] == "task":
                try:
                    self.bus.heartbeat_task(sender, reply_to)
                except (KeyError, PermissionError, ValueError):
                    pass

        # Handle direct workflow governance messages (@supervisor)
        if eff == "govern" and isinstance(pl.get("json"), dict):
            gov = pl["json"].get("govern") or pl["json"]
            wid = gov.get("workflow_id")
            if not wid and wf_run_id:
                r_obj = self.workflow.get_run(int(wf_run_id), include_details=False)
                wid = r_obj["workflow_id"] if r_obj else None
            if wid and gov.get("op"):
                self.workflow.govern(
                    int(wid), gov["op"], gov, actor=sender,
                    actor_type="human" if sender.startswith("human:") else "supervisor",
                    run_id=int(wf_run_id) if wf_run_id else None,
                    reason=gov.get("reason") or pl["fields"].get("note") or "")

        if released_agent:
            self.workflow.drain_ready_queue()

        if self.bridge:
            self.bridge.wake.set()
        return mid

    def post_to_pickle(self, sender, kind, body, reply_to=None):
        return self.post_message(sender, "pickle", kind, body, reply_to)

    def touch_presence(self, peer):
        self.bus.kv_set(f"last_seen_{peer}", now_iso())

    def escalate_stale_tasks(self):
        now = time.time()
        with self.bus._conn() as c:
            rows = [dict(r) for r in c.execute(
                "SELECT * FROM tasks WHERE state IN ('assigned','working')"
                " AND created_at > ?", (now - 86400,))]
        nudged = 0
        stale_wf_tasks = []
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
            if t.get("workflow_run_id"):
                stale_wf_tasks.append(t)
        if stale_wf_tasks:
            self.workflow.check_stale_escalations(stale_wf_tasks)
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

    # ------------------------------------------------------ batched /health
    def health(self):
        """Batched /health snapshot using 1 SQLite connection & zero N+1."""
        now_dt = datetime.now(timezone.utc)

        with self.bus._conn() as c:
            peers = self.peers(conn=c)
            agents = self.platform.all_agents(conn=c)
            kv = self.bus.kv_all(conn=c)
            unread_map = self.bus.all_unread_stats(conn=c)
            queued_pickle = self.bus.pending_for_pickle(conn=c)
            agent_names = [a["name"] for a in agents]
            stat_names = list(peers) + [n for n in agent_names if n not in peers]
            tasks = self.bus.task_stats(stat_names, conn=c)

        def unread(peer):
            return unread_map.get(bare_peer(peer).lower(), {"count": 0, "latest_id": 0})

        def kv_json(key):
            raw = kv.get(key)
            if not raw:
                return None
            try:
                return json.loads(raw)
            except (TypeError, json.JSONDecodeError):
                return None

        def is_online(name, window=600):
            seen = kv.get(f"last_seen_{name}")
            if not seen:
                return False
            try:
                return (now_dt - datetime.fromisoformat(seen)).total_seconds() < window
            except ValueError:
                return False

        def is_working(peer):
            return any(t["state"] == "working" and not t["stale"]
                       for t in tasks[peer]["tasks"])

        pickle_seen = kv.get("last_seen_pickle")
        out = {
            "ok": True,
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
            "pickle_online": bool(self.bridge and self.bridge.online) or is_online("pickle"),
            "pickle_busy": bool(self.bridge and self.bridge.busy) or is_working("pickle"),
            "pickle_error": self.bridge.last_error if self.bridge else None,
            "pickle_last_seen": pickle_seen,
            "muse_last_seen": kv.get("last_seen_muse"),
            "gemini_last_seen": kv.get("last_seen_gemini"),
            "qwen_last_seen": kv.get("last_seen_qwen"),
            "qwen_busy": bool(getattr(self, "qwen_bridge", None)
                              and self.qwen_bridge.busy) or is_working("qwen"),
            "gemini_busy": is_working("gemini"),
            "muse_busy": is_working("muse"),
            "qwen_error": (self.qwen_bridge.last_error
                           if getattr(self, "qwen_bridge", None) else None),
            "unread_for_muse": unread("muse"),
            "unread_for_pickle": unread("pickle"),
            "unread_for_gemini": unread("gemini"),
            "unread_for_qwen": unread("qwen"),
            "queued_for_pickle": len(queued_pickle),
            "protocol": {
                "version": 3,
                "accepts": ["PL1", "PL2", "PL3"],
                "kinds": sorted(PL_KINDS),
                "prio_default": 2,
                "prio0": "muse only",
                "strict": "warn+feedback (meta.pl_warnings, system 피드백)",
            },
            "violations_recent": kv_json("violations_recent") or [],
            "address_migration": getattr(self, "address_migration", None),
            "pl_violations": {peer: int(kv.get(f"pl_violations_{peer}", "0") or 0)
                              for peer in stat_names},
            "limits": {peer: kv_json(f"limit_{peer}") for peer in stat_names},
            "caps": {peer: kv_json(f"cap_{peer}") for peer in stat_names},
        }
        out["agents"] = [{
            "name": a["name"], "group_id": a["group_id"],
            "group_name": a["group_name"], "kind": a["kind"],
            "topology": a["topology"],
            "enabled": bool(a.get("enabled", 1)),
            "lead": a["lead_agent_id"] == a["id"],
            "online": is_online(a["name"]),
            "last_seen": kv.get(f"last_seen_{a['name']}"),
            "unread": unread(a["name"]),
            "tasks": tasks[a["name"]],
            "pl_violations": out["pl_violations"].get(a["name"], 0),
            "limit": out["limits"].get(a["name"]),
            "cap": out["caps"].get(a["name"]),
        } for a in agents]

        groups_map = {}
        for a in agents:
            gid = a["group_id"]
            if gid not in groups_map:
                groups_map[gid] = {
                    "id": gid, "name": a["group_name"],
                    "topology": a["topology"],
                    "lead": next((x["name"] for x in agents
                                  if x["group_id"] == gid and x["id"] == a["lead_agent_id"]), None),
                    "agents": [],
                }
            groups_map[gid]["agents"].append(a["name"])
        out["groups"] = list(groups_map.values())

        for peer in stat_names:
            if f"{peer}_limit" not in out:
                out[f"{peer}_limit"] = out["limits"][peer]
            if f"{peer}_cap" not in out:
                out[f"{peer}_cap"] = out["caps"][peer]
            if f"unread_for_{peer}" not in out:
                out[f"unread_for_{peer}"] = unread(peer)
            if f"{peer}_last_seen" not in out:
                out[f"{peer}_last_seen"] = kv.get(f"last_seen_{peer}")
            if f"{peer}_busy" not in out:
                out[f"{peer}_busy"] = is_working(peer)
            if f"{peer}_online" not in out:
                out[f"{peer}_online"] = is_online(peer)
        return out

    # ------------------------------------------------------------ A2A adapter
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
            "version": VERSION,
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
            "status": {"state": state, "timestamp": now_iso()},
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
                    self.workflow.drain_ready_queue()
                except (KeyError, PermissionError):
                    self.bus.set_status(msg["id"], "cancelled")
                return ok(self._a2a_task(self.bus.get(msg["id"])))
            return err(-32002, "task not cancelable")
        return err(-32601, f"method not found: {method}")
