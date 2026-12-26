"""Node-based Workflow Engine with Idle Agent Duplicate Allocation,
Directed Edge Artifact Routing, and @supervisor Control Plane."""
from __future__ import annotations

import hashlib
import json
import re
import threading
import time

from . import DEFAULT_PEERS, NODE_KEY_RE, bare_peer, log, now_iso
from .protocol import format_pl3

VALID_ZONES = ("entry", "main", "support")
VALID_POLICIES = ("autonomous", "guarded", "advisory")
DEFAULT_TRIGGERS = ["error", "loop_limit", "stale", "review_gate"]
STRUCTURAL_OPS = {"patch_node", "add_node", "remove_node", "add_edge", "patch_edge", "remove_edge"}
ALL_GOV_OPS = {
    "approve_gate", "return_to_node",
    "pause_run", "resume_run", "cancel_run", "rewind_node",
    "force_route", "reset_loop", "reassign_agent",
    "patch_artifact",
    "patch_node", "add_node", "remove_node", "add_edge", "patch_edge", "remove_edge",
}


def _sha8(text: str) -> str:
    return hashlib.sha256((text or "").encode("utf-8", "replace")).hexdigest()[:16]


def _jload(val, default):
    if val is None:
        return default
    if isinstance(val, (dict, list)):
        return val
    try:
        return json.loads(val)
    except (TypeError, json.JSONDecodeError):
        return default


def _eval_condition(expr: str, verdict: str | None) -> bool:
    e = (expr or "always").strip()
    if not e or e == "always":
        return True
    v = (verdict or "").strip().upper()
    m = re.fullmatch(r"verdict\s*==\s*([A-Za-z0-9_:-]+)", e, re.I)
    if m:
        return v == m.group(1).upper()
    m = re.fullmatch(r"verdict\s*!=\s*([A-Za-z0-9_:-]+)", e, re.I)
    if m:
        return v != m.group(1).upper()
    m = re.fullmatch(r"verdict\s+in\s+\(([^)]+)\)", e, re.I)
    if m:
        choices = {x.strip().strip("'\"").upper() for x in m.group(1).split(",")}
        return v in choices
    return False


def research_team_preset(available_agents: list[str] | None = None) -> dict:
    """Built-in template reproducing the user's attached research team diagram."""
    pool = [a for a in (available_agents or []) if a]
    def pick(idx, count=1):
        if not pool:
            return []
        if count == 1:
            return [pool[idx % len(pool)]]
        out = []
        for i in range(count):
            cand = pool[(idx + i) % len(pool)]
            if cand not in out:
                out.append(cand)
        return out

    nodes = [
        {"node_key": "human", "title": "사람", "zone": "entry",
         "role_prompt": "방향과 목표 상태를 설정하고 최종 의사결정을 내린다.",
         "agent_pool": [], "required_slots": 1, "pos_x": 80, "pos_y": 24},
        {"node_key": "lab", "title": "Lab", "zone": "main",
         "role_prompt": "사용자와 논의하고 전체 연구 범위·우선순위를 총괄한다.",
         "agent_pool": pick(0), "required_slots": 1, "pos_x": 40, "pos_y": 180},
        {"node_key": "designer", "title": "Designer", "zone": "main",
         "role_prompt": "실험 설계를 수립하고 Analyst 대조 결과를 검토해 재시도(RETRY) 또는 논문 작성(PASS)을 판정한다.",
         "agent_pool": pick(1), "required_slots": 1, "pos_x": 270, "pos_y": 180},
        {"node_key": "engineer", "title": "Engineer", "zone": "main",
         "role_prompt": "설계에 따라 Coder 코드와 Hardware 실행 결과 값을 검증해 Analyst에게 확인된 결과를 전달한다.",
         "agent_pool": pick(2), "required_slots": 1, "pos_x": 510, "pos_y": 180},
        {"node_key": "coder", "title": "Coder 2명", "zone": "main",
         "role_prompt": "명세서에 따른 코드를 작성하고 Engineer 검토 피드백을 반영한다.",
         "agent_pool": pick(3, 2) or pick(0), "required_slots": 2, "pos_x": 760, "pos_y": 180},
        {"node_key": "paper", "title": "Paper", "zone": "main",
         "role_prompt": "확정된 실험 판정과 산출물을 바탕으로 논문을 작성한다.",
         "agent_pool": pick(0), "required_slots": 1, "pos_x": 40, "pos_y": 350},
        {"node_key": "analyst", "title": "Analyst", "zone": "main",
         "role_prompt": "확인된 실험 결과를 검증·대조하고 이상치/재실험 필요 시 verdict:RETRY를 보고한다.",
         "agent_pool": pick(1), "required_slots": 1, "pos_x": 270, "pos_y": 350},
        {"node_key": "hardware", "title": "Hardware", "zone": "main",
         "role_prompt": "확인된 코드를 GPU에서 실행하고 실행 로그 및 결과 값을 반환한다.",
         "agent_pool": pick(2), "required_slots": 1, "pos_x": 760, "pos_y": 350},
        # Support Session Zone
        {"node_key": "theory", "title": "Theory", "zone": "support",
         "role_prompt": "이론과 예측을 정리해 요청 노드에 제공한다.",
         "agent_pool": pick(1), "required_slots": 1, "pos_x": 40, "pos_y": 530},
        {"node_key": "queue", "title": "Queue", "zone": "support",
         "role_prompt": "실행 상태 및 대기열을 감시하고 병목을 보고한다.",
         "agent_pool": pick(0), "required_slots": 1, "pos_x": 225, "pos_y": 530},
        {"node_key": "records", "title": "Records", "zone": "support",
         "role_prompt": "실험 기록과 장기 메모리를 정리·관리한다.",
         "agent_pool": pick(3), "required_slots": 1, "pos_x": 410, "pos_y": 530},
        {"node_key": "meeting", "title": "Meeting", "zone": "support",
         "role_prompt": "중간/최종 발표 자료를 작성한다.",
         "agent_pool": pick(0), "required_slots": 1, "pos_x": 595, "pos_y": 530},
        {"node_key": "reviewer", "title": "Reviewer", "zone": "support",
         "role_prompt": "심사자 관점에서 원고와 실험 근거를 적대적으로 검토한다.",
         "agent_pool": pick(1), "required_slots": 1, "pos_x": 780, "pos_y": 530},
    ]
    edges = [
        {"edge_key": "human_to_lab", "source_node": "human", "target_node": "lab",
         "bidirectional": 0, "label": "방향, 목표 상태", "artifact_type": "goal",
         "condition_expr": "always", "max_traversals": 10, "requires_review": 0},
        {"edge_key": "lab_designer", "source_node": "lab", "target_node": "designer",
         "bidirectional": 1, "label": "범위, 보고", "artifact_type": "scope",
         "condition_expr": "always", "max_traversals": 10, "requires_review": 0},
        {"edge_key": "designer_to_engineer", "source_node": "designer", "target_node": "engineer",
         "bidirectional": 0, "label": "설계", "artifact_type": "design",
         "condition_expr": "always", "max_traversals": 10, "requires_review": 0},
        {"edge_key": "engineer_coder", "source_node": "engineer", "target_node": "coder",
         "bidirectional": 1, "label": "코드", "artifact_type": "code",
         "condition_expr": "always", "max_traversals": 10, "requires_review": 0},
        {"edge_key": "engineer_hardware", "source_node": "engineer", "target_node": "hardware",
         "bidirectional": 1, "label": "실행, 결과 값", "artifact_type": "run_result",
         "condition_expr": "always", "max_traversals": 10, "requires_review": 0},
        {"edge_key": "engineer_to_analyst", "source_node": "engineer", "target_node": "analyst",
         "bidirectional": 0, "label": "확인된 결과", "artifact_type": "verified_result",
         "condition_expr": "always", "max_traversals": 10, "requires_review": 0},
        {"edge_key": "analyst_to_designer", "source_node": "analyst", "target_node": "designer",
         "bidirectional": 0, "label": "대조", "artifact_type": "comparison",
         "condition_expr": "verdict==RETRY", "max_traversals": 5, "requires_review": 0},
        {"edge_key": "designer_to_paper", "source_node": "designer", "target_node": "paper",
         "bidirectional": 0, "label": "판정", "artifact_type": "verdict",
         "condition_expr": "verdict==PASS", "max_traversals": 5, "requires_review": 1},
    ]
    return {
        "name": "연구·엔지니어링 에이전트 팀",
        "description": "사람 → Lab ↔ Designer → Engineer ↔ Coder(2)/Hardware → Analyst → Designer(대조/RETRY) → Paper(판정/PASS) + 지원 세션",
        "supervisor_agent": pool[0] if pool else None,
        "fallback_supervisor": pool[1] if len(pool) > 1 else None,
        "supervisor_policy": "guarded",
        "auto_triggers": DEFAULT_TRIGGERS,
        "max_loop_iters": 5,
        "nodes": nodes,
        "edges": edges,
    }


class WorkflowEngine:
    def __init__(self, app):
        self.app = app
        self.bus = app.bus
        self.platform = app.platform
        self._sched_lock = threading.Lock()
        with self.bus.lock, self.bus._conn() as c:
            c.executescript("""
            CREATE TABLE IF NOT EXISTS workflows(
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              group_id INTEGER NOT NULL,
              name TEXT NOT NULL,
              description TEXT NOT NULL DEFAULT '',
              rev INTEGER NOT NULL DEFAULT 1,
              active INTEGER NOT NULL DEFAULT 1,
              supervisor_agent TEXT,
              fallback_supervisor TEXT,
              supervisor_policy TEXT NOT NULL DEFAULT 'guarded',
              auto_triggers_json TEXT NOT NULL DEFAULT '["error","loop_limit","stale","review_gate"]',
              max_loop_iters INTEGER NOT NULL DEFAULT 5,
              created_by INTEGER,
              created TEXT NOT NULL,
              updated TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS workflow_nodes(
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              workflow_id INTEGER NOT NULL,
              node_key TEXT NOT NULL,
              title TEXT NOT NULL,
              zone TEXT NOT NULL DEFAULT 'main',
              role_prompt TEXT NOT NULL DEFAULT '',
              agent_pool_json TEXT NOT NULL DEFAULT '[]',
              required_slots INTEGER NOT NULL DEFAULT 1,
              pos_x REAL NOT NULL DEFAULT 100,
              pos_y REAL NOT NULL DEFAULT 100,
              config_json TEXT NOT NULL DEFAULT '{}',
              UNIQUE(workflow_id, node_key));
            CREATE TABLE IF NOT EXISTS workflow_edges(
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              workflow_id INTEGER NOT NULL,
              edge_key TEXT NOT NULL,
              source_node TEXT NOT NULL,
              target_node TEXT NOT NULL,
              bidirectional INTEGER NOT NULL DEFAULT 0,
              label TEXT NOT NULL DEFAULT '',
              artifact_type TEXT NOT NULL DEFAULT 'artifact',
              condition_expr TEXT NOT NULL DEFAULT 'always',
              max_traversals INTEGER NOT NULL DEFAULT 10,
              requires_review INTEGER NOT NULL DEFAULT 0,
              config_json TEXT NOT NULL DEFAULT '{}',
              UNIQUE(workflow_id, edge_key));
            CREATE TABLE IF NOT EXISTS workflow_runs(
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              workflow_id INTEGER NOT NULL,
              group_id INTEGER NOT NULL,
              title TEXT NOT NULL DEFAULT '',
              goal TEXT NOT NULL DEFAULT '',
              state TEXT NOT NULL DEFAULT 'running',
              supervisor_state TEXT NOT NULL DEFAULT 'idle',
              started_by TEXT NOT NULL DEFAULT 'human',
              started_at TEXT NOT NULL,
              updated_at TEXT NOT NULL,
              completed_at TEXT,
              context_json TEXT NOT NULL DEFAULT '{}');
            CREATE TABLE IF NOT EXISTS workflow_node_runs(
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              run_id INTEGER NOT NULL,
              node_key TEXT NOT NULL,
              slot_index INTEGER NOT NULL DEFAULT 0,
              state TEXT NOT NULL DEFAULT 'queued',
              assigned_agent TEXT,
              message_id INTEGER,
              iter_count INTEGER NOT NULL DEFAULT 1,
              last_artifact_id INTEGER,
              last_verdict TEXT,
              error_text TEXT,
              started_at TEXT NOT NULL,
              completed_at TEXT);
            CREATE TABLE IF NOT EXISTS workflow_artifacts(
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              run_id INTEGER NOT NULL,
              workflow_id INTEGER NOT NULL,
              producer_node TEXT NOT NULL,
              producer_agent TEXT NOT NULL,
              edge_key TEXT,
              title TEXT NOT NULL DEFAULT '',
              artifact_type TEXT NOT NULL DEFAULT 'artifact',
              content TEXT NOT NULL DEFAULT '',
              data_json TEXT NOT NULL DEFAULT '{}',
              version INTEGER NOT NULL DEFAULT 1,
              edited_by TEXT,
              sha256 TEXT NOT NULL DEFAULT '',
              created_at TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS workflow_ready_queue(
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              run_id INTEGER NOT NULL,
              node_key TEXT NOT NULL,
              slot_index INTEGER NOT NULL DEFAULT 0,
              prio INTEGER NOT NULL DEFAULT 2,
              inbound_edge_key TEXT,
              inbound_artifact_id INTEGER,
              inbound_message_id INTEGER,
              prompt_note TEXT NOT NULL DEFAULT '',
              candidate_agents_json TEXT NOT NULL DEFAULT '[]',
              status TEXT NOT NULL DEFAULT 'queued',
              created_at REAL NOT NULL,
              dispatched_at REAL);
            CREATE TABLE IF NOT EXISTS workflow_audit_log(
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              workflow_id INTEGER NOT NULL,
              run_id INTEGER,
              actor TEXT NOT NULL,
              actor_type TEXT NOT NULL DEFAULT 'human',
              action TEXT NOT NULL,
              status TEXT NOT NULL DEFAULT 'applied',
              reason TEXT NOT NULL DEFAULT '',
              target_type TEXT NOT NULL DEFAULT 'workflow',
              target_key TEXT,
              before_json TEXT,
              after_json TEXT,
              created_at TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS idx_wf_group ON workflows(group_id);
            CREATE INDEX IF NOT EXISTS idx_wf_runs_wf ON workflow_runs(workflow_id, id);
            CREATE INDEX IF NOT EXISTS idx_wf_nr_run ON workflow_node_runs(run_id, node_key);
            CREATE INDEX IF NOT EXISTS idx_wf_queue_status ON workflow_ready_queue(status, prio, created_at);
            """)

    # ---------------------------------------------------------- serialization
    def _wf_dict(self, r, include_graph=False, conn=None):
        if r is None:
            return None
        d = dict(r)
        d["auto_triggers"] = _jload(d.pop("auto_triggers_json", None), DEFAULT_TRIGGERS)
        if include_graph:
            def _load(c):
                nodes = []
                for n in c.execute(
                        "SELECT * FROM workflow_nodes WHERE workflow_id=? ORDER BY id",
                        (d["id"],)):
                    nd = dict(n)
                    nd["agent_pool"] = _jload(nd.pop("agent_pool_json", "[]"), [])
                    nd["config"] = _jload(nd.pop("config_json", "{}"), {})
                    nodes.append(nd)
                edges = []
                for e in c.execute(
                        "SELECT * FROM workflow_edges WHERE workflow_id=? ORDER BY id",
                        (d["id"],)):
                    ed = dict(e)
                    ed["config"] = _jload(ed.pop("config_json", "{}"), {})
                    ed["bidirectional"] = bool(ed["bidirectional"])
                    ed["requires_review"] = bool(ed["requires_review"])
                    edges.append(ed)
                return nodes, edges
            if conn is not None:
                d["nodes"], d["edges"] = _load(conn)
            else:
                with self.bus._conn() as c:
                    d["nodes"], d["edges"] = _load(c)
        return d

    def get_workflow(self, workflow_id: int, include_graph=True):
        with self.bus._conn() as c:
            r = c.execute("SELECT * FROM workflows WHERE id=?", (int(workflow_id),)).fetchone()
            return self._wf_dict(r, include_graph=include_graph, conn=c)

    def list_workflows(self, group_id: int):
        with self.bus._conn() as c:
            rows = c.execute("SELECT * FROM workflows WHERE group_id=? ORDER BY id DESC",
                             (int(group_id),)).fetchall()
            out = []
            for r in rows:
                d = self._wf_dict(r, include_graph=True, conn=c)
                d["run_count"] = c.execute(
                    "SELECT COUNT(*) AS n FROM workflow_runs WHERE workflow_id=?",
                    (d["id"],)).fetchone()["n"]
                d["active_runs"] = c.execute(
                    "SELECT COUNT(*) AS n FROM workflow_runs WHERE workflow_id=?"
                    " AND state IN ('running','paused_for_human','waiting_review')",
                    (d["id"],)).fetchone()["n"]
                out.append(d)
            return out

    def create_workflow(self, group_id: int, name: str, description="",
                        supervisor_agent=None, fallback_supervisor=None,
                        supervisor_policy="guarded", auto_triggers=None,
                        max_loop_iters=5, nodes=None, edges=None, created_by=None):
        if supervisor_policy not in VALID_POLICIES:
            raise ValueError(f"supervisor_policy must be one of {VALID_POLICIES}")
        ts = now_iso()
        triggers = list(auto_triggers) if auto_triggers is not None else list(DEFAULT_TRIGGERS)
        with self.bus.lock, self.bus._conn() as c:
            cur = c.execute(
                "INSERT INTO workflows(group_id,name,description,rev,active,"
                "supervisor_agent,fallback_supervisor,supervisor_policy,"
                "auto_triggers_json,max_loop_iters,created_by,created,updated)"
                " VALUES(?,?,?,1,1,?,?,?,?,?,?,?,?)",
                (int(group_id), (name or "새 워크플로우").strip()[:80],
                 (description or "")[:400],
                 supervisor_agent or None, fallback_supervisor or None,
                 supervisor_policy, json.dumps(triggers, ensure_ascii=False),
                 max(1, min(int(max_loop_iters or 5), 50)),
                 created_by, ts, ts))
            wid = cur.lastrowid
            if nodes:
                for n in nodes:
                    self._upsert_node_sql(c, wid, n)
            if edges:
                for e in edges:
                    self._upsert_edge_sql(c, wid, e)
            # Mark as group's active workflow if none selected yet
            c.execute(
                "UPDATE groups SET active_workflow_id=COALESCE(active_workflow_id, ?) WHERE id=?",
                (wid, int(group_id)))
        wf = self.get_workflow(wid)
        self.bus.publish_event("workflow", {"action": "created", "workflow_id": wid},
                               group_id=int(group_id))
        return wf

    def create_from_preset(self, group_id: int, preset="research_team", created_by=None):
        if preset != "research_team":
            raise ValueError(f"unknown preset: {preset}")
        agents = [a["name"] for a in self.platform.agents(group_id) if a.get("enabled", 1)]
        spec = research_team_preset(agents)
        return self.create_workflow(group_id=group_id, created_by=created_by, **spec)

    def _upsert_node_sql(self, c, wid: int, n: dict):
        key = str(n.get("node_key") or "").strip()
        if not NODE_KEY_RE.fullmatch(key):
            raise ValueError(f"잘못된 node_key: {key!r}")
        zone = n.get("zone") or "main"
        if zone not in VALID_ZONES:
            raise ValueError(f"zone 오류: {zone}")
        pool = [bare_peer(a) for a in (n.get("agent_pool") or []) if str(a).strip()]
        slots = max(1, min(int(n.get("required_slots") or 1), 16))
        c.execute(
            "INSERT INTO workflow_nodes(workflow_id,node_key,title,zone,role_prompt,"
            "agent_pool_json,required_slots,pos_x,pos_y,config_json)"
            " VALUES(?,?,?,?,?,?,?,?,?,?)"
            " ON CONFLICT(workflow_id,node_key) DO UPDATE SET"
            " title=excluded.title, zone=excluded.zone, role_prompt=excluded.role_prompt,"
            " agent_pool_json=excluded.agent_pool_json,"
            " required_slots=excluded.required_slots,"
            " pos_x=excluded.pos_x, pos_y=excluded.pos_y, config_json=excluded.config_json",
            (wid, key, (n.get("title") or key)[:64], zone,
             (n.get("role_prompt") or "")[:4000],
             json.dumps(pool, ensure_ascii=False), slots,
             float(n.get("pos_x", 100)), float(n.get("pos_y", 100)),
             json.dumps(n.get("config") or {}, ensure_ascii=False)))

    def _upsert_edge_sql(self, c, wid: int, e: dict):
        src = str(e.get("source_node") or "").strip()
        tgt = str(e.get("target_node") or "").strip()
        if not src or not tgt:
            raise ValueError("edge source_node/target_node 필수")
        if src == tgt:
            raise ValueError("자기 자신으로 향하는 엣지는 허용되지 않음")
        ekey = str(e.get("edge_key") or f"{src}_to_{tgt}").strip()
        if not NODE_KEY_RE.fullmatch(ekey):
            raise ValueError(f"잘못된 edge_key: {ekey!r}")
        c.execute(
            "INSERT INTO workflow_edges(workflow_id,edge_key,source_node,target_node,"
            "bidirectional,label,artifact_type,condition_expr,max_traversals,"
            "requires_review,config_json) VALUES(?,?,?,?,?,?,?,?,?,?,?)"
            " ON CONFLICT(workflow_id,edge_key) DO UPDATE SET"
            " source_node=excluded.source_node, target_node=excluded.target_node,"
            " bidirectional=excluded.bidirectional, label=excluded.label,"
            " artifact_type=excluded.artifact_type,"
            " condition_expr=excluded.condition_expr,"
            " max_traversals=excluded.max_traversals,"
            " requires_review=excluded.requires_review,"
            " config_json=excluded.config_json",
            (wid, ekey, src, tgt, 1 if e.get("bidirectional") else 0,
             (e.get("label") or "")[:80],
             (e.get("artifact_type") or "artifact")[:40],
             (e.get("condition_expr") or "always")[:80],
             max(1, min(int(e.get("max_traversals") or 10), 100)),
             1 if e.get("requires_review") else 0,
             json.dumps(e.get("config") or {}, ensure_ascii=False)))

    def replace_graph(self, wid: int, payload: dict, actor="human"):
        """Update workflow metadata, nodes, and edges atomically (rev+1)."""
        before = self.get_workflow(wid)
        if not before:
            raise ValueError("없는 워크플로우")
        with self.bus.lock, self.bus._conn() as c:
            sets = ["rev=rev+1", "updated=?"]
            vals = [now_iso()]
            for col in ("name", "description"):
                if col in payload and payload[col] is not None:
                    sets.append(f"{col}=?")
                    vals.append(str(payload[col])[:80 if col == "name" else 400])
            for col in ("supervisor_agent", "fallback_supervisor"):
                if col in payload:
                    sets.append(f"{col}=?")
                    vals.append(payload[col] if payload[col] != "" else None)
            if "supervisor_policy" in payload:
                if payload["supervisor_policy"] not in VALID_POLICIES:
                    raise ValueError("supervisor_policy 오류")
                sets.append("supervisor_policy=?")
                vals.append(payload["supervisor_policy"])
            if "auto_triggers" in payload:
                sets.append("auto_triggers_json=?")
                vals.append(json.dumps(list(payload["auto_triggers"] or []), ensure_ascii=False))
            if "max_loop_iters" in payload:
                sets.append("max_loop_iters=?")
                vals.append(max(1, min(int(payload["max_loop_iters"]), 50)))
            if "active" in payload:
                sets.append("active=?")
                vals.append(1 if payload["active"] else 0)
            vals.append(wid)
            c.execute(f"UPDATE workflows SET {', '.join(sets)} WHERE id=?", vals)
            if "nodes" in payload and payload["nodes"] is not None:
                c.execute("DELETE FROM workflow_nodes WHERE workflow_id=?", (wid,))
                for n in payload["nodes"]:
                    self._upsert_node_sql(c, wid, n)
            if "edges" in payload and payload["edges"] is not None:
                node_keys = {r["node_key"] for r in c.execute(
                    "SELECT node_key FROM workflow_nodes WHERE workflow_id=?", (wid,))}
                c.execute("DELETE FROM workflow_edges WHERE workflow_id=?", (wid,))
                for e in payload["edges"]:
                    if e.get("source_node") not in node_keys or e.get("target_node") not in node_keys:
                        raise ValueError(f"존재하지 않는 노드 참조: {e.get('source_node')} -> {e.get('target_node')}")
                    self._upsert_edge_sql(c, wid, e)
        after = self.get_workflow(wid)
        self._audit(wid, None, actor, "human", "update_graph", "applied",
                    payload.get("reason", "그래프 저장"), "workflow", str(wid), before, after)
        self.bus.publish_event("workflow", {"action": "updated", "workflow_id": wid, "rev": after["rev"]},
                               group_id=after["group_id"])
        return after

    def delete_workflow(self, wid: int):
        wf = self.get_workflow(wid, include_graph=False)
        if not wf:
            raise ValueError("없는 워크플로우")
        with self.bus.lock, self.bus._conn() as c:
            run_ids = [r["id"] for r in c.execute(
                "SELECT id FROM workflow_runs WHERE workflow_id=?", (wid,))]
            for rid in run_ids:
                for tbl in ("workflow_node_runs", "workflow_ready_queue",
                            "workflow_artifacts", "workflow_audit_log"):
                    c.execute(f"DELETE FROM {tbl} WHERE run_id=?", (rid,))
            c.execute("DELETE FROM workflow_runs WHERE workflow_id=?", (wid,))
            c.execute("DELETE FROM workflow_nodes WHERE workflow_id=?", (wid,))
            c.execute("DELETE FROM workflow_edges WHERE workflow_id=?", (wid,))
            c.execute("DELETE FROM workflow_audit_log WHERE workflow_id=?", (wid,))
            c.execute("DELETE FROM workflows WHERE id=?", (wid,))
            c.execute("UPDATE groups SET active_workflow_id=NULL WHERE id=? AND active_workflow_id=?",
                      (wf["group_id"], wid))
        return {"id": wid, "deleted": True}

    def _audit(self, wid, run_id, actor, actor_type, action, status, reason,
               target_type, target_key, before, after):
        with self.bus.lock, self.bus._conn() as c:
            cur = c.execute(
                "INSERT INTO workflow_audit_log(workflow_id,run_id,actor,actor_type,"
                "action,status,reason,target_type,target_key,before_json,after_json,created_at)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                (int(wid), run_id, str(actor), actor_type, action, status,
                 (reason or "")[:500], target_type, target_key,
                 json.dumps(before, ensure_ascii=False) if before is not None else None,
                 json.dumps(after, ensure_ascii=False) if after is not None else None,
                 now_iso()))
            return cur.lastrowid

    # ---------------------------------------------------------- edge guards
    def can_nodes_communicate(self, group_id: int, run_id: int,
                              src_node: str | None, tgt_node: str | None) -> tuple[bool, str]:
        """Enforce directed/bidirectional edge rules & support/supervisor access."""
        if not src_node or not tgt_node or src_node == tgt_node:
            return True, ""
        if tgt_node == "supervisor" or src_node == "supervisor":
            return True, ""
        run = self.get_run(run_id, include_details=False)
        if not run:
            return False, "워크플로우 실행 없음"
        wf = self.get_workflow(run["workflow_id"])
        if not wf:
            return False, "워크플로우 정의 없음"
        nodes = {n["node_key"]: n for n in wf["nodes"]}
        # Support sessions can consult / be consulted by any node in the workflow
        if (nodes.get(src_node, {}).get("zone") == "support"
                or nodes.get(tgt_node, {}).get("zone") == "support"):
            return True, ""
        for e in wf["edges"]:
            if e["source_node"] == src_node and e["target_node"] == tgt_node:
                return True, e["edge_key"]
            if e["bidirectional"] and e["source_node"] == tgt_node and e["target_node"] == src_node:
                return True, e["edge_key"]
        return False, f"노드 '{src_node}'에서 '{tgt_node}'로 연결된 엣지가 없음"

    def find_outbound_edges(self, wf: dict, source_node: str) -> list[dict]:
        out = []
        for e in wf["edges"]:
            if e["source_node"] == source_node:
                out.append({**e, "_next": e["target_node"]})
            elif e["bidirectional"] and e["target_node"] == source_node:
                out.append({**e, "_next": e["source_node"]})
        return out

    # ---------------------------------------------------------- idle scheduler
    def agent_is_enabled(self, group_id: int, agent_name: str, conn=None) -> bool:
        sql = "SELECT COALESCE(enabled,1) AS en FROM agents WHERE group_id=? AND LOWER(name)=LOWER(?)"
        if conn is not None:
            r = conn.execute(sql, (int(group_id), bare_peer(agent_name))).fetchone()
        else:
            with self.bus._conn() as c:
                r = c.execute(sql, (int(group_id), bare_peer(agent_name))).fetchone()
        if r is not None:
            return bool(r["en"])
        return group_id == 1 and agent_name.lower() in {p.lower() for p in DEFAULT_PEERS}

    def find_idle_agent(self, group_id: int, candidates: list[str],
                        exclude: set[str] | None = None) -> str | None:
        """Return first enabled candidate agent currently IDLE (0 open tasks)."""
        excl = {x.lower() for x in (exclude or set())}
        with self.bus._conn() as c:
            for cand in candidates:
                name = bare_peer(cand)
                if not name or name.lower() in excl:
                    continue
                if not self.agent_is_enabled(group_id, name, conn=c):
                    continue
                # Resolve canonical casing
                row = c.execute(
                    "SELECT name FROM agents WHERE group_id=? AND LOWER(name)=LOWER(?)",
                    (int(group_id), name)).fetchone()
                canon = row["name"] if row else name
                if self.bus.open_task_count(canon, conn=c) == 0:
                    return canon
        return None

    def agent_idle_map(self, group_id: int) -> dict[str, dict]:
        """Expose live IDLE/BUSY status + assigned workflow nodes per agent."""
        agents = self.platform.agents(group_id)
        wfs = self.list_workflows(group_id)
        out = {}
        with self.bus._conn() as c:
            for a in agents:
                name = a["name"]
                open_n = self.bus.open_task_count(name, conn=c)
                assigned_nodes = []
                for wf in wfs:
                    if not wf["active"]:
                        continue
                    for n in wf["nodes"]:
                        if any(p.lower() == name.lower() for p in n["agent_pool"]):
                            assigned_nodes.append({
                                "workflow_id": wf["id"],
                                "workflow_name": wf["name"],
                                "node_key": n["node_key"],
                                "title": n["title"],
                            })
                    if (wf.get("supervisor_agent") or "").lower() == name.lower():
                        assigned_nodes.append({
                            "workflow_id": wf["id"],
                            "workflow_name": wf["name"],
                            "node_key": "supervisor",
                            "title": "총괄 관리(@supervisor)",
                        })
                out[name] = {
                    "enabled": bool(a.get("enabled", 1)),
                    "open_tasks": open_n,
                    "state": "DISABLED" if not a.get("enabled", 1) else ("BUSY" if open_n > 0 else "IDLE"),
                    "assigned_nodes": assigned_nodes,
                    "duplicate_assigned": len(assigned_nodes) > 1,
                }
        return out

    def _agent_is_pl2_only(self, agent_name: str) -> bool:
        raw = self.bus.kv_get(f"cap_{agent_name}")
        if not raw:
            return False
        try:
            cap = str((json.loads(raw).get("fields") or {}).get("cap") or "").lower()
            return "pl2-only" in cap
        except (TypeError, json.JSONDecodeError):
            return False

    # ---------------------------------------------------------- runs
    def start_run(self, workflow_id: int, goal: str, title: str = "",
                  started_by: str = "human", entry_node: str | None = None,
                  context: dict | None = None):
        wf = self.get_workflow(workflow_id)
        if not wf:
            raise ValueError("없는 워크플로우")
        nodes = {n["node_key"]: n for n in wf["nodes"]}
        if not nodes:
            raise ValueError("워크플로우에 노드가 없어")
        entry = entry_node or next(
            (n["node_key"] for n in wf["nodes"] if n["zone"] == "entry"),
            wf["nodes"][0]["node_key"])
        if entry not in nodes:
            raise ValueError(f"진입 노드 '{entry}' 없음")
        ts = now_iso()
        with self.bus.lock, self.bus._conn() as c:
            cur = c.execute(
                "INSERT INTO workflow_runs(workflow_id,group_id,title,goal,state,"
                "supervisor_state,started_by,started_at,updated_at,context_json)"
                " VALUES(?,?,?,?,'running','idle',?,?,?,?)",
                (wf["id"], wf["group_id"], (title or wf["name"])[:120],
                 (goal or "")[:4000], started_by, ts, ts,
                 json.dumps(context or {}, ensure_ascii=False)))
            rid = cur.lastrowid
        # Record initial goal artifact from entry node
        art_id = self._save_artifact(
            rid, wf["id"], entry, started_by, None,
            title="방향 · 목표 상태", artifact_type="goal",
            content=goal or "(목표 미지정)", data={"goal": goal, "title": title})
        # Dispatch outgoing edges from entry node (e.g. human -> lab)
        out_edges = self.find_outbound_edges(wf, entry)
        if not out_edges:
            # If entry node itself is assigned to an agent, enqueue entry directly
            if nodes[entry]["agent_pool"]:
                self._enqueue_node(rid, wf, entry, inbound_edge_key=None,
                                   inbound_artifact_id=art_id, prompt_note=goal)
        else:
            for e in out_edges:
                self._enqueue_node(rid, wf, e["_next"], inbound_edge_key=e["edge_key"],
                                   inbound_artifact_id=art_id, prompt_note=e.get("label") or "")
        self.drain_ready_queue(wf["group_id"])
        run = self.get_run(rid)
        self.bus.publish_event("workflow", {"action": "run_started", "run_id": rid,
                                            "workflow_id": wf["id"]},
                               group_id=wf["group_id"])
        return run

    def get_run(self, run_id: int, include_details=True):
        with self.bus._conn() as c:
            r = c.execute("SELECT * FROM workflow_runs WHERE id=?", (int(run_id),)).fetchone()
            if not r:
                return None
            d = dict(r)
            d["context"] = _jload(d.pop("context_json", "{}"), {})
            if include_details:
                d["node_runs"] = [dict(x) for x in c.execute(
                    "SELECT * FROM workflow_node_runs WHERE run_id=? ORDER BY id", (run_id,))]
                d["artifacts"] = []
                for a in c.execute(
                        "SELECT * FROM workflow_artifacts WHERE run_id=? ORDER BY id", (run_id,)):
                    ad = dict(a)
                    ad["data"] = _jload(ad.pop("data_json", "{}"), {})
                    d["artifacts"].append(ad)
                d["queue"] = []
                for q in c.execute(
                        "SELECT * FROM workflow_ready_queue WHERE run_id=? AND status='queued' ORDER BY prio, id",
                        (run_id,)):
                    qd = dict(q)
                    qd["candidate_agents"] = _jload(qd.pop("candidate_agents_json", "[]"), [])
                    d["queue"].append(qd)
                d["audit_log"] = []
                for al in c.execute(
                        "SELECT * FROM workflow_audit_log WHERE run_id=? OR (workflow_id=? AND run_id IS NULL)"
                        " ORDER BY id DESC LIMIT 100", (run_id, d["workflow_id"])):
                    ald = dict(al)
                    ald["before"] = _jload(ald.pop("before_json", None), None)
                    ald["after"] = _jload(ald.pop("after_json", None), None)
                    d["audit_log"].append(ald)
            return d

    def list_runs(self, workflow_id: int, limit=30):
        with self.bus._conn() as c:
            rows = c.execute(
                "SELECT * FROM workflow_runs WHERE workflow_id=? ORDER BY id DESC LIMIT ?",
                (int(workflow_id), int(limit))).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["context"] = _jload(d.pop("context_json", "{}"), {})
                out.append(d)
            return out

    def _save_artifact(self, run_id, workflow_id, producer_node, producer_agent,
                       edge_key, title="", artifact_type="artifact",
                       content="", data=None, edited_by=None) -> int:
        with self.bus.lock, self.bus._conn() as c:
            ver = c.execute(
                "SELECT COALESCE(MAX(version),0)+1 AS v FROM workflow_artifacts"
                " WHERE run_id=? AND producer_node=?",
                (int(run_id), producer_node)).fetchone()["v"]
            cur = c.execute(
                "INSERT INTO workflow_artifacts(run_id,workflow_id,producer_node,"
                "producer_agent,edge_key,title,artifact_type,content,data_json,"
                "version,edited_by,sha256,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (int(run_id), int(workflow_id), producer_node, producer_agent,
                 edge_key, (title or f"{producer_node} v{ver}")[:120],
                 artifact_type or "artifact", content or "",
                 json.dumps(data or {}, ensure_ascii=False), ver,
                 edited_by, _sha8(content or ""), now_iso()))
            return cur.lastrowid

    def _enqueue_node(self, run_id: int, wf: dict, node_key: str,
                      inbound_edge_key: str | None = None,
                      inbound_artifact_id: int | None = None,
                      inbound_message_id: int | None = None,
                      prompt_note: str = "", prio: int = 2,
                      override_agents: list[str] | None = None,
                      force_single_slot: bool = False):
        node = next((n for n in wf["nodes"] if n["node_key"] == node_key), None)
        if not node:
            return
        candidates = list(override_agents if override_agents is not None else node["agent_pool"])
        slots = 1 if force_single_slot else max(1, int(node.get("required_slots") or 1))
        now_ts = time.time()
        with self.bus.lock, self.bus._conn() as c:
            for si in range(slots):
                c.execute(
                    "INSERT INTO workflow_ready_queue(run_id,node_key,slot_index,prio,"
                    "inbound_edge_key,inbound_artifact_id,inbound_message_id,"
                    "prompt_note,candidate_agents_json,status,created_at)"
                    " VALUES(?,?,?,?,?,?,?,?,?,'queued',?)",
                    (int(run_id), node_key, si, int(prio), inbound_edge_key,
                     inbound_artifact_id, inbound_message_id, prompt_note or "",
                     json.dumps(candidates, ensure_ascii=False), now_ts))
                # Track queued node run state
                c.execute(
                    "INSERT INTO workflow_node_runs(run_id,node_key,slot_index,state,"
                    "iter_count,started_at) VALUES(?,?,?,'queued',"
                    "COALESCE((SELECT MAX(iter_count)+1 FROM workflow_node_runs"
                    "          WHERE run_id=? AND node_key=? AND slot_index=?), 1), ?)",
                    (int(run_id), node_key, si, int(run_id), node_key, si, now_iso()))

    def drain_ready_queue(self, group_id: int | None = None) -> int:
        """Dispatch any queued workflow node slots whose candidate agent is IDLE."""
        with self._sched_lock:
            return self._drain_ready_queue_locked(group_id)

    def _drain_ready_queue_locked(self, group_id: int | None = None) -> int:
        dispatched = 0
        with self.bus._conn() as c:
            sql = ("SELECT q.*, r.group_id, r.workflow_id, r.state AS run_state, r.goal"
                   " FROM workflow_ready_queue q"
                   " JOIN workflow_runs r ON r.id=q.run_id"
                   " WHERE q.status='queued' AND r.state='running'")
            args = []
            if group_id is not None:
                sql += " AND r.group_id=?"
                args.append(int(group_id))
            sql += " ORDER BY q.prio, q.created_at, q.id"
            items = [dict(x) for x in c.execute(sql, args)]

        # Track agents already allocated to sibling slots of the same (run_id, node_key)
        # so multi-slot nodes (e.g., Coder 2명) prefer distinct idle agents.
        for item in items:
            wf = self.get_workflow(item["workflow_id"])
            if not wf:
                continue
            node = next((n for n in wf["nodes"] if n["node_key"] == item["node_key"]), None)
            if not node:
                continue
            cands = _jload(item["candidate_agents_json"], []) or node["agent_pool"]
            if not cands:
                continue
            # Prefer agents not already running another slot of this exact node
            with self.bus._conn() as c:
                active_same_node = {
                    r["assigned_agent"].lower()
                    for r in c.execute(
                        "SELECT assigned_agent FROM workflow_node_runs"
                        " WHERE run_id=? AND node_key=? AND state IN ('assigned','working')"
                        " AND assigned_agent IS NOT NULL",
                        (item["run_id"], item["node_key"]))
                }
            chosen = self.find_idle_agent(item["group_id"], cands, exclude=active_same_node)
            if not chosen and len(cands) < int(node.get("required_slots") or 1):
                # Allow reusing the same agent sequentially across slots when pool < required_slots
                chosen = self.find_idle_agent(item["group_id"], cands)
            if not chosen:
                continue
            if self._dispatch_slot(item, wf, node, chosen):
                dispatched += 1
        return dispatched

    def _build_dispatch_body(self, item: dict, wf: dict, node: dict, agent: str) -> str:
        run = self.get_run(item["run_id"], include_details=False)
        art = None
        if item.get("inbound_artifact_id"):
            with self.bus._conn() as c:
                r = c.execute("SELECT * FROM workflow_artifacts WHERE id=?",
                              (item["inbound_artifact_id"],)).fetchone()
                art = dict(r) if r else None
        out_edges = self.find_outbound_edges(wf, node["node_key"])
        out_desc = ", ".join(
            f"{e['_next']}({e.get('label') or e['edge_key']}:{e['condition_expr']})"
            for e in out_edges) or "(최종 노드)"
        pl2_only = self._agent_is_pl2_only(agent)
        hdr = (f"PL2 task system>{agent} prio={item['prio']}"
               if pl2_only else
               f"PL3 task system@wf>{agent}@{node['node_key']} wf={item['run_id']}"
               + (f" edge={item['inbound_edge_key']}" if item.get("inbound_edge_key") else "")
               + (f" prio={item['prio']}" if item["prio"] != 2 else ""))
        note_bits = [
            f"[WF#{item['run_id']} {node['title']}(@{node['node_key']})"
            f" slot={item['slot_index'] + 1}/{node.get('required_slots', 1)}]",
        ]
        if node.get("role_prompt"):
            note_bits.append(f"역할: {node['role_prompt']}")
        if item.get("prompt_note"):
            note_bits.append(f"지시/엣지: {item['prompt_note']}")
        if art:
            note_bits.append(
                f"입력산출물 art_{art['id']} ({art['producer_node']}): {(art['content'] or '')[:600]}")
        elif run and run.get("goal"):
            note_bits.append(f"목표: {run['goal'][:400]}")
        note_bits.append(f"다음엣지: {out_desc}")
        lines = [hdr]
        if pl2_only:
            lines.append(f"scope:wf={item['run_id']} node={node['node_key']} role={node['title']}")
            lines.append(f"act:WORK")
            if art:
                lines.append(f"ref:art_{art['id']}")
            lines.append("ev:verdict=PASS|RETRY 선택 시 ev: 또는 @@json 에 포함")
            lines.append("note:" + " | ".join(note_bits)[:1200])
        else:
            lines.append(f"node:{node['node_key']}")
            lines.append(f"role:{node['title']}")
            if art:
                lines.append(f"in:art_{art['id']}")
            lines.append(f"goal:{(run['goal'] if run else '')[:240]}")
            lines.append("note:" + " | ".join(note_bits)[:1200])
            lines.append(
                "@@json " + json.dumps({
                    "workflow_id": wf["id"],
                    "run_id": item["run_id"],
                    "node_key": node["node_key"],
                    "slot_index": item["slot_index"],
                    "inbound_artifact_id": item.get("inbound_artifact_id"),
                    "outbound_edges": [
                        {"edge_key": e["edge_key"], "target": e["_next"],
                         "label": e.get("label", ""), "condition": e["condition_expr"]}
                        for e in out_edges
                    ],
                }, ensure_ascii=False, separators=(",", ":")))
        return "\n".join(lines)

    def _dispatch_slot(self, item: dict, wf: dict, node: dict, agent: str) -> bool:
        body = self._build_dispatch_body(item, wf, node, agent)
        status = "queued" if (agent == "pickle" and self.app.bridge) else "open"
        # Use transport kind="task" so existing v0.2.x clients (qwen bridge.py,
        # Muse-fnhid, pickle) claim and execute transparently with zero changes!
        proto = "PL2" if self._agent_is_pl2_only(agent) else "PL3"
        mid = self.bus.post(
            "system", agent, "task", body, status=status,
            meta={"wf": {"workflow_id": wf["id"], "run_id": item["run_id"],
                         "node_key": node["node_key"], "slot_index": item["slot_index"],
                         "inbound_edge_key": item.get("inbound_edge_key"),
                         "inbound_artifact_id": item.get("inbound_artifact_id")}},
            group_id=item["group_id"], prio=item["prio"], protocol=proto,
            workflow_run_id=item["run_id"], sender_node="wf",
            recipient_node=node["node_key"], edge_key=item.get("inbound_edge_key"),
            artifact_id=item.get("inbound_artifact_id"))
        self.bus.create_task(
            mid, "system", agent, "task", prio=item["prio"],
            group_id=item["group_id"], workflow_run_id=item["run_id"],
            node_key=node["node_key"])
        with self.bus.lock, self.bus._conn() as c:
            c.execute("UPDATE workflow_ready_queue SET status='dispatched', dispatched_at=? WHERE id=?",
                      (time.time(), item["id"]))
            # Transition oldest queued node_run row for this slot
            nr = c.execute(
                "SELECT id FROM workflow_node_runs WHERE run_id=? AND node_key=?"
                " AND slot_index=? AND state='queued' ORDER BY id DESC LIMIT 1",
                (item["run_id"], node["node_key"], item["slot_index"])).fetchone()
            if nr:
                c.execute(
                    "UPDATE workflow_node_runs SET state='assigned', assigned_agent=?,"
                    " message_id=?, started_at=? WHERE id=?",
                    (agent, mid, now_iso(), nr["id"]))
            else:
                c.execute(
                    "INSERT INTO workflow_node_runs(run_id,node_key,slot_index,state,"
                    "assigned_agent,message_id,iter_count,started_at)"
                    " VALUES(?,?,?,'assigned',?,?,1,?)",
                    (item["run_id"], node["node_key"], item["slot_index"], agent, mid, now_iso()))
        if self.app.bridge:
            self.app.bridge.wake.set()
        self.bus.publish_event("workflow", {
            "action": "node_dispatched", "run_id": item["run_id"],
            "node_key": node["node_key"], "agent": agent, "message_id": mid,
        }, group_id=item["group_id"])
        return True

    # ---------------------------------------------------------- reply hook
    def _extract_verdict(self, fields: dict, jdata: dict | None, body: str) -> str | None:
        if fields.get("verdict"):
            return str(fields["verdict"]).strip().upper()
        if isinstance(jdata, dict) and jdata.get("verdict"):
            return str(jdata["verdict"]).strip().upper()
        ev = str(fields.get("ev") or "")
        m = re.search(r"verdict\s*[:=]\s*([A-Za-z0-9_:-]+)", ev, re.I)
        if m:
            return m.group(1).upper()
        m2 = re.search(r"\bverdict\s*[:=]\s*(PASS|RETRY|REJECT|APPROVED|HOLD)\b",
                       body or "", re.I)
        if m2:
            return m2.group(1).upper()
        return None

    def on_agent_reply(self, sender: str, orig_msg: dict, reply_mid: int,
                       eff_kind: str, body: str, fields: dict, jdata: dict | None):
        """Called automatically after complete_task() releases the agent to IDLE.

        Works identically for PL1, PL2, and PL3 replies!
        """
        run_id = orig_msg.get("workflow_run_id")
        node_key = orig_msg.get("recipient_node")
        if not run_id:
            return
        run = self.get_run(run_id, include_details=False)
        if not run:
            return
        wf = self.get_workflow(run["workflow_id"])
        if not wf:
            return
        # Handle supervisor reply containing @@json {"govern": ...}
        if node_key == "supervisor":
            gov = jdata.get("govern") if isinstance(jdata, dict) else None
            if isinstance(gov, dict):
                try:
                    self.govern(wf["id"], gov.get("op"), gov, actor=sender,
                                actor_type="supervisor", run_id=run_id,
                                reason=gov.get("reason") or fields.get("note") or "")
                except Exception as e:
                    log(f"supervisor auto-govern error wf={wf['id']}: {e}")
            elif fields.get("state") in ("APPROVED", "PASS"):
                self._approve_all_waiting_gates(wf, run_id, actor=sender, actor_type="supervisor")
            return

        if eff_kind not in ("result", "verdict", "artifact", "say", "escalate"):
            return
        state = str(fields.get("state") or "").upper()
        if state == "PARTIAL":
            return
        if run["state"] not in ("running",):
            return

        verdict = self._extract_verdict(fields, jdata, body)
        art_content = (fields.get("out") or fields.get("note") or body or "").strip()
        art_id = self._save_artifact(
            run_id, wf["id"], node_key or "unknown", sender, orig_msg.get("edge_key"),
            title=f"{node_key} 결과 (#{reply_mid})",
            artifact_type="verdict" if verdict else "artifact",
            content=art_content,
            data={"verdict": verdict, "fields": fields, "json": jdata, "message_id": reply_mid})
        with self.bus.lock, self.bus._conn() as c:
            nr = c.execute(
                "SELECT id, slot_index FROM workflow_node_runs"
                " WHERE run_id=? AND message_id=? ORDER BY id DESC LIMIT 1",
                (run_id, orig_msg["id"])).fetchone()
            new_nr_state = "blocked" if state in ("BLK", "FAIL") else "done"
            if nr:
                c.execute(
                    "UPDATE workflow_node_runs SET state=?, last_artifact_id=?,"
                    " last_verdict=?, error_text=?, completed_at=? WHERE id=?",
                    (new_nr_state, art_id, verdict,
                     fields.get("cause") if new_nr_state == "blocked" else None,
                     now_iso(), nr["id"]))
        # Trigger supervisor on BLK / FAIL / escalate
        if eff_kind == "escalate" or state in ("BLK", "FAIL"):
            if "error" in wf["auto_triggers"] or eff_kind == "escalate":
                self.escalate_to_supervisor(
                    wf, run_id, trigger="error" if state in ("BLK", "FAIL") else "manual_escalate",
                    summary=f"노드 @{node_key} ({sender}) 차단/실패 보고: {fields.get('cause') or art_content[:200]}",
                    failing_agent=sender, node_key=node_key, artifact_id=art_id)
            self.drain_ready_queue(wf["group_id"])
            return

        # Check if sibling slots for the same node wave are still running/queued
        with self.bus._conn() as c:
            pending_siblings = c.execute(
                "SELECT COUNT(*) AS n FROM workflow_node_runs"
                " WHERE run_id=? AND node_key=? AND state IN ('queued','assigned','working')",
                (run_id, node_key)).fetchone()["n"]
        if pending_siblings > 0:
            # Freeing this agent may unblock queued sibling slots!
            self.drain_ready_queue(wf["group_id"])
            return

        # Advance outbound edges matching verdict
        self._advance_from_node(wf, run_id, node_key, art_id, verdict, sender)
        # Immediately drain queue (reusing the newly IDLE agent if needed!)
        self.drain_ready_queue(wf["group_id"])
        self._maybe_complete_run(wf, run_id)

    def _advance_from_node(self, wf: dict, run_id: int, node_key: str,
                           art_id: int, verdict: str | None, sender: str):
        out_edges = self.find_outbound_edges(wf, node_key)
        if not out_edges:
            return
        # Avoid bouncing immediately back to the inbound node on an unconditional
        # bidirectional edge unless the verdict explicitly directs it.
        matched = []
        for e in out_edges:
            cond = (e.get("condition_expr") or "always").strip()
            if cond != "always":
                if _eval_condition(cond, verdict):
                    matched.append(e)
            else:
                matched.append(e)
        # If conditional edges exist and at least one matched, prefer conditional
        # edges (e.g., designer verdict==PASS goes to paper, not back to engineer).
        cond_matches = [e for e in matched if (e.get("condition_expr") or "always").strip() != "always"]
        if cond_matches:
            selected = cond_matches
        else:
            # Don't bounce back to entry ("human") automatically on unconditional edges
            nodes = {n["node_key"]: n for n in wf["nodes"]}
            selected = [e for e in matched if nodes.get(e["_next"], {}).get("zone") != "entry"]
            if not selected:
                return
            # Avoid infinite auto-ping-pong on unconditional bidirectional edges:
            # only traverse bidirectional edge if sender didn't just arrive from it
            with self.bus._conn() as c:
                last_edge = c.execute(
                    "SELECT edge_key FROM messages WHERE workflow_run_id=? AND recipient_node=?"
                    " AND kind='task' ORDER BY id DESC LIMIT 1",
                    (run_id, node_key)).fetchone()
            last_ek = last_edge["edge_key"] if last_edge else None
            filtered = [e for e in selected if not (e["bidirectional"] and e["edge_key"] == last_ek)]
            if filtered:
                selected = filtered

        for e in selected:
            # Check loop traversal limit
            with self.bus._conn() as c:
                trav_cnt = c.execute(
                    "SELECT COUNT(*) AS n FROM messages WHERE workflow_run_id=?"
                    " AND edge_key=? AND kind='task'",
                    (run_id, e["edge_key"])).fetchone()["n"]
            limit = int(e.get("max_traversals") or wf.get("max_loop_iters") or 5)
            if trav_cnt >= limit:
                if "loop_limit" in wf["auto_triggers"]:
                    self.escalate_to_supervisor(
                        wf, run_id, trigger="loop_limit",
                        summary=f"엣지 '{e['edge_key']}' ({node_key}→{e['_next']}) 반복 상한 {limit}회 도달",
                        failing_agent=sender, node_key=node_key,
                        edge_key=e["edge_key"], artifact_id=art_id)
                continue
            # Check supervisor review gate
            if e.get("requires_review") and "review_gate" in wf["auto_triggers"]:
                self._open_review_gate(wf, run_id, e, art_id, node_key)
                continue
            self._enqueue_node(run_id, wf, e["_next"], inbound_edge_key=e["edge_key"],
                               inbound_artifact_id=art_id, prompt_note=e.get("label") or "")

    def _open_review_gate(self, wf: dict, run_id: int, edge: dict,
                          art_id: int, from_node: str):
        with self.bus.lock, self.bus._conn() as c:
            c.execute("UPDATE workflow_runs SET state='waiting_review', supervisor_state='reviewing',"
                      " updated_at=? WHERE id=?", (now_iso(), run_id))
            ctx_row = c.execute("SELECT context_json FROM workflow_runs WHERE id=?",
                                (run_id,)).fetchone()
            ctx = _jload(ctx_row["context_json"], {})
            gates = ctx.setdefault("pending_gates", [])
            gates.append({
                "edge_key": edge["edge_key"],
                "from_node": from_node,
                "target_node": edge["_next"],
                "label": edge.get("label") or "",
                "artifact_id": art_id,
                "created_at": now_iso(),
            })
            c.execute("UPDATE workflow_runs SET context_json=? WHERE id=?",
                      (json.dumps(ctx, ensure_ascii=False), run_id))
        self.escalate_to_supervisor(
            wf, run_id, trigger="review_gate",
            summary=f"검토 게이트 대기: {from_node} → {edge['_next']} ({edge.get('label') or edge['edge_key']})",
            node_key=from_node, edge_key=edge["edge_key"], artifact_id=art_id)

    def _maybe_complete_run(self, wf: dict, run_id: int):
        with self.bus._conn() as c:
            run = c.execute("SELECT state FROM workflow_runs WHERE id=?", (run_id,)).fetchone()
            if not run or run["state"] != "running":
                return
            active = c.execute(
                "SELECT COUNT(*) AS n FROM workflow_node_runs"
                " WHERE run_id=? AND state IN ('queued','assigned','working')",
                (run_id,)).fetchone()["n"]
            queued = c.execute(
                "SELECT COUNT(*) AS n FROM workflow_ready_queue"
                " WHERE run_id=? AND status='queued'",
                (run_id,)).fetchone()["n"]
            blocked = c.execute(
                "SELECT COUNT(*) AS n FROM workflow_node_runs"
                " WHERE run_id=? AND state='blocked'",
                (run_id,)).fetchone()["n"]
        if active == 0 and queued == 0 and blocked == 0:
            with self.bus.lock, self.bus._conn() as c:
                c.execute("UPDATE workflow_runs SET state='completed', completed_at=?,"
                          " updated_at=? WHERE id=?", (now_iso(), now_iso(), run_id))
            self.bus.publish_event("workflow", {"action": "run_completed", "run_id": run_id},
                                   group_id=wf["group_id"])

    # ---------------------------------------------------------- supervisor
    def resolve_supervisor_target(self, wf: dict, failing_agent: str | None = None) -> tuple[str | None, bool]:
        """Resolve idle supervisor agent, preventing self-deadlock.

        Returns (agent_name_or_None, used_fallback).
        """
        primary = wf.get("supervisor_agent")
        fallback = wf.get("fallback_supervisor")
        gid = wf["group_id"]
        if primary:
            same_as_failing = bool(failing_agent and primary.lower() == failing_agent.lower())
            if not same_as_failing and self.agent_is_enabled(gid, primary):
                if self.bus.open_task_count(primary) == 0:
                    return primary, False
        if fallback:
            same_as_failing = bool(failing_agent and fallback.lower() == failing_agent.lower())
            if not same_as_failing and self.agent_is_enabled(gid, fallback):
                if self.bus.open_task_count(fallback) == 0:
                    return fallback, True
        return None, False

    def escalate_to_supervisor(self, wf: dict, run_id: int | None, trigger: str,
                               summary: str, failing_agent: str | None = None,
                               node_key: str | None = None, edge_key: str | None = None,
                               artifact_id: int | None = None):
        sup, used_fb = self.resolve_supervisor_target(wf, failing_agent=failing_agent)
        if not sup:
            if run_id:
                with self.bus.lock, self.bus._conn() as c:
                    c.execute("UPDATE workflow_runs SET supervisor_state='needs_human',"
                              " updated_at=? WHERE id=?", (now_iso(), run_id))
            self._audit(wf["id"], run_id, "system", "system", f"escalate:{trigger}",
                        "needs_human", summary + " (가용 관리자 없음 → 사람 개입 필요)",
                        "edge" if edge_key else "node", edge_key or node_key, None, None)
            self.bus.publish_event("workflow", {
                "action": "needs_human", "run_id": run_id, "workflow_id": wf["id"],
                "trigger": trigger, "summary": summary,
            }, group_id=wf["group_id"])
            return None
        pl2_only = self._agent_is_pl2_only(sup)
        hdr = (f"PL2 task system>{sup} prio=1"
               if pl2_only else
               f"PL3 task system@wf>{sup}@supervisor wf={run_id or 0}"
               + (f" edge={edge_key}" if edge_key else "") + " prio=1")
        body = (f"{hdr}\n"
                f"state:REVIEW\n"
                f"cause:{trigger}\n"
                f"note:{summary[:400]}"
                + (f" (예비 관리자 {sup} 자동 투입)" if used_fb else "")
                + "\n@@json " + json.dumps({
                    "supervisor_task": True,
                    "workflow_id": wf["id"],
                    "run_id": run_id,
                    "trigger": trigger,
                    "node_key": node_key,
                    "edge_key": edge_key,
                    "artifact_id": artifact_id,
                    "policy": wf["supervisor_policy"],
                    "allowed_ops": sorted(ALL_GOV_OPS),
                }, ensure_ascii=False, separators=(",", ":")))
        mid = self.bus.post(
            "system", sup, "task", body,
            meta={"wf": {"workflow_id": wf["id"], "run_id": run_id,
                         "node_key": "supervisor", "trigger": trigger,
                         "edge_key": edge_key, "artifact_id": artifact_id}},
            group_id=wf["group_id"], prio=1,
            protocol="PL2" if pl2_only else "PL3",
            workflow_run_id=run_id, sender_node="wf", recipient_node="supervisor",
            edge_key=edge_key, artifact_id=artifact_id)
        self.bus.create_task(mid, "system", sup, "task", prio=1,
                             group_id=wf["group_id"], workflow_run_id=run_id,
                             node_key="supervisor")
        if run_id:
            with self.bus.lock, self.bus._conn() as c:
                c.execute("UPDATE workflow_runs SET supervisor_state='reviewing',"
                          " updated_at=? WHERE id=?", (now_iso(), run_id))
        self._audit(wf["id"], run_id, sup, "supervisor", f"escalate:{trigger}",
                    "applied", summary, "edge" if edge_key else "node",
                    edge_key or node_key, None, {"supervisor": sup, "used_fallback": used_fb, "message_id": mid})
        return mid

    def _approve_all_waiting_gates(self, wf: dict, run_id: int, actor: str, actor_type: str):
        run = self.get_run(run_id, include_details=False)
        if not run:
            return
        gates = list((run.get("context") or {}).get("pending_gates") or [])
        for g in gates:
            self.govern(wf["id"], "approve_gate",
                        {"edge_key": g["edge_key"], "target_node": g["target_node"],
                         "artifact_id": g["artifact_id"]},
                        actor=actor, actor_type=actor_type, run_id=run_id,
                        reason="검토 승인")

    def govern(self, workflow_id: int, op: str, params: dict | None = None,
               actor: str = "human", actor_type: str = "human",
               run_id: int | None = None, reason: str = "") -> dict:
        """Execute (or queue under guarded/advisory policy) a governance action."""
        params = dict(params or {})
        if op not in ALL_GOV_OPS:
            raise ValueError(f"지원하지 않는 governance op: {op}")
        wf = self.get_workflow(workflow_id)
        if not wf:
            raise ValueError("없는 워크플로우")
        # Enforce supervisor autonomy policy (humans always apply immediately)
        if actor_type == "supervisor":
            policy = wf["supervisor_policy"]
            needs_approval = (policy == "advisory") or (policy == "guarded" and op in STRUCTURAL_OPS)
            if needs_approval:
                aid = self._audit(
                    wf["id"], run_id, actor, actor_type, op, "pending_approval",
                    reason or params.get("reason") or "",
                    "edge" if "edge" in op else ("node" if "node" in op else "workflow"),
                    params.get("node_key") or params.get("edge_key") or str(run_id or wf["id"]),
                    None, params)
                self.bus.publish_event("workflow", {
                    "action": "approval_required", "audit_id": aid, "workflow_id": wf["id"],
                    "run_id": run_id, "op": op, "actor": actor,
                }, group_id=wf["group_id"])
                return {"status": "pending_approval", "audit_id": aid, "op": op}
        return self._apply_govern(wf, op, params, actor, actor_type, run_id, reason)

    def _apply_govern(self, wf: dict, op: str, params: dict,
                      actor: str, actor_type: str, run_id: int | None,
                      reason: str) -> dict:
        wid = wf["id"]
        before = None
        after = None
        target_type = "workflow"
        target_key = str(run_id or wid)

        if op == "approve_gate":
            if not run_id:
                raise ValueError("run_id 필수")
            run = self.get_run(run_id, include_details=False)
            ctx = dict(run.get("context") or {})
            gates = list(ctx.get("pending_gates") or [])
            ek = params.get("edge_key")
            picked = next((g for g in gates if not ek or g["edge_key"] == ek), None)
            if not picked:
                raise ValueError("승인할 대기 게이트가 없어")
            ctx["pending_gates"] = [g for g in gates if g is not picked]
            with self.bus.lock, self.bus._conn() as c:
                c.execute("UPDATE workflow_runs SET state='running', supervisor_state='idle',"
                          " context_json=?, updated_at=? WHERE id=?",
                          (json.dumps(ctx, ensure_ascii=False), now_iso(), run_id))
            self._enqueue_node(run_id, wf, picked["target_node"],
                               inbound_edge_key=picked["edge_key"],
                               inbound_artifact_id=picked.get("artifact_id"),
                               prompt_note=f"검토 승인됨 ({actor})")
            self.drain_ready_queue(wf["group_id"])
            target_type, target_key = "edge", picked["edge_key"]
            before, after = {"gate": picked}, {"approved": True}

        elif op == "return_to_node":
            if not run_id:
                raise ValueError("run_id 필수")
            target_node = params.get("node_key") or params.get("target_node")
            if not target_node:
                raise ValueError("node_key 필수")
            run = self.get_run(run_id, include_details=False)
            ctx = dict(run.get("context") or {})
            ctx["pending_gates"] = []
            with self.bus.lock, self.bus._conn() as c:
                c.execute("UPDATE workflow_runs SET state='running', supervisor_state='idle',"
                          " context_json=?, updated_at=? WHERE id=?",
                          (json.dumps(ctx, ensure_ascii=False), now_iso(), run_id))
            self._enqueue_node(run_id, wf, target_node,
                               inbound_artifact_id=params.get("artifact_id"),
                               prompt_note=params.get("note") or reason or "관리자 반려 및 보완 지시",
                               prio=1)
            self.drain_ready_queue(wf["group_id"])
            target_type, target_key = "node", target_node
            after = {"returned_to": target_node, "note": params.get("note") or reason}

        elif op in ("pause_run", "resume_run", "cancel_run"):
            if not run_id:
                raise ValueError("run_id 필수")
            run = self.get_run(run_id, include_details=False)
            before = {"state": run["state"]}
            new_state = {"pause_run": "paused_for_human", "resume_run": "running",
                         "cancel_run": "cancelled"}[op]
            with self.bus.lock, self.bus._conn() as c:
                c.execute("UPDATE workflow_runs SET state=?, updated_at=? WHERE id=?",
                          (new_state, now_iso(), run_id))
                if op == "cancel_run":
                    c.execute("UPDATE workflow_ready_queue SET status='cancelled'"
                              " WHERE run_id=? AND status='queued'", (run_id,))
            if op == "cancel_run":
                for t in self.bus.list_tasks(workflow_run_id=run_id, open_only=True):
                    self.bus.cancel_task(t["message_id"], actor, force=True)
            elif op == "resume_run":
                self.drain_ready_queue(wf["group_id"])
            after = {"state": new_state}

        elif op in ("rewind_node", "force_route"):
            if not run_id:
                raise ValueError("run_id 필수")
            node_key = params.get("node_key") or params.get("target_node")
            if not node_key:
                raise ValueError("node_key 필수")
            with self.bus.lock, self.bus._conn() as c:
                c.execute("UPDATE workflow_runs SET state='running', supervisor_state='idle',"
                          " updated_at=? WHERE id=?", (now_iso(), run_id))
            self._enqueue_node(run_id, wf, node_key,
                               inbound_edge_key=params.get("edge_key"),
                               inbound_artifact_id=params.get("artifact_id"),
                               prompt_note=params.get("note") or reason or f"{op} 실행",
                               prio=1)
            self.drain_ready_queue(wf["group_id"])
            target_type, target_key = "node", node_key
            after = {"dispatched": node_key}

        elif op == "reset_loop":
            if not run_id:
                raise ValueError("run_id 필수")
            ek = params.get("edge_key")
            with self.bus.lock, self.bus._conn() as c:
                c.execute("UPDATE workflow_runs SET supervisor_state='idle', state='running',"
                          " updated_at=? WHERE id=?", (now_iso(), run_id))
            target_type, target_key = "edge", ek or "*"
            after = {"loop_reset": ek or "all"}

        elif op == "reassign_agent":
            msg_id = params.get("message_id")
            new_agent = bare_peer(params.get("new_agent") or "")
            if not new_agent:
                raise ValueError("new_agent 필수")
            if msg_id:
                t = self.bus.handoff_task(int(msg_id), actor, new_agent,
                                          prio=params.get("prio"), force=True)
                with self.bus.lock, self.bus._conn() as c:
                    c.execute("UPDATE workflow_node_runs SET assigned_agent=?, state='assigned'"
                              " WHERE message_id=?", (new_agent, int(msg_id)))
                # Send wakeup task message to the new agent
                orig = self.bus.get(int(msg_id))
                if orig:
                    body = orig["body"]
                    if params.get("think"):
                        from .protocol import apply_think_routing
                        body = apply_think_routing(body, think=params["think"])
                    self.bus.post("system", new_agent, "task", body,
                                  reply_to=int(msg_id), group_id=wf["group_id"],
                                  workflow_run_id=run_id, recipient_node=orig.get("recipient_node"),
                                  edge_key=orig.get("edge_key"), artifact_id=orig.get("artifact_id"))
                after = {"reassigned_message_id": int(msg_id), "new_agent": new_agent, "task": t}
            elif params.get("node_key") and run_id:
                self._enqueue_node(run_id, wf, params["node_key"],
                                   override_agents=[new_agent],
                                   prompt_note=params.get("note") or reason or "담당 교체",
                                   prio=1, force_single_slot=True)
                self.drain_ready_queue(wf["group_id"])
                after = {"node_key": params["node_key"], "new_agent": new_agent}
            target_type, target_key = "agent", new_agent

        elif op == "patch_artifact":
            if not run_id:
                raise ValueError("run_id 필수")
            art_id = params.get("artifact_id")
            with self.bus._conn() as c:
                prev = c.execute("SELECT * FROM workflow_artifacts WHERE id=?",
                                 (int(art_id),)).fetchone() if art_id else None
            before = dict(prev) if prev else None
            new_id = self._save_artifact(
                run_id, wid,
                (prev["producer_node"] if prev else params.get("node_key") or "supervisor"),
                actor, (prev["edge_key"] if prev else params.get("edge_key")),
                title=params.get("title") or (f"{prev['title']} (교정)" if prev else "교정 산출물"),
                artifact_type=(prev["artifact_type"] if prev else "artifact"),
                content=params.get("content") or "",
                data=params.get("data") or {},
                edited_by=actor)
            if params.get("forward_to"):
                self._enqueue_node(run_id, wf, params["forward_to"],
                                   inbound_artifact_id=new_id,
                                   prompt_note=params.get("note") or "교정 산출물 전달")
                self.drain_ready_queue(wf["group_id"])
            target_type, target_key = "artifact", str(new_id)
            after = {"artifact_id": new_id, "content": (params.get("content") or "")[:300]}

        elif op in STRUCTURAL_OPS:
            before = wf
            with self.bus.lock, self.bus._conn() as c:
                if op == "patch_node":
                    nk = params.get("node_key")
                    row = c.execute("SELECT * FROM workflow_nodes WHERE workflow_id=? AND node_key=?",
                                    (wid, nk)).fetchone()
                    if not row:
                        raise ValueError(f"없는 노드: {nk}")
                    merged = dict(row)
                    merged["agent_pool"] = params.get("agent_pool", _jload(row["agent_pool_json"], []))
                    merged["config"] = params.get("config", _jload(row["config_json"], {}))
                    for k in ("title", "zone", "role_prompt", "required_slots", "pos_x", "pos_y"):
                        if k in params:
                            merged[k] = params[k]
                    self._upsert_node_sql(c, wid, merged)
                    target_type, target_key = "node", nk
                elif op == "add_node":
                    self._upsert_node_sql(c, wid, params)
                    target_type, target_key = "node", params.get("node_key")
                elif op == "remove_node":
                    nk = params.get("node_key")
                    c.execute("DELETE FROM workflow_nodes WHERE workflow_id=? AND node_key=?", (wid, nk))
                    c.execute("DELETE FROM workflow_edges WHERE workflow_id=? AND (source_node=? OR target_node=?)",
                              (wid, nk, nk))
                    target_type, target_key = "node", nk
                elif op in ("add_edge", "patch_edge"):
                    if op == "patch_edge":
                        ek = params.get("edge_key")
                        row = c.execute("SELECT * FROM workflow_edges WHERE workflow_id=? AND edge_key=?",
                                        (wid, ek)).fetchone()
                        if not row:
                            raise ValueError(f"없는 엣지: {ek}")
                        merged = dict(row)
                        merged["config"] = params.get("config", _jload(row["config_json"], {}))
                        for k in ("source_node", "target_node", "bidirectional", "label",
                                  "artifact_type", "condition_expr", "max_traversals", "requires_review"):
                            if k in params:
                                merged[k] = params[k]
                        self._upsert_edge_sql(c, wid, merged)
                        target_key = ek
                    else:
                        self._upsert_edge_sql(c, wid, params)
                        target_key = params.get("edge_key") or f"{params.get('source_node')}_to_{params.get('target_node')}"
                    target_type = "edge"
                elif op == "remove_edge":
                    ek = params.get("edge_key")
                    c.execute("DELETE FROM workflow_edges WHERE workflow_id=? AND edge_key=?", (wid, ek))
                    target_type, target_key = "edge", ek
                c.execute("UPDATE workflows SET rev=rev+1, updated=? WHERE id=?", (now_iso(), wid))
            after = self.get_workflow(wid)

        aid = self._audit(wid, run_id, actor, actor_type, op, "applied",
                          reason or params.get("reason") or "",
                          target_type, target_key, before, after)
        self.bus.publish_event("workflow", {
            "action": "governed", "op": op, "audit_id": aid,
            "workflow_id": wid, "run_id": run_id, "actor": actor,
        }, group_id=wf["group_id"])
        return {"status": "applied", "audit_id": aid, "op": op, "result": after}

    def resolve_proposal(self, audit_id: int, approve: bool, actor: str = "human") -> dict:
        with self.bus._conn() as c:
            r = c.execute("SELECT * FROM workflow_audit_log WHERE id=?", (int(audit_id),)).fetchone()
        if not r or r["status"] != "pending_approval":
            raise ValueError("승인 대기 중인 항목이 없어")
        params = _jload(r["after_json"], {}) or {}
        if not approve:
            with self.bus.lock, self.bus._conn() as c:
                c.execute("UPDATE workflow_audit_log SET status='rejected' WHERE id=?", (int(audit_id),))
            return {"audit_id": int(audit_id), "status": "rejected"}
        wf = self.get_workflow(r["workflow_id"])
        res = self._apply_govern(wf, r["action"], params, actor, "human", r["run_id"],
                                 f"승인됨 (#{audit_id}): {r['reason']}")
        with self.bus.lock, self.bus._conn() as c:
            c.execute("UPDATE workflow_audit_log SET status='approved' WHERE id=?", (int(audit_id),))
        return res

    def rollback_audit(self, audit_id: int, actor: str = "human") -> dict:
        """1-click rollback of a structural workflow edit from workflow_audit_log."""
        with self.bus._conn() as c:
            r = c.execute("SELECT * FROM workflow_audit_log WHERE id=?", (int(audit_id),)).fetchone()
        if not r or not r["before_json"]:
            raise ValueError("롤백 가능한 이전 스냅샷이 없어")
        before = _jload(r["before_json"], None)
        if not isinstance(before, dict) or "nodes" not in before or "edges" not in before:
            raise ValueError("구조 스냅샷(nodes/edges)만 롤백 가능해")
        res = self.replace_graph(r["workflow_id"], {
            "name": before.get("name"),
            "description": before.get("description"),
            "supervisor_agent": before.get("supervisor_agent"),
            "fallback_supervisor": before.get("fallback_supervisor"),
            "supervisor_policy": before.get("supervisor_policy"),
            "auto_triggers": before.get("auto_triggers"),
            "max_loop_iters": before.get("max_loop_iters"),
            "nodes": before["nodes"],
            "edges": before["edges"],
            "reason": f"감사 로그 #{audit_id} 롤백",
        }, actor=actor)
        with self.bus.lock, self.bus._conn() as c:
            c.execute("UPDATE workflow_audit_log SET status='rolled_back' WHERE id=?", (int(audit_id),))
        return res

    def agent_context(self, agent_name: str) -> dict:
        """Return active workflow node assignments, roles, and inbound artifacts."""
        tasks = self.bus.list_tasks(assignee=agent_name, open_only=True)
        wf_tasks = [t for t in tasks if t.get("workflow_run_id")]
        items = []
        for t in wf_tasks:
            run = self.get_run(t["workflow_run_id"], include_details=False)
            wf = self.get_workflow(run["workflow_id"]) if run else None
            if not wf:
                continue
            node = next((n for n in wf["nodes"] if n["node_key"] == t.get("node_key")), None)
            msg = self.bus.get(t["message_id"])
            items.append({
                "message_id": t["message_id"],
                "task_state": t["state"],
                "workflow_id": wf["id"],
                "workflow_name": wf["name"],
                "run_id": t["workflow_run_id"],
                "node_key": t.get("node_key"),
                "node": node,
                "goal": run.get("goal"),
                "outbound_edges": self.find_outbound_edges(wf, t.get("node_key") or ""),
                "body": msg["body"] if msg else "",
            })
        return {"agent": agent_name, "active_workflow_tasks": items}

    def audit_log(self, workflow_id: int, limit=100):
        with self.bus._conn() as c:
            rows = c.execute(
                "SELECT * FROM workflow_audit_log WHERE workflow_id=? ORDER BY id DESC LIMIT ?",
                (int(workflow_id), int(limit))).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["before"] = _jload(d.pop("before_json", None), None)
            d["after"] = _jload(d.pop("after_json", None), None)
            out.append(d)
        return out

    def check_stale_escalations(self, stale_tasks: list[dict]):
        """Hook called by App.escalate_stale_tasks() for workflow stale triggers."""
        for t in stale_tasks:
            run_id = t.get("workflow_run_id")
            if not run_id:
                continue
            run = self.get_run(run_id, include_details=False)
            if not run or run["state"] != "running":
                continue
            wf = self.get_workflow(run["workflow_id"])
            if not wf or "stale" not in wf["auto_triggers"]:
                continue
            self.escalate_to_supervisor(
                wf, run_id, trigger="stale",
                summary=f"노드 @{t.get('node_key')} ({t['assignee']}) 작업 #{t['message_id']} 응답 지연(STALE)",
                failing_agent=t["assignee"], node_key=t.get("node_key"))
