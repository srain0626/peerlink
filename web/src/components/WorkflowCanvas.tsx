import React, { useMemo, useRef, useState } from "react";
import {
  AlertTriangle,
  ArrowLeftRight,
  GitBranch,
  History,
  Link2,
  Pause,
  Play,
  Plus,
  RotateCcw,
  Save,
  ShieldCheck,
  Sparkles,
  Trash2,
  XCircle,
} from "lucide-react";
import {
  api,
  type Agent,
  type Workflow,
  type WorkflowEdge,
  type WorkflowNode,
  type WorkflowRun,
  type WorkflowAudit,
} from "@/lib/api";
import { Badge, Button, Card, Input, Label, Modal, Select, Separator, Sheet, Textarea } from "@/components/ui/primitives";
import { cn, fmtTime } from "@/lib/utils";

const NODE_W = 166;
const NODE_H = 74;

interface Props {
  gid: number;
  agents: Agent[];
  canManage: boolean;
  workflows: Workflow[];
  activeWf: Workflow | null;
  activeRun: WorkflowRun | null;
  runs: WorkflowRun[];
  auditLog: WorkflowAudit[];
  onSelectWf: (wid: number) => void;
  onSelectRun: (rid: number) => void;
  onReload: () => Promise<void>;
  toast: (msg: string) => void;
}

export function WorkflowCanvas({
  gid,
  agents,
  canManage,
  workflows,
  activeWf,
  activeRun,
  runs,
  auditLog,
  onSelectWf,
  onSelectRun,
  onReload,
  toast,
}: Props) {
  const [draftNodes, setDraftNodes] = useState<WorkflowNode[] | null>(null);
  const [draftEdges, setDraftEdges] = useState<WorkflowEdge[] | null>(null);
  const [dirty, setDirty] = useState(false);
  const [selectedNode, setSelectedNode] = useState<string | null>(null);
  const [selectedEdge, setSelectedEdge] = useState<string | null>(null);
  const [connectFrom, setConnectFrom] = useState<string | null>(null);
  const [drag, setDrag] = useState<{ key: string; ox: number; oy: number } | null>(null);
  const [runModal, setRunModal] = useState(false);
  const [goal, setGoal] = useState("");
  const [runTitle, setRunTitle] = useState("");
  const [supOpen, setSupOpen] = useState(false);
  const [auditOpen, setAuditOpen] = useState(false);
  const [supAgent, setSupAgent] = useState("");
  const [fbSupAgent, setFbSupAgent] = useState("");
  const [supPolicy, setSupPolicy] = useState<"autonomous" | "guarded" | "advisory">("guarded");
  const svgRef = useRef<HTMLDivElement>(null);

  const nodes = draftNodes ?? activeWf?.nodes ?? [];
  const edges = draftEdges ?? activeWf?.edges ?? [];

  // Reset local draft when switching workflows
  React.useEffect(() => {
    setDraftNodes(null);
    setDraftEdges(null);
    setDirty(false);
    setSelectedNode(null);
    setSelectedEdge(null);
    setConnectFrom(null);
    if (activeWf) {
      setSupAgent(activeWf.supervisor_agent || "");
      setFbSupAgent(activeWf.fallback_supervisor || "");
      setSupPolicy(activeWf.supervisor_policy || "guarded");
    }
  }, [activeWf?.id, activeWf?.rev]);

  const nodeMap = useMemo(() => new Map(nodes.map((n) => [n.node_key, n])), [nodes]);

  // Count duplicate agent assignments across nodes
  const agentNodeCount = useMemo(() => {
    const m = new Map<string, number>();
    for (const n of nodes) {
      for (const a of n.agent_pool) m.set(a, (m.get(a) || 0) + 1);
    }
    return m;
  }, [nodes]);

  // Latest run state per node_key
  const liveNodeState = useMemo(() => {
    const m = new Map<string, { state: string; agent?: string | null; verdict?: string | null }>();
    for (const nr of activeRun?.node_runs || []) {
      m.set(nr.node_key, { state: nr.state, agent: nr.assigned_agent, verdict: nr.last_verdict });
    }
    return m;
  }, [activeRun]);

  const pendingProposals = useMemo(
    () => auditLog.filter((a) => a.status === "pending_approval"),
    [auditLog]
  );

  const mutateNodes = (fn: (prev: WorkflowNode[]) => WorkflowNode[]) => {
    setDraftNodes((prev) => fn(prev ? [...prev] : [...(activeWf?.nodes || [])]));
    setDirty(true);
  };

  const mutateEdges = (fn: (prev: WorkflowEdge[]) => WorkflowEdge[]) => {
    setDraftEdges((prev) => fn(prev ? [...prev] : [...(activeWf?.edges || [])]));
    setDirty(true);
  };

  const handleCreatePreset = async () => {
    try {
      const d = await api<{ workflow: Workflow }>(`api/groups/${gid}/workflows/preset`, {
        method: "POST",
        body: JSON.stringify({ preset: "research_team" }),
      });
      toast("연구·엔지니어링 팀 워크플로우 템플릿 생성 완료");
      await onReload();
      onSelectWf(d.workflow.id);
    } catch (e) {
      toast((e as Error).message);
    }
  };

  const handleCreateBlank = async () => {
    try {
      const d = await api<{ workflow: Workflow }>(`api/groups/${gid}/workflows`, {
        method: "POST",
        body: JSON.stringify({
          name: "커스텀 워크플로우",
          nodes: [
            { node_key: "human", title: "사람", zone: "entry", role_prompt: "목표 설정", agent_pool: [], required_slots: 1, pos_x: 60, pos_y: 40 },
            { node_key: "worker", title: "작업자", zone: "main", role_prompt: "작업 수행", agent_pool: agents[0] ? [agents[0].name] : [], required_slots: 1, pos_x: 290, pos_y: 180 },
          ],
          edges: [
            { edge_key: "human_to_worker", source_node: "human", target_node: "worker", bidirectional: false, label: "지시", artifact_type: "goal", condition_expr: "always", max_traversals: 10, requires_review: false },
          ],
        }),
      });
      toast("새 워크플로우 생성 완료");
      await onReload();
      onSelectWf(d.workflow.id);
    } catch (e) {
      toast((e as Error).message);
    }
  };

  const handleSave = async () => {
    if (!activeWf) return;
    try {
      await api(`api/workflows/${activeWf.id}`, {
        method: "PATCH",
        body: JSON.stringify({
          nodes,
          edges,
          supervisor_agent: supAgent || null,
          fallback_supervisor: fbSupAgent || null,
          supervisor_policy: supPolicy,
          reason: "대시보드 캔버스 저장",
        }),
      });
      setDirty(false);
      toast("워크플로우 저장 완료");
      await onReload();
    } catch (e) {
      toast((e as Error).message);
    }
  };

  const handleAddNode = (zone: "entry" | "main" | "support" = "main") => {
    const idx = nodes.length + 1;
    const key = `node_${idx}`;
    mutateNodes((prev) => [
      ...prev,
      {
        node_key: key,
        title: `노드 ${idx}`,
        zone,
        role_prompt: "",
        agent_pool: [],
        required_slots: 1,
        pos_x: 80 + ((idx * 45) % 520),
        pos_y: zone === "entry" ? 28 : zone === "support" ? 530 : 210,
      },
    ]);
    setSelectedNode(key);
    setSelectedEdge(null);
  };

  const handleStartRun = async () => {
    if (!activeWf) return;
    try {
      if (dirty) await handleSave();
      const d = await api<{ run: WorkflowRun }>(`api/workflows/${activeWf.id}/runs`, {
        method: "POST",
        body: JSON.stringify({ title: runTitle.trim() || activeWf.name, goal: goal.trim() }),
      });
      setRunModal(false);
      setGoal("");
      setRunTitle("");
      toast(`워크플로우 실행 #${d.run.id} 시작됨`);
      await onReload();
      onSelectRun(d.run.id);
    } catch (e) {
      toast((e as Error).message);
    }
  };

  const handleGovern = async (op: string, params: Record<string, unknown> = {}, reason = "") => {
    if (!activeWf) return;
    try {
      const res = await api<{ status: string }>(`api/workflows/${activeWf.id}/govern`, {
        method: "POST",
        body: JSON.stringify({ op, run_id: activeRun?.id, params, reason }),
      });
      toast(`제어 실행: ${op} (${res.status})`);
      await onReload();
    } catch (e) {
      toast((e as Error).message);
    }
  };

  const handleResolveProposal = async (auditId: number, approve: boolean) => {
    try {
      await api(`api/workflow-audit/${auditId}/resolve`, {
        method: "POST",
        body: JSON.stringify({ approve }),
      });
      toast(approve ? "관리자 제안 승인 적용됨" : "제안 반려됨");
      await onReload();
    } catch (e) {
      toast((e as Error).message);
    }
  };

  const handleRollback = async (auditId: number) => {
    try {
      await api(`api/workflow-audit/${auditId}/rollback`, { method: "POST", body: "{}" });
      toast(`감사 로그 #${auditId} 이전 상태로 롤백 완료`);
      await onReload();
    } catch (e) {
      toast((e as Error).message);
    }
  };

  const onNodePointerDown = (e: React.PointerEvent, node: WorkflowNode) => {
    if (!canManage) return;
    if (connectFrom) {
      e.stopPropagation();
      if (connectFrom !== node.node_key) {
        const ek = `${connectFrom}_to_${node.node_key}`;
        mutateEdges((prev) =>
          prev.some((x) => x.edge_key === ek)
            ? prev
            : [
                ...prev,
                {
                  edge_key: ek,
                  source_node: connectFrom,
                  target_node: node.node_key,
                  bidirectional: false,
                  label: "산출물",
                  artifact_type: "artifact",
                  condition_expr: "always",
                  max_traversals: 10,
                  requires_review: false,
                },
              ]
        );
        setSelectedEdge(ek);
        setSelectedNode(null);
      }
      setConnectFrom(null);
      return;
    }
    const rect = svgRef.current?.getBoundingClientRect();
    if (!rect) return;
    setDrag({
      key: node.node_key,
      ox: e.clientX - rect.left - node.pos_x,
      oy: e.clientY - rect.top - node.pos_y,
    });
    setSelectedNode(node.node_key);
    setSelectedEdge(null);
  };

  const onCanvasPointerMove = (e: React.PointerEvent) => {
    if (!drag || !svgRef.current) return;
    const rect = svgRef.current.getBoundingClientRect();
    const nx = Math.max(12, Math.round((e.clientX - rect.left - drag.ox) / 10) * 10);
    const ny = Math.max(12, Math.round((e.clientY - rect.top - drag.oy) / 10) * 10);
    mutateNodes((prev) => prev.map((n) => (n.node_key === drag.key ? { ...n, pos_x: nx, pos_y: ny } : n)));
  };

  const onCanvasPointerUp = () => setDrag(null);

  const curNode = selectedNode ? nodeMap.get(selectedNode) || null : null;
  const curEdge = selectedEdge ? edges.find((e) => e.edge_key === selectedEdge) || null : null;

  if (!activeWf && workflows.length === 0) {
    return (
      <Card className="p-8 text-center">
        <GitBranch className="mx-auto mb-3 h-7 w-7 text-muted-foreground" />
        <h3 className="text-sm font-semibold">워크플로우를 구성해 보세요</h3>
        <p className="mx-auto mt-1 max-w-md text-xs text-muted-foreground">
          노드마다 에이전트와 역할을 할당하고 엣지 방향으로 산출물과 판정을 전달할 수 있습니다.
          유휴 에이전트는 후속 노드에 자동 중복 할당됩니다.
        </p>
        {canManage && (
          <div className="mt-4 flex flex-wrap items-center justify-center gap-2">
            <Button onClick={handleCreatePreset}>
              <Sparkles className="h-3.5 w-3.5" />
              연구·엔지니어링 팀 프리셋 생성
            </Button>
            <Button variant="outline" onClick={handleCreateBlank}>
              <Plus className="h-3.5 w-3.5" />
              빈 워크플로우 생성
            </Button>
          </div>
        )}
      </Card>
    );
  }

  return (
    <div className="space-y-3">
      {/* Top Toolbar & Supervisor Bar */}
      <Card className="flex flex-wrap items-center gap-2 p-2.5">
        <Select
          value={activeWf?.id || ""}
          onChange={(e) => onSelectWf(Number(e.target.value))}
          className="max-w-[210px] font-medium"
        >
          {workflows.map((w) => (
            <option key={w.id} value={w.id}>
              {w.name} (rev {w.rev})
            </option>
          ))}
        </Select>
        {canManage && (
          <>
            <Button variant="outline" size="sm" onClick={() => handleAddNode("main")}>
              <Plus className="h-3.5 w-3.5" /> 노드
            </Button>
            <Button variant="outline" size="sm" onClick={() => handleAddNode("support")}>
              <Plus className="h-3.5 w-3.5" /> 지원
            </Button>
            <Button
              variant={connectFrom ? "default" : "outline"}
              size="sm"
              onClick={() => {
                if (connectFrom) setConnectFrom(null);
                else if (selectedNode) setConnectFrom(selectedNode);
                else toast("먼저 출발 노드를 클릭한 뒤 엣지 연결을 눌러주세요.");
              }}
            >
              <Link2 className="h-3.5 w-3.5" />
              {connectFrom ? `${connectFrom} → 대상 클릭` : "엣지 연결"}
            </Button>
            <Button variant="outline" size="sm" onClick={handleCreatePreset}>
              <Sparkles className="h-3.5 w-3.5" /> 프리셋
            </Button>
            <Button variant={dirty ? "default" : "outline"} size="sm" onClick={handleSave}>
              <Save className="h-3.5 w-3.5" /> {dirty ? "변경 저장*" : "저장"}
            </Button>
          </>
        )}
        <div className="flex-1" />
        <Button variant="outline" size="sm" onClick={() => setSupOpen(true)}>
          <ShieldCheck className="h-3.5 w-3.5" />
          @supervisor: {activeWf?.supervisor_agent || "미지정"}
          {pendingProposals.length > 0 && (
            <Badge variant="default" className="ml-1">{pendingProposals.length}</Badge>
          )}
        </Button>
        <Button variant="outline" size="sm" onClick={() => setAuditOpen(true)}>
          <History className="h-3.5 w-3.5" /> 감사/Diff
        </Button>
        {canManage && (
          <Button size="sm" onClick={() => setRunModal(true)}>
            <Play className="h-3.5 w-3.5" /> 실행 시작
          </Button>
        )}
      </Card>

      {/* Pending Approvals / Review Gates Alert */}
      {(pendingProposals.length > 0 || (activeRun?.context?.pending_gates?.length || 0) > 0 || activeRun?.supervisor_state === "needs_human") && (
        <Card className="space-y-2 border-dashed border-foreground p-3">
          {activeRun?.supervisor_state === "needs_human" && (
            <div className="flex items-center gap-2 text-xs font-medium">
              <AlertTriangle className="h-4 w-4" />
              현재 가용한 관리 에이전트가 없어 사람 개입이 필요합니다 (실행 #{activeRun.id}).
            </div>
          )}
          {activeRun?.context?.pending_gates?.map((g) => (
            <div key={g.edge_key} className="flex flex-wrap items-center justify-between gap-2 text-xs">
              <span>
                <Badge variant="default" className="mr-1.5">검토 게이트</Badge>
                {g.from_node} → {g.target_node} ({g.label || g.edge_key})
              </span>
              {canManage && (
                <div className="flex gap-1.5">
                  <Button size="sm" onClick={() => handleGovern("approve_gate", { edge_key: g.edge_key }, "사람 승인")}>
                    승인 및 진행
                  </Button>
                  <Button size="sm" variant="outline" onClick={() => handleGovern("return_to_node", { node_key: g.from_node, note: "보완 필요" }, "사람 반려")}>
                    반려
                  </Button>
                </div>
              )}
            </div>
          ))}
          {pendingProposals.map((p) => (
            <div key={p.id} className="flex flex-wrap items-center justify-between gap-2 border-t pt-2 text-xs first:border-t-0 first:pt-0">
              <span>
                <Badge variant="dashed" className="mr-1.5">제안 #{p.id}</Badge>
                <b>{p.actor}</b>: <code>{p.action}</code> ({p.reason || "변경 제안"})
              </span>
              {canManage && (
                <div className="flex gap-1.5">
                  <Button size="sm" onClick={() => handleResolveProposal(p.id, true)}>승인 적용</Button>
                  <Button size="sm" variant="outline" onClick={() => handleResolveProposal(p.id, false)}>반려</Button>
                </div>
              )}
            </div>
          ))}
        </Card>
      )}

      {/* Main Canvas */}
      <Card className="overflow-x-auto p-0">
        <div
          ref={svgRef}
          onPointerMove={onCanvasPointerMove}
          onPointerUp={onCanvasPointerUp}
          onPointerLeave={onCanvasPointerUp}
          className="wf-grid-bg relative min-h-[650px] w-[990px] select-none bg-background"
        >
          {/* Zone Frame Labels */}
          <div className="pointer-events-none absolute left-3 top-2 text-[10px] font-mono uppercase tracking-widest text-muted-foreground">
            Entry / 사람
          </div>
          <div className="pointer-events-none absolute left-3 top-[132px] right-3 h-[350px] rounded-lg border border-border/80">
            <span className="absolute right-3 top-2 text-[10px] font-mono uppercase tracking-widest text-muted-foreground">
              에이전트 팀 (Data Plane)
            </span>
          </div>
          <div className="pointer-events-none absolute left-3 top-[502px] right-3 h-[126px] rounded-lg border border-dashed border-border">
            <span className="absolute left-3 top-1.5 text-[10px] font-mono uppercase tracking-widest text-muted-foreground">
              지원 세션 (Support Zone)
            </span>
          </div>

          {/* SVG Edges */}
          <svg className="absolute inset-0 h-full w-full">
            <defs>
              <marker id="pl-arr" markerWidth="8" markerHeight="8" refX="7" refY="4" orient="auto">
                <path d="M0,1 L7,4 L0,7 Z" fill="hsl(var(--foreground))" />
              </marker>
              <marker id="pl-arr-start" markerWidth="8" markerHeight="8" refX="1" refY="4" orient="auto">
                <path d="M7,1 L0,4 L7,7 Z" fill="hsl(var(--foreground))" />
              </marker>
            </defs>
            {edges.map((e) => {
              const s = nodeMap.get(e.source_node);
              const t = nodeMap.get(e.target_node);
              if (!s || !t) return null;
              const sx = s.pos_x + NODE_W / 2;
              const sy = s.pos_y + NODE_H / 2;
              const tx = t.pos_x + NODE_W / 2;
              const ty = t.pos_y + NODE_H / 2;
              const dx = tx - sx;
              const dy = ty - sy;
              const len = Math.hypot(dx, dy) || 1;
              const pad = 44;
              const x1 = sx + (dx / len) * pad;
              const y1 = sy + (dy / len) * (Math.abs(dy) > Math.abs(dx) ? 38 : pad);
              const x2 = tx - (dx / len) * (pad + 6);
              const y2 = ty - (dy / len) * (Math.abs(dy) > Math.abs(dx) ? 42 : pad + 6);
              const mx = (x1 + x2) / 2;
              const my = (y1 + y2) / 2;
              const isSelected = selectedEdge === e.edge_key;
              const isCond = e.condition_expr && e.condition_expr !== "always";
              return (
                <g
                  key={e.edge_key}
                  className="cursor-pointer"
                  onClick={(ev) => {
                    ev.stopPropagation();
                    setSelectedEdge(e.edge_key);
                    setSelectedNode(null);
                  }}
                >
                  <line
                    x1={x1}
                    y1={y1}
                    x2={x2}
                    y2={y2}
                    stroke="transparent"
                    strokeWidth={14}
                  />
                  <line
                    x1={x1}
                    y1={y1}
                    x2={x2}
                    y2={y2}
                    stroke="hsl(var(--foreground))"
                    strokeWidth={isSelected ? 2.5 : 1.5}
                    strokeDasharray={isCond ? "5 4" : undefined}
                    markerEnd="url(#pl-arr)"
                    markerStart={e.bidirectional ? "url(#pl-arr-start)" : undefined}
                  />
                  <rect
                    x={mx - 42}
                    y={my - 11}
                    width={84}
                    height={22}
                    rx={4}
                    fill="hsl(var(--background))"
                    stroke={isSelected ? "hsl(var(--foreground))" : "hsl(var(--border))"}
                    strokeWidth={isSelected ? 1.5 : 1}
                  />
                  <text
                    x={mx}
                    y={my + 3}
                    textAnchor="middle"
                    fontSize={10}
                    fill="hsl(var(--foreground))"
                    className="font-medium"
                  >
                    {(e.label || e.edge_key).slice(0, 11)}
                    {e.requires_review ? " [검토]" : ""}
                  </text>
                </g>
              );
            })}
          </svg>

          {/* HTML Draggable Nodes */}
          {nodes.map((n) => {
            const live = liveNodeState.get(n.node_key);
            const isSel = selectedNode === n.node_key;
            const isConnSrc = connectFrom === n.node_key;
            const isActive = live?.state === "assigned" || live?.state === "working";
            const isQueued = live?.state === "queued";
            const isBlocked = live?.state === "blocked";
            const hasDup = n.agent_pool.some((a) => (agentNodeCount.get(a) || 0) > 1);
            return (
              <div
                key={n.node_key}
                onPointerDown={(e) => onNodePointerDown(e, n)}
                style={{ left: n.pos_x, top: n.pos_y, width: NODE_W, minHeight: NODE_H }}
                className={cn(
                  "absolute cursor-grab rounded-lg border px-3 py-2 transition-shadow active:cursor-grabbing",
                  isActive
                    ? "border-foreground bg-foreground text-background shadow-lg"
                    : "bg-card text-foreground shadow-sm",
                  n.zone === "support" && !isActive && "border-dashed bg-secondary/40",
                  n.zone === "entry" && !isActive && "border-2 border-foreground",
                  isQueued && "border-dashed border-foreground",
                  isBlocked && "border-2 border-foreground ring-2 ring-foreground/40",
                  isSel && "ring-2 ring-ring",
                  isConnSrc && "ring-2 ring-foreground ring-offset-2"
                )}
              >
                <div className="flex items-center justify-between gap-1">
                  <span className="truncate text-xs font-semibold">{n.title}</span>
                  <span
                    className={cn(
                      "font-mono text-[9px] uppercase",
                      isActive ? "text-background/75" : "text-muted-foreground"
                    )}
                  >
                    {live?.state || (n.required_slots > 1 ? `x${n.required_slots}` : n.node_key)}
                  </span>
                </div>
                <div className="mt-1.5 flex flex-wrap gap-1">
                  {n.agent_pool.length === 0 ? (
                    <span className={cn("text-[10px]", isActive ? "text-background/70" : "text-muted-foreground")}>
                      {n.zone === "entry" ? "방향 · 목표 주입" : "미할당"}
                    </span>
                  ) : (
                    n.agent_pool.slice(0, 3).map((a) => (
                      <span
                        key={a}
                        className={cn(
                          "rounded px-1 py-0.5 font-mono text-[9px]",
                          isActive
                            ? "bg-background text-foreground"
                            : "border bg-secondary text-foreground"
                        )}
                      >
                        {a}
                      </span>
                    ))
                  )}
                  {hasDup && (
                    <span
                      className={cn(
                        "rounded border border-dashed px-1 py-0.5 text-[9px]",
                        isActive ? "border-background/60 text-background" : "border-foreground/50 text-muted-foreground"
                      )}
                    >
                      유휴재사용
                    </span>
                  )}
                </div>
              </div>
            );
          })}
        </div>
      </Card>

      {/* Run Strip & Live Inspector */}
      {runs.length > 0 && (
        <Card className="p-3">
          <div className="flex flex-wrap items-center gap-2">
            <Label>실행 기록</Label>
            <Select
              value={activeRun?.id || ""}
              onChange={(e) => onSelectRun(Number(e.target.value))}
            >
              {runs.map((r) => (
                <option key={r.id} value={r.id}>
                  #{r.id} {r.title} [{r.state}]
                </option>
              ))}
            </Select>
            {activeRun && (
              <>
                <Badge variant={activeRun.state === "running" ? "default" : "outline"}>
                  {activeRun.state}
                </Badge>
                <Badge variant="outline">관리: {activeRun.supervisor_state}</Badge>
                <span className="truncate text-xs text-muted-foreground">
                  목표: {activeRun.goal || "-"}
                </span>
                <div className="flex-1" />
                {canManage && activeRun.state === "running" && (
                  <Button size="sm" variant="outline" onClick={() => handleGovern("pause_run")}>
                    <Pause className="h-3 w-3" /> 일시정지
                  </Button>
                )}
                {canManage && activeRun.state === "paused_for_human" && (
                  <Button size="sm" variant="outline" onClick={() => handleGovern("resume_run")}>
                    <Play className="h-3 w-3" /> 재개
                  </Button>
                )}
                {canManage && ["running", "paused_for_human", "waiting_review"].includes(activeRun.state) && (
                  <Button size="sm" variant="outline" onClick={() => handleGovern("cancel_run")}>
                    <XCircle className="h-3 w-3" /> 취소
                  </Button>
                )}
              </>
            )}
          </div>
          {activeRun && (
            <div className="mt-3 grid gap-3 md:grid-cols-2">
              <div className="space-y-1.5">
                <div className="text-[11px] font-semibold">산출물 ({activeRun.artifacts?.length || 0})</div>
                <div className="max-h-40 space-y-1.5 overflow-y-auto">
                  {(activeRun.artifacts || []).slice().reverse().map((a) => (
                    <div key={a.id} className="rounded border bg-secondary/30 p-2 text-xs">
                      <div className="flex items-center justify-between gap-2">
                        <span className="font-mono font-semibold">art_{a.id} · {a.producer_node} v{a.version}</span>
                        <span className="text-[10px] text-muted-foreground">{a.edited_by ? `교정:${a.edited_by}` : a.producer_agent}</span>
                      </div>
                      <p className="mt-1 whitespace-pre-wrap text-[11px] text-muted-foreground">{a.content.slice(0, 180)}</p>
                    </div>
                  ))}
                </div>
              </div>
              <div className="space-y-1.5">
                <div className="text-[11px] font-semibold">유휴 대기열 ({activeRun.queue?.length || 0})</div>
                <div className="max-h-40 space-y-1.5 overflow-y-auto">
                  {(activeRun.queue || []).length === 0 ? (
                    <div className="text-[11px] text-muted-foreground">대기 중인 노드 슬롯이 없습니다.</div>
                  ) : (
                    (activeRun.queue || []).map((q) => (
                      <div key={q.id} className="flex items-center justify-between rounded border border-dashed p-2 text-xs">
                        <span>@{q.node_key} (슬롯 {q.slot_index + 1})</span>
                        <span className="font-mono text-[10px] text-muted-foreground">
                          후보: {q.candidate_agents.join(", ")}
                        </span>
                      </div>
                    ))
                  )}
                </div>
              </div>
            </div>
          )}
        </Card>
      )}

      {/* Node Inspector Sheet */}
      <Sheet
        open={!!curNode}
        onClose={() => setSelectedNode(null)}
        title={`노드 편집: ${curNode?.title || ""}`}
        subtitle={curNode ? `@${curNode.node_key} · zone=${curNode.zone}` : ""}
      >
        {curNode && (
          <div className="space-y-3">
            <div>
              <Label>노드 표시 이름</Label>
              <Input
                value={curNode.title}
                disabled={!canManage}
                onChange={(e) =>
                  mutateNodes((prev) =>
                    prev.map((n) => (n.node_key === curNode.node_key ? { ...n, title: e.target.value } : n))
                  )
                }
              />
            </div>
            <div className="grid grid-cols-2 gap-2">
              <div>
                <Label>영역 (Zone)</Label>
                <Select
                  className="w-full"
                  value={curNode.zone}
                  disabled={!canManage}
                  onChange={(e) =>
                    mutateNodes((prev) =>
                      prev.map((n) =>
                        n.node_key === curNode.node_key
                          ? { ...n, zone: e.target.value as WorkflowNode["zone"] }
                          : n
                      )
                    )
                  }
                >
                  <option value="entry">진입 (사람)</option>
                  <option value="main">에이전트 팀</option>
                  <option value="support">지원 세션</option>
                </Select>
              </div>
              <div>
                <Label>필요 슬롯 수 (예: Coder 2)</Label>
                <Input
                  type="number"
                  min={1}
                  max={16}
                  value={curNode.required_slots}
                  disabled={!canManage}
                  onChange={(e) =>
                    mutateNodes((prev) =>
                      prev.map((n) =>
                        n.node_key === curNode.node_key
                          ? { ...n, required_slots: Math.max(1, Number(e.target.value) || 1) }
                          : n
                      )
                    )
                  }
                />
              </div>
            </div>
            <div>
              <Label>역할 프롬프트 (PL3 전달 시 자동 주입)</Label>
              <Textarea
                rows={4}
                value={curNode.role_prompt}
                disabled={!canManage}
                onChange={(e) =>
                  mutateNodes((prev) =>
                    prev.map((n) =>
                      n.node_key === curNode.node_key ? { ...n, role_prompt: e.target.value } : n
                    )
                  )
                }
              />
            </div>
            <Separator />
            <div>
              <Label>할당 에이전트 풀 (중복 할당 가능 — 유휴 시 자동 재투입)</Label>
              <div className="mt-1.5 space-y-1.5">
                {agents.map((a) => {
                  const checked = curNode.agent_pool.includes(a.name);
                  const count = agentNodeCount.get(a.name) || 0;
                  return (
                    <label
                      key={a.id}
                      className="flex cursor-pointer items-center justify-between rounded border px-2.5 py-1.5 text-xs hover:bg-accent"
                    >
                      <span className="flex items-center gap-2">
                        <input
                          type="checkbox"
                          checked={checked}
                          disabled={!canManage}
                          onChange={() =>
                            mutateNodes((prev) =>
                              prev.map((n) => {
                                if (n.node_key !== curNode.node_key) return n;
                                const pool = checked
                                  ? n.agent_pool.filter((x) => x !== a.name)
                                  : [...n.agent_pool, a.name];
                                return { ...n, agent_pool: pool };
                              })
                            )
                          }
                        />
                        <span className="font-mono">{a.name}</span>
                      </span>
                      <span className="flex items-center gap-1">
                        <Badge variant={a.idle?.state === "BUSY" ? "default" : "outline"}>
                          {a.idle?.state || "IDLE"}
                        </Badge>
                        {count > 1 && <Badge variant="dashed">{count}노드</Badge>}
                      </span>
                    </label>
                  );
                })}
              </div>
            </div>
            {canManage && (
              <div className="flex gap-2 pt-2">
                <Button className="flex-1" onClick={handleSave}>저장</Button>
                <Button
                  variant="outline"
                  onClick={() => {
                    mutateNodes((prev) => prev.filter((n) => n.node_key !== curNode.node_key));
                    mutateEdges((prev) =>
                      prev.filter(
                        (e) => e.source_node !== curNode.node_key && e.target_node !== curNode.node_key
                      )
                    );
                    setSelectedNode(null);
                  }}
                >
                  <Trash2 className="h-3.5 w-3.5" /> 삭제
                </Button>
              </div>
            )}
          </div>
        )}
      </Sheet>

      {/* Edge Inspector Sheet */}
      <Sheet
        open={!!curEdge}
        onClose={() => setSelectedEdge(null)}
        title={`엣지 편집: ${curEdge?.source_node || ""} → ${curEdge?.target_node || ""}`}
        subtitle={curEdge?.edge_key}
      >
        {curEdge && (
          <div className="space-y-3">
            <div>
              <Label>라벨 (예: 설계, 코드, 대조, 판정)</Label>
              <Input
                value={curEdge.label}
                disabled={!canManage}
                onChange={(e) =>
                  mutateEdges((prev) =>
                    prev.map((ed) => (ed.edge_key === curEdge.edge_key ? { ...ed, label: e.target.value } : ed))
                  )
                }
              />
            </div>
            <label className="flex items-center gap-2 text-xs">
              <input
                type="checkbox"
                checked={curEdge.bidirectional}
                disabled={!canManage}
                onChange={(e) =>
                  mutateEdges((prev) =>
                    prev.map((ed) =>
                      ed.edge_key === curEdge.edge_key ? { ...ed, bidirectional: e.target.checked } : ed
                    )
                  )
                }
              />
              <ArrowLeftRight className="h-3.5 w-3.5" /> 양방향 소통 허용 (↔)
            </label>
            <label className="flex items-center gap-2 text-xs">
              <input
                type="checkbox"
                checked={curEdge.requires_review}
                disabled={!canManage}
                onChange={(e) =>
                  mutateEdges((prev) =>
                    prev.map((ed) =>
                      ed.edge_key === curEdge.edge_key ? { ...ed, requires_review: e.target.checked } : ed
                    )
                  )
                }
              />
              <ShieldCheck className="h-3.5 w-3.5" /> 통과 전 @supervisor 검토 게이트 거치기
            </label>
            <div className="grid grid-cols-2 gap-2">
              <div>
                <Label>분기 조건식</Label>
                <Input
                  value={curEdge.condition_expr}
                  placeholder="always / verdict==PASS"
                  disabled={!canManage}
                  onChange={(e) =>
                    mutateEdges((prev) =>
                      prev.map((ed) =>
                        ed.edge_key === curEdge.edge_key ? { ...ed, condition_expr: e.target.value } : ed
                      )
                    )
                  }
                />
              </div>
              <div>
                <Label>최대 반복 상한</Label>
                <Input
                  type="number"
                  min={1}
                  max={100}
                  value={curEdge.max_traversals}
                  disabled={!canManage}
                  onChange={(e) =>
                    mutateEdges((prev) =>
                      prev.map((ed) =>
                        ed.edge_key === curEdge.edge_key
                          ? { ...ed, max_traversals: Math.max(1, Number(e.target.value) || 1) }
                          : ed
                      )
                    )
                  }
                />
              </div>
            </div>
            {canManage && (
              <div className="flex gap-2 pt-2">
                <Button className="flex-1" onClick={handleSave}>저장</Button>
                <Button
                  variant="outline"
                  onClick={() => {
                    mutateEdges((prev) => prev.filter((ed) => ed.edge_key !== curEdge.edge_key));
                    setSelectedEdge(null);
                  }}
                >
                  <Trash2 className="h-3.5 w-3.5" /> 삭제
                </Button>
              </div>
            )}
          </div>
        )}
      </Sheet>

      {/* Supervisor Config Modal */}
      <Modal
        open={supOpen}
        onClose={() => setSupOpen(false)}
        title="워크플로우 총괄 관리 에이전트 (@supervisor)"
        description="평소에는 노드끼리 직접 고속 소통하고, 장애·루프 초과·지연·검토 게이트 발생 시에만 개입해 검토·관리·수정합니다."
      >
        <div className="space-y-3">
          <div>
            <Label>주 관리 에이전트</Label>
            <Select className="w-full" value={supAgent} onChange={(e) => setSupAgent(e.target.value)}>
              <option value="">(미지정 — 사람 직접 관리)</option>
              {agents.map((a) => (
                <option key={a.id} value={a.name}>{a.name} ({a.idle?.state || "IDLE"})</option>
              ))}
            </Select>
          </div>
          <div>
            <Label>예비 관리 에이전트 (자기 잠금 방지 폴백)</Label>
            <Select className="w-full" value={fbSupAgent} onChange={(e) => setFbSupAgent(e.target.value)}>
              <option value="">(없음 — 사람에게 알림)</option>
              {agents.map((a) => (
                <option key={a.id} value={a.name}>{a.name}</option>
              ))}
            </Select>
          </div>
          <div>
            <Label>자율성 정책</Label>
            <Select
              className="w-full"
              value={supPolicy}
              onChange={(e) => setSupPolicy(e.target.value as typeof supPolicy)}
            >
              <option value="autonomous">전권 자율 (Autonomous)</option>
              <option value="guarded">그래프 구조 변경만 사람 승인 (Guarded)</option>
              <option value="advisory">권고안 제시 후 사람 승인 (Advisory)</option>
            </Select>
          </div>
          {canManage && (
            <Button className="w-full" onClick={async () => { await handleSave(); setSupOpen(false); }}>
              관리 에이전트 설정 저장
            </Button>
          )}
        </div>
      </Modal>

      {/* Audit & Rollback Drawer */}
      <Sheet
        open={auditOpen}
        onClose={() => setAuditOpen(false)}
        title="워크플로우 감사 로그 · Diff 롤백"
        subtitle={activeWf?.name}
      >
        <div className="space-y-2">
          {auditLog.length === 0 ? (
            <div className="text-xs text-muted-foreground">기록된 변경/개입 로그가 없습니다.</div>
          ) : (
            auditLog.map((al) => (
              <div key={al.id} className="rounded border p-2.5 text-xs">
                <div className="flex items-center justify-between gap-2">
                  <span className="font-mono font-semibold">#{al.id} {al.action}</span>
                  <Badge variant={al.status === "pending_approval" ? "dashed" : "outline"}>
                    {al.status}
                  </Badge>
                </div>
                <div className="mt-1 text-[11px] text-muted-foreground">
                  {al.actor} ({al.actor_type}) · {fmtTime(al.created_at)}
                </div>
                {al.reason && <div className="mt-1 text-[11px]">{al.reason}</div>}
                {canManage && al.status === "pending_approval" && (
                  <div className="mt-2 flex gap-1.5">
                    <Button size="sm" onClick={() => handleResolveProposal(al.id, true)}>승인</Button>
                    <Button size="sm" variant="outline" onClick={() => handleResolveProposal(al.id, false)}>반려</Button>
                  </div>
                )}
                {canManage && al.status === "applied" && Boolean(al.before) && typeof al.before === "object" && "nodes" in (al.before as Record<string, unknown>) && (
                  <Button size="sm" variant="outline" className="mt-2" onClick={() => handleRollback(al.id)}>
                    <RotateCcw className="h-3 w-3" /> 이 이전 상태로 롤백
                  </Button>
                )}
              </div>
            ))
          )}
        </div>
      </Sheet>

      {/* Run Launch Modal */}
      <Modal
        open={runModal}
        onClose={() => setRunModal(false)}
        title="워크플로우 실행 시작"
        description="진입 노드(사람)에서 방향과 목표 상태를 주입해 전체 파이프라인을 가동합니다."
      >
        <div className="space-y-3">
          <div>
            <Label>실행 제목</Label>
            <Input value={runTitle} onChange={(e) => setRunTitle(e.target.value)} placeholder={activeWf?.name} />
          </div>
          <div>
            <Label>방향 · 목표 상태</Label>
            <Textarea
              rows={4}
              value={goal}
              onChange={(e) => setGoal(e.target.value)}
              placeholder="예: 실험 설계 수립 → 구현/GPU 실행 → 검증 대조 후 논문 초안 완성"
            />
          </div>
          <Button className="w-full" onClick={handleStartRun}>
            <Play className="h-3.5 w-3.5" /> 실행 시작
          </Button>
        </div>
      </Modal>
    </div>
  );
}
