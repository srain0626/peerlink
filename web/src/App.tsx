import React, { useCallback, useEffect, useState } from "react";
import {
  GitBranch,
  LogOut,
  MessageSquare,
  Moon,
  Plus,
  Settings,
  Shield,
  Sun,
  User as UserIcon,
} from "lucide-react";
import {
  api,
  type Agent,
  type Group,
  type GroupLink,
  type Member,
  type Message,
  type TaskItem,
  type User,
  type Workflow,
  type WorkflowAudit,
  type WorkflowRun,
} from "@/lib/api";
import { Badge, Button, Card, Input, Label, Modal, Select } from "@/components/ui/primitives";
import { WorkflowCanvas } from "@/components/WorkflowCanvas";
import { FeedConsole } from "@/components/FeedConsole";
import { AccountModal, GroupAdminView } from "@/components/SettingsViews";

type Tab = "workflow" | "feed" | "settings";

export function App() {
  const [dark, setDark] = useState(() => localStorage.getItem("pl_theme") === "dark");
  const [me, setMe] = useState<User | null>(null);
  const [loadingMe, setLoadingMe] = useState(true);
  const [toastMsg, setToastMsg] = useState<string | null>(null);

  // Auth state
  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [displayName, setDisplayName] = useState("");
  const [forgot, setForgot] = useState(false);
  const [resetCode, setResetCode] = useState("");
  const [resetPw, setResetPw] = useState("");
  const [authErr, setAuthErr] = useState("");
  const [newRecKey, setNewRecKey] = useState("");

  // Workspace state
  const [groups, setGroups] = useState<Group[]>([]);
  const [gid, setGid] = useState<number | null>(null);
  const [groupDetail, setGroupDetail] = useState<{
    group: Group;
    my_role?: string | null;
    public_url: string;
    message_count: number;
    members: Member[];
    agents: Agent[];
    links: GroupLink[];
  } | null>(null);
  const [messages, setMessages] = useState<Message[]>([]);
  const [msgTotal, setMsgTotal] = useState(0);
  const [tasks, setTasks] = useState<TaskItem[]>([]);
  const [workflows, setWorkflows] = useState<Workflow[]>([]);
  const [activeWfId, setActiveWfId] = useState<number | null>(null);
  const [runs, setRuns] = useState<WorkflowRun[]>([]);
  const [activeRunId, setActiveRunId] = useState<number | null>(null);
  const [activeRun, setActiveRun] = useState<WorkflowRun | null>(null);
  const [auditLog, setAuditLog] = useState<WorkflowAudit[]>([]);
  const [tab, setTab] = useState<Tab>("workflow");
  const [sseConnected, setSseConnected] = useState(false);

  // Create group & modals
  const [createGroupOpen, setCreateGroupOpen] = useState(false);
  const [ngName, setNgName] = useState("");
  const [ngTopo, setNgTopo] = useState<Group["topology"]>("workflow");
  const [ngVis, setNgVis] = useState<Group["visibility"]>("private");
  const [ngPreset, setNgPreset] = useState(true);
  const [inviteCode, setInviteCode] = useState("");
  const [accountOpen, setAccountOpen] = useState(false);

  useEffect(() => {
    document.documentElement.classList.toggle("dark", dark);
    localStorage.setItem("pl_theme", dark ? "dark" : "light");
  }, [dark]);

  const toast = useCallback((t: string) => {
    setToastMsg(t);
    setTimeout(() => setToastMsg((cur) => (cur === t ? null : cur)), 2800);
  }, []);

  const loadGroups = useCallback(async () => {
    const d = await api<{ groups: Group[] }>("api/groups");
    setGroups(d.groups);
    return d.groups;
  }, []);

  const loadGroupFull = useCallback(
    async (id: number, msgOpts?: { q?: string; beforeId?: number }) => {
      const [det, msgRes, tRes, wfRes] = await Promise.all([
        api<NonNullable<typeof groupDetail>>(`api/groups/${id}`),
        api<{ messages: Message[]; total: number }>(
          `api/groups/${id}/messages?limit=80` +
            (msgOpts?.q ? `&q=${encodeURIComponent(msgOpts.q)}` : "") +
            (msgOpts?.beforeId ? `&before_id=${msgOpts.beforeId}` : "")
        ),
        api<{ tasks: TaskItem[] }>(`api/groups/${id}/tasks?open=1`),
        api<{ workflows: Workflow[] }>(`api/groups/${id}/workflows`),
      ]);
      setGroupDetail(det);
      setMessages(msgRes.messages);
      setMsgTotal(msgRes.total);
      setTasks(tRes.tasks);
      setWorkflows(wfRes.workflows);
      const nextWfId =
        activeWfId && wfRes.workflows.some((w) => w.id === activeWfId)
          ? activeWfId
          : wfRes.workflows[0]?.id || null;
      setActiveWfId(nextWfId);
      if (nextWfId) {
        const wfFull = await api<{ runs: WorkflowRun[]; audit_log: WorkflowAudit[] }>(
          `api/workflows/${nextWfId}`
        );
        setRuns(wfFull.runs);
        setAuditLog(wfFull.audit_log);
        const nextRunId =
          activeRunId && wfFull.runs.some((r) => r.id === activeRunId)
            ? activeRunId
            : wfFull.runs[0]?.id || null;
        setActiveRunId(nextRunId);
        if (nextRunId) {
          const rFull = await api<{ run: WorkflowRun }>(`api/workflow-runs/${nextRunId}`);
          setActiveRun(rFull.run);
        } else {
          setActiveRun(null);
        }
      } else {
        setRuns([]);
        setAuditLog([]);
        setActiveRun(null);
      }
    },
    [activeWfId, activeRunId]
  );

  const refreshMe = useCallback(async () => {
    try {
      const u = await api<User>("api/me");
      setMe(u);
      const gs = await loadGroups();
      const inv = new URLSearchParams(location.search).get("invite");
      if (inv) {
        try {
          const d = await api<{ group_id: number }>("api/invites/accept", {
            method: "POST",
            body: JSON.stringify({ code: inv }),
          });
          history.replaceState(null, "", location.pathname);
          toast("초대 수락 완료");
          setGid(d.group_id);
          return;
        } catch (e) {
          toast(`초대 수락 실패: ${(e as Error).message}`);
        }
      }
      setGid((cur) => cur ?? gs[0]?.id ?? null);
    } catch {
      setMe(null);
    } finally {
      setLoadingMe(false);
    }
  }, [loadGroups, toast]);

  useEffect(() => {
    refreshMe();
  }, [refreshMe]);

  useEffect(() => {
    if (!me || !gid) return;
    loadGroupFull(gid).catch(() => {});
  }, [me, gid, loadGroupFull]);

  // Delta SSE stream (auto-updates without thundering polling)
  useEffect(() => {
    if (!me) return;
    const es = new EventSource("api/events");
    es.onopen = () => setSseConnected(true);
    es.onerror = () => setSseConnected(false);
    const onEvt = () => {
      if (gid) loadGroupFull(gid).catch(() => {});
    };
    es.addEventListener("message", onEvt);
    es.addEventListener("task", onEvt);
    es.addEventListener("workflow", onEvt);
    es.addEventListener("group", () => {
      loadGroups().catch(() => {});
      if (gid) loadGroupFull(gid).catch(() => {});
    });
    return () => es.close();
  }, [me, gid, loadGroups, loadGroupFull]);

  const handleLogin = async () => {
    try {
      setAuthErr("");
      await api("api/auth/login", {
        method: "POST",
        body: JSON.stringify({ username: username.trim(), password }),
      });
      await refreshMe();
    } catch (e) {
      setAuthErr((e as Error).message);
    }
  };

  const handleRegister = async () => {
    try {
      setAuthErr("");
      const d = await api<{ id: number; recovery_key?: string }>("api/auth/register", {
        method: "POST",
        body: JSON.stringify({ username: username.trim(), password, name: displayName.trim() }),
      });
      if (d.recovery_key) setNewRecKey(d.recovery_key);
      await handleLogin();
    } catch (e) {
      setAuthErr((e as Error).message);
    }
  };

  const handleReset = async () => {
    try {
      setAuthErr("");
      await api("api/auth/reset-password", {
        method: "POST",
        body: JSON.stringify({ username: username.trim(), code: resetCode.trim(), new_password: resetPw }),
      });
      setResetCode("");
      setResetPw("");
      setAuthErr("재설정 완료. 새 비밀번호로 로그인하세요.");
      toast("비밀번호 재설정 완료");
    } catch (e) {
      setAuthErr((e as Error).message);
    }
  };

  const handleCreateGroup = async () => {
    try {
      const d = await api<{ group: Group }>("api/groups", {
        method: "POST",
        body: JSON.stringify({
          name: ngName.trim() || "새 그룹",
          topology: ngTopo,
          visibility: ngVis,
          preset: ngTopo === "workflow" && ngPreset ? "research_team" : undefined,
        }),
      });
      setCreateGroupOpen(false);
      setNgName("");
      await loadGroups();
      setGid(d.group.id);
      setTab(ngTopo === "workflow" ? "workflow" : "feed");
      toast("그룹 생성 완료");
    } catch (e) {
      toast((e as Error).message);
    }
  };

  const activeWf = workflows.find((w) => w.id === activeWfId) || null;
  const myRole = groupDetail?.my_role;
  const canManage = myRole === "owner" || myRole === "admin";
  const canWrite = !!myRole && myRole !== "viewer";

  if (loadingMe) {
    return (
      <div className="flex min-h-screen items-center justify-center text-xs text-muted-foreground">
        불러오는 중...
      </div>
    );
  }

  if (!me) {
    return (
      <div className="flex min-h-screen items-center justify-center bg-background p-4">
        <Card className="w-full max-w-sm p-6 space-y-3">
          <div className="flex items-center justify-between">
            <div>
              <h1 className="text-lg font-bold tracking-tight">peerlink</h1>
              <p className="text-[11px] text-muted-foreground">에이전트 워크플로우 & 그룹 채널</p>
            </div>
            <Button variant="ghost" size="icon" onClick={() => setDark((d) => !d)}>
              {dark ? <Sun className="h-4 w-4" /> : <Moon className="h-4 w-4" />}
            </Button>
          </div>
          <div className="space-y-2">
            <Input placeholder="아이디" value={username} onChange={(e) => setUsername(e.target.value)} />
            <Input
              type="password"
              placeholder="비밀번호 (8자 이상)"
              value={password}
              onChange={(e) => setPassword(e.target.value)}
              onKeyDown={(e) => e.key === "Enter" && handleLogin()}
            />
            <Input placeholder="표시 이름 (가입 시)" value={displayName} onChange={(e) => setDisplayName(e.target.value)} />
          </div>
          <Button className="w-full" onClick={handleLogin}>로그인</Button>
          <div className="flex gap-2">
            <Button variant="outline" className="flex-1" onClick={handleRegister}>가입하기</Button>
            <Button variant="ghost" className="flex-1" onClick={() => setForgot((v) => !v)}>비밀번호 재설정</Button>
          </div>
          {forgot && (
            <div className="space-y-2 rounded border border-dashed p-3">
              <Input placeholder="재설정 코드 또는 자가 복구 키" value={resetCode} onChange={(e) => setResetCode(e.target.value)} />
              <Input type="password" placeholder="새 비밀번호 (8자 이상)" value={resetPw} onChange={(e) => setResetPw(e.target.value)} />
              <Button size="sm" className="w-full" onClick={handleReset}>비밀번호 교체</Button>
            </div>
          )}
          {authErr && <p className="text-xs font-medium">{authErr}</p>}
        </Card>
      </div>
    );
  }

  return (
    <div className="flex min-h-screen flex-col bg-background text-foreground">
      {/* Slim Monochrome Header */}
      <header className="sticky top-0 z-30 flex h-12 items-center gap-3 border-b bg-background/95 px-4 backdrop-blur">
        <span className="font-mono text-sm font-bold tracking-tight">peerlink</span>
        <Badge variant="outline">v{me.version || "0.3.0"}</Badge>
        <Badge variant={sseConnected ? "default" : "dashed"}>
          {sseConnected ? "LIVE" : "RECONNECT"}
        </Badge>
        <div className="flex-1" />
        <a href="connect" target="_blank" rel="noreferrer" className="text-xs text-muted-foreground hover:text-foreground">
          연결 안내
        </a>
        <Button variant="ghost" size="sm" onClick={() => setAccountOpen(true)}>
          <UserIcon className="h-3.5 w-3.5" /> @{me.username}
        </Button>
        <Button variant="ghost" size="icon" onClick={() => setDark((d) => !d)} aria-label="테마 전환">
          {dark ? <Sun className="h-3.5 w-3.5" /> : <Moon className="h-3.5 w-3.5" />}
        </Button>
        <Button variant="ghost" size="icon" onClick={async () => { await api("api/auth/logout", { method: "POST" }); location.reload(); }} aria-label="로그아웃">
          <LogOut className="h-3.5 w-3.5" />
        </Button>
      </header>

      <div className="mx-auto flex w-full max-w-[1440px] flex-1 flex-col md:flex-row">
        {/* Sidebar */}
        <aside className="w-full shrink-0 border-b p-3 md:w-60 md:border-b-0 md:border-r">
          <div className="mb-2 flex items-center justify-between">
            <span className="text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">그룹</span>
            <Button variant="outline" size="sm" onClick={() => setCreateGroupOpen(true)}>
              <Plus className="h-3 w-3" /> 생성
            </Button>
          </div>
          <div className="space-y-1">
            {groups.map((g) => (
              <button
                key={g.id}
                onClick={() => {
                  setGid(g.id);
                  if (g.topology === "workflow") setTab("workflow");
                }}
                className={`w-full rounded-md border px-2.5 py-2 text-left text-xs transition-colors ${
                  g.id === gid ? "border-foreground bg-foreground text-background" : "border-transparent hover:bg-accent"
                }`}
              >
                <div className="flex items-center justify-between gap-1">
                  <span className="truncate font-semibold">#{g.id} {g.name}</span>
                </div>
                <div className={`mt-1 flex items-center gap-1.5 text-[10px] ${g.id === gid ? "text-background/75" : "text-muted-foreground"}`}>
                  <span>{g.topology}</span>
                  <span>·</span>
                  <span>{g.visibility}</span>
                  {g.my_role && <><span>·</span><span>{g.my_role}</span></>}
                </div>
              </button>
            ))}
          </div>
          <div className="mt-4 space-y-1.5 border-t pt-3">
            <Label>초대 코드 수락</Label>
            <div className="flex gap-1.5">
              <Input placeholder="코드 입력" value={inviteCode} onChange={(e) => setInviteCode(e.target.value)} />
              <Button variant="outline" size="sm" onClick={async () => {
                try {
                  const d = await api<{ group_id: number }>("api/invites/accept", { method: "POST", body: JSON.stringify({ code: inviteCode.trim() }) });
                  setInviteCode(""); await loadGroups(); setGid(d.group_id); toast("초대 수락 완료");
                } catch (e) { toast((e as Error).message); }
              }}>수락</Button>
            </div>
          </div>
        </aside>

        {/* Main Workspace */}
        <main className="min-w-0 flex-1 p-4 space-y-4">
          {!groupDetail ? (
            <Card className="p-10 text-center text-xs text-muted-foreground">왼쪽에서 그룹을 선택하세요.</Card>
          ) : (
            <>
              <div className="flex flex-wrap items-center justify-between gap-3">
                <div>
                  <h1 className="text-lg font-bold tracking-tight">
                    #{groupDetail.group.id} {groupDetail.group.name}
                  </h1>
                  <div className="mt-0.5 flex flex-wrap items-center gap-1.5 text-[11px] text-muted-foreground">
                    <Badge variant="outline">{groupDetail.group.topology}</Badge>
                    <Badge variant="muted">{groupDetail.group.visibility}</Badge>
                    <span>에이전트 {groupDetail.agents.length}</span>
                    <span>·</span>
                    <span>멤버 {groupDetail.members.length}</span>
                    <span>·</span>
                    <span>메시지 {groupDetail.message_count}</span>
                    <span>·</span>
                    <span>열린 작업 {tasks.length}</span>
                  </div>
                </div>
                <div className="flex items-center gap-1 rounded-md border p-1">
                  <Button variant={tab === "workflow" ? "default" : "ghost"} size="sm" onClick={() => setTab("workflow")}>
                    <GitBranch className="h-3.5 w-3.5" /> 워크플로우
                  </Button>
                  <Button variant={tab === "feed" ? "default" : "ghost"} size="sm" onClick={() => setTab("feed")}>
                    <MessageSquare className="h-3.5 w-3.5" /> 소통 피드
                  </Button>
                  <Button variant={tab === "settings" ? "default" : "ghost"} size="sm" onClick={() => setTab("settings")}>
                    <Settings className="h-3.5 w-3.5" /> 설정 · 관리
                  </Button>
                </div>
              </div>

              {tab === "workflow" && (
                <WorkflowCanvas
                  gid={groupDetail.group.id}
                  agents={groupDetail.agents}
                  canManage={canManage}
                  workflows={workflows}
                  activeWf={activeWf}
                  activeRun={activeRun}
                  runs={runs}
                  auditLog={auditLog}
                  onSelectWf={(wid) => setActiveWfId(wid)}
                  onSelectRun={(rid) => setActiveRunId(rid)}
                  onReload={() => loadGroupFull(groupDetail.group.id)}
                  toast={toast}
                />
              )}

              {tab === "feed" && (
                <FeedConsole
                  gid={groupDetail.group.id}
                  agents={groupDetail.agents}
                  messages={messages}
                  totalCount={msgTotal}
                  canWrite={canWrite}
                  onReload={(opts) => loadGroupFull(groupDetail.group.id, opts)}
                  toast={toast}
                />
              )}

              {tab === "settings" && (
                <GroupAdminView
                  group={groupDetail.group}
                  myRole={myRole}
                  publicUrl={groupDetail.public_url}
                  agents={groupDetail.agents}
                  members={groupDetail.members}
                  links={groupDetail.links}
                  tasks={tasks}
                  onReload={() => loadGroupFull(groupDetail.group.id)}
                  onDeletedGroup={async () => {
                    const gs = await loadGroups();
                    setGid(gs[0]?.id ?? null);
                  }}
                  toast={toast}
                />
              )}
            </>
          )}
        </main>
      </div>

      {/* Create Group Modal */}
      <Modal open={createGroupOpen} onClose={() => setCreateGroupOpen(false)} title="새 그룹 생성">
        <div className="space-y-3">
          <div>
            <Label>그룹 이름</Label>
            <Input value={ngName} onChange={(e) => setNgName(e.target.value)} placeholder="예: AI 연구팀" />
          </div>
          <div className="grid grid-cols-2 gap-2">
            <div>
              <Label>모드</Label>
              <Select className="w-full" value={ngTopo} onChange={(e) => setNgTopo(e.target.value as Group["topology"])}>
                <option value="workflow">노드 워크플로우</option>
                <option value="lead">오케스트레이션 (lead)</option>
                <option value="mesh">수평 (mesh)</option>
              </Select>
            </div>
            <div>
              <Label>공개 범위</Label>
              <Select className="w-full" value={ngVis} onChange={(e) => setNgVis(e.target.value as Group["visibility"])}>
                <option value="private">비공개</option>
                <option value="members">링크 그룹까지</option>
                <option value="public">공개</option>
              </Select>
            </div>
          </div>
          {ngTopo === "workflow" && (
            <label className="flex items-center gap-2 text-xs">
              <input type="checkbox" checked={ngPreset} onChange={(e) => setNgPreset(e.target.checked)} />
              <Shield className="h-3.5 w-3.5" /> 연구·엔지니어링 팀 기본 노드 구성 포함
            </label>
          )}
          <Button className="w-full" onClick={handleCreateGroup}>그룹 생성</Button>
        </div>
      </Modal>

      {/* One-time Recovery Key Modal after Signup */}
      <Modal
        open={!!newRecKey}
        onClose={() => setNewRecKey("")}
        title="자가 복구 키를 안전한 곳에 보관하세요"
        description="비밀번호를 잊었을 때 서버 SSH 접속 없이 이 키로 직접 재설정할 수 있습니다. 지금 1회만 표시됩니다."
      >
        <div className="rounded border bg-secondary p-3 text-center font-mono text-sm font-bold tracking-wider">
          {newRecKey}
        </div>
        <div className="mt-3 flex gap-2">
          <Button variant="outline" className="flex-1" onClick={() => { navigator.clipboard.writeText(newRecKey); toast("복구 키 복사됨"); }}>복사</Button>
          <Button className="flex-1" onClick={() => setNewRecKey("")}>확인</Button>
        </div>
      </Modal>

      <AccountModal
        open={accountOpen}
        onClose={() => setAccountOpen(false)}
        user={me}
        onRefreshMe={refreshMe}
        toast={toast}
      />

      {toastMsg && (
        <div className="fixed bottom-5 left-1/2 z-50 -translate-x-1/2 rounded-full border bg-foreground px-4 py-2 text-xs font-medium text-background shadow-lg">
          {toastMsg}
        </div>
      )}
    </div>
  );
}
export default App;
