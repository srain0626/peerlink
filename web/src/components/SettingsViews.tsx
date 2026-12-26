import React, { useEffect, useState } from "react";
import {
  Copy,
  Download,
  KeyRound,
  RefreshCw,
  Trash2,
  UserMinus,
} from "lucide-react";
import {
  agentSnippet,
  api,
  type Agent,
  type Group,
  type GroupLink,
  type Member,
  type TaskItem,
  type User,
} from "@/lib/api";
import { Badge, Button, Card, Input, Label, Modal, Select, Separator } from "@/components/ui/primitives";
import { fmtTime, shortTime } from "@/lib/utils";

interface InviteItem {
  id: number;
  role: string;
  expires: number;
  max_uses: number;
  uses: number;
  revoked: number;
  active: boolean;
  label?: string;
}

export function GroupAdminView({
  group,
  myRole,
  publicUrl,
  agents,
  members,
  links,
  tasks,
  onReload,
  onDeletedGroup,
  toast,
}: {
  group: Group;
  myRole?: string | null;
  publicUrl: string;
  agents: Agent[];
  members: Member[];
  links: GroupLink[];
  tasks: TaskItem[];
  onReload: () => Promise<void>;
  onDeletedGroup: () => Promise<void>;
  toast: (t: string) => void;
}) {
  const canManage = myRole === "owner" || myRole === "admin";
  const isOwner = myRole === "owner";
  const [gName, setGName] = useState(group.name);
  const [gDesc, setGDesc] = useState(group.description || "");
  const [gTopo, setGTopo] = useState(group.topology);
  const [gVis, setGVis] = useState(group.visibility);
  const [gLead, setGLead] = useState<string>(group.lead_agent_id ? String(group.lead_agent_id) : "");
  const [aName, setAName] = useState("");
  const [aKind, setAKind] = useState("http");
  const [snippet, setSnippet] = useState<{ name: string; text: string } | null>(null);
  const [delAgent, setDelAgent] = useState<Agent | null>(null);
  const [delAgentConfirm, setDelAgentConfirm] = useState("");
  const [delGroupOpen, setDelGroupOpen] = useState(false);
  const [delGroupConfirm, setDelGroupConfirm] = useState("");
  const [invites, setInvites] = useState<InviteItem[]>([]);
  const [invRole, setInvRole] = useState("member");
  const [newInviteLink, setNewInviteLink] = useState("");
  const [otherGid, setOtherGid] = useState("");

  useEffect(() => {
    setGName(group.name);
    setGDesc(group.description || "");
    setGTopo(group.topology);
    setGVis(group.visibility);
    setGLead(group.lead_agent_id ? String(group.lead_agent_id) : "");
    if (canManage) {
      api<{ invites: InviteItem[] }>(`api/groups/${group.id}/invites`)
        .then((d) => setInvites(d.invites))
        .catch(() => {});
    }
  }, [group.id, group.name, group.topology, group.visibility, group.lead_agent_id, canManage]);

  const saveGroup = async () => {
    try {
      await api(`api/groups/${group.id}`, {
        method: "PATCH",
        body: JSON.stringify({
          name: gName.trim(),
          description: gDesc.trim(),
          topology: gTopo,
          visibility: gVis,
          lead_agent_id: gLead ? Number(gLead) : null,
        }),
      });
      toast("그룹 설정 저장 완료");
      await onReload();
    } catch (e) {
      toast((e as Error).message);
    }
  };

  const addAgent = async () => {
    try {
      const d = await api<{ agent: { token: string; name: string; kind: string } }>(
        `api/groups/${group.id}/agents`,
        { method: "POST", body: JSON.stringify({ name: aName.trim(), kind: aKind }) }
      );
      setSnippet({ name: d.agent.name, text: agentSnippet(publicUrl, aKind, d.agent.name, d.agent.token) });
      setAName("");
      await onReload();
      toast(`에이전트 '${d.agent.name}' 추가 완료`);
    } catch (e) {
      toast((e as Error).message);
    }
  };

  const rotateToken = async (a: Agent) => {
    try {
      const d = await api<{ agent: { token: string; name: string; kind: string } }>(
        `api/groups/${group.id}/agents/${a.id}/rotate-token`,
        { method: "POST", body: "{}" }
      );
      setSnippet({ name: `${d.agent.name} (재발급)`, text: agentSnippet(publicUrl, d.agent.kind, d.agent.name, d.agent.token) });
      toast(`'${a.name}' 토큰 재발급 완료 (기존 토큰 즉시 폐기)`);
    } catch (e) {
      toast((e as Error).message);
    }
  };

  const toggleAgent = async (a: Agent) => {
    try {
      await api(`api/groups/${group.id}/agents/${a.id}`, {
        method: "PATCH",
        body: JSON.stringify({ enabled: !a.enabled }),
      });
      await onReload();
    } catch (e) {
      toast((e as Error).message);
    }
  };

  const confirmDeleteAgent = async () => {
    if (!delAgent) return;
    try {
      await api(`api/groups/${group.id}/agents/${delAgent.id}`, { method: "DELETE" });
      toast(`에이전트 '${delAgent.name}' 삭제 완료`);
      setDelAgent(null);
      setDelAgentConfirm("");
      await onReload();
    } catch (e) {
      toast((e as Error).message);
    }
  };

  const exportGroup = () => {
    window.open(`api/groups/${group.id}/export`, "_blank");
  };

  const confirmDeleteGroup = async () => {
    try {
      await api(`api/groups/${group.id}`, {
        method: "DELETE",
        body: JSON.stringify({ confirm_name: delGroupConfirm.trim() }),
      });
      setDelGroupOpen(false);
      setDelGroupConfirm("");
      toast(`그룹 '${group.name}' 삭제 완료`);
      await onDeletedGroup();
    } catch (e) {
      toast((e as Error).message);
    }
  };

  return (
    <div className="space-y-4">
      {/* Group Config */}
      <Card className="p-4 space-y-3">
        <div className="flex items-center justify-between">
          <h3 className="text-sm font-semibold">그룹 설정</h3>
          {canManage && (
            <Button variant="outline" size="sm" onClick={exportGroup}>
              <Download className="h-3.5 w-3.5" /> JSON 내보내기
            </Button>
          )}
        </div>
        <div className="grid gap-3 md:grid-cols-2">
          <div>
            <Label>그룹 이름</Label>
            <Input value={gName} disabled={!canManage} onChange={(e) => setGName(e.target.value)} />
          </div>
          <div>
            <Label>설명</Label>
            <Input value={gDesc} disabled={!canManage} onChange={(e) => setGDesc(e.target.value)} />
          </div>
          <div>
            <Label>통신 구조 (모드)</Label>
            <Select className="w-full" value={gTopo} disabled={!canManage} onChange={(e) => setGTopo(e.target.value as Group["topology"])}>
              <option value="mesh">수평 (mesh)</option>
              <option value="lead">오케스트레이션 (lead)</option>
              <option value="workflow">노드 워크플로우 (workflow)</option>
            </Select>
          </div>
          <div>
            <Label>공개 범위</Label>
            <Select className="w-full" value={gVis} disabled={!canManage} onChange={(e) => setGVis(e.target.value as Group["visibility"])}>
              <option value="private">비공개</option>
              <option value="members">링크 그룹까지</option>
              <option value="public">공개</option>
            </Select>
          </div>
          {gTopo === "lead" && (
            <div>
              <Label>대표 에이전트 (lead)</Label>
              <Select className="w-full" value={gLead} disabled={!canManage} onChange={(e) => setGLead(e.target.value)}>
                <option value="">(없음)</option>
                {agents.map((a) => (
                  <option key={a.id} value={a.id}>{a.name}</option>
                ))}
              </Select>
            </div>
          )}
        </div>
        {canManage && <Button onClick={saveGroup}>설정 저장</Button>}
      </Card>

      {/* Agents */}
      <Card className="p-4 space-y-3">
        <h3 className="text-sm font-semibold">에이전트 ({agents.length})</h3>
        <div className="divide-y">
          {agents.map((a) => (
            <div key={a.id} className="flex flex-wrap items-center justify-between gap-2 py-2.5 text-xs">
              <div className="flex items-center gap-2 min-w-0">
                <span className={`h-2 w-2 rounded-full ${a.online ? "bg-foreground" : "border border-muted-foreground"}`} />
                <span className="font-mono font-semibold">{a.name}</span>
                <Badge variant="outline">{a.kind}</Badge>
                <Badge variant={a.idle?.state === "BUSY" ? "default" : "secondary"}>
                  {a.enabled ? (a.idle?.state || "IDLE") : "DISABLED"}
                </Badge>
                {a.idle?.duplicate_assigned && (
                  <Badge variant="dashed">중복 {a.idle.assigned_nodes.length}노드</Badge>
                )}
                {a.is_default && <Badge variant="muted">기본</Badge>}
                <span className="text-[10px] text-muted-foreground">
                  {a.online ? "온라인" : shortTime(a.last_seen)}
                </span>
              </div>
              {canManage && (
                <div className="flex items-center gap-1.5">
                  <Button variant="outline" size="sm" onClick={() => toggleAgent(a)}>
                    {a.enabled ? "일시중지" : "활성화"}
                  </Button>
                  {a.can_rotate && (
                    <Button variant="outline" size="sm" onClick={() => rotateToken(a)}>
                      <RefreshCw className="h-3 w-3" /> 토큰 회전
                    </Button>
                  )}
                  {a.can_delete && (
                    <Button
                      variant="outline"
                      size="sm"
                      onClick={() => {
                        setDelAgent(a);
                        setDelAgentConfirm("");
                      }}
                    >
                      <Trash2 className="h-3 w-3" /> 삭제
                    </Button>
                  )}
                </div>
              )}
            </div>
          ))}
        </div>
        {myRole && myRole !== "viewer" && (
          <div className="flex flex-wrap gap-2 pt-2">
            <Input className="max-w-[180px]" placeholder="에이전트 이름" value={aName} onChange={(e) => setAName(e.target.value)} />
            <Select value={aKind} onChange={(e) => setAKind(e.target.value)}>
              <option value="http">HTTP API</option>
              <option value="mcp">MCP</option>
              <option value="a2a">A2A</option>
              <option value="openai">OpenAI 호환</option>
              <option value="claude">Claude 호환</option>
              <option value="acp">ACP</option>
              <option value="qwen">Qwen 로컬</option>
            </Select>
            <Button onClick={addAgent}>에이전트 추가</Button>
          </div>
        )}
        {snippet && (
          <div className="rounded border bg-secondary/50 p-3">
            <div className="mb-1.5 flex items-center justify-between text-xs font-medium">
              <span>{snippet.name} 연결 설정 (지금 1회만 표시)</span>
              <Button size="sm" variant="outline" onClick={() => { navigator.clipboard.writeText(snippet.text); toast("복사됨"); }}>
                <Copy className="h-3 w-3" /> 복사
              </Button>
            </div>
            <pre className="overflow-x-auto whitespace-pre-wrap font-mono text-[11px]">{snippet.text}</pre>
          </div>
        )}
      </Card>

      {/* Members & Invites */}
      <div className="grid gap-4 md:grid-cols-2">
        <Card className="p-4 space-y-3">
          <h3 className="text-sm font-semibold">멤버 ({members.length})</h3>
          <div className="divide-y">
            {members.map((m) => (
              <div key={m.id} className="flex items-center justify-between gap-2 py-2 text-xs">
                <div>
                  <span className="font-semibold">{m.name}</span>{" "}
                  <span className="font-mono text-muted-foreground">@{m.username}</span>
                </div>
                <div className="flex items-center gap-1.5">
                  {canManage && m.role !== "owner" ? (
                    <Select
                      value={m.role}
                      onChange={async (e) => {
                        try {
                          await api(`api/groups/${group.id}/members/${m.id}`, {
                            method: "PATCH",
                            body: JSON.stringify({ role: e.target.value }),
                          });
                          toast("역할 변경 완료");
                          await onReload();
                        } catch (err) {
                          toast((err as Error).message);
                        }
                      }}
                    >
                      <option value="admin">admin</option>
                      <option value="member">member</option>
                      <option value="viewer">viewer</option>
                    </Select>
                  ) : (
                    <Badge variant="outline">{m.role}</Badge>
                  )}
                  {isOwner && m.role !== "owner" && (
                    <Button
                      size="sm"
                      variant="outline"
                      onClick={async () => {
                        try {
                          await api(`api/groups/${group.id}/transfer-ownership`, {
                            method: "POST",
                            body: JSON.stringify({ target_user_id: m.id }),
                          });
                          toast("소유권 이전 완료");
                          await onReload();
                        } catch (err) {
                          toast((err as Error).message);
                        }
                      }}
                    >
                      이전
                    </Button>
                  )}
                  {canManage && m.role !== "owner" && (
                    <Button
                      size="sm"
                      variant="ghost"
                      onClick={async () => {
                        try {
                          await api(`api/groups/${group.id}/members/${m.id}`, { method: "DELETE" });
                          toast("멤버 제거 완료");
                          await onReload();
                        } catch (err) {
                          toast((err as Error).message);
                        }
                      }}
                    >
                      <UserMinus className="h-3.5 w-3.5" />
                    </Button>
                  )}
                </div>
              </div>
            ))}
          </div>
        </Card>

        <Card className="p-4 space-y-3">
          <h3 className="text-sm font-semibold">초대 코드 & 그룹 링크</h3>
          {canManage && (
            <div className="flex flex-wrap gap-2">
              <Select value={invRole} onChange={(e) => setInvRole(e.target.value)}>
                <option value="member">member</option>
                <option value="viewer">viewer (읽기전용)</option>
                <option value="admin">admin</option>
              </Select>
              <Button
                onClick={async () => {
                  try {
                    const d = await api<{ code: string }>(`api/groups/${group.id}/invites`, {
                      method: "POST",
                      body: JSON.stringify({ role: invRole, ttl_days: 7, max_uses: 1 }),
                    });
                    const link = `${location.origin}${location.pathname}?invite=${d.code}`;
                    setNewInviteLink(link);
                    const lst = await api<{ invites: InviteItem[] }>(`api/groups/${group.id}/invites`);
                    setInvites(lst.invites);
                  } catch (e) {
                    toast((e as Error).message);
                  }
                }}
              >
                초대 발급
              </Button>
            </div>
          )}
          {newInviteLink && (
            <div className="flex items-center gap-2 rounded border bg-secondary/40 p-2 font-mono text-[10px]">
              <span className="truncate flex-1">{newInviteLink}</span>
              <Button size="sm" variant="outline" onClick={() => { navigator.clipboard.writeText(newInviteLink); toast("링크 복사됨"); }}>
                복사
              </Button>
            </div>
          )}
          <div className="space-y-1">
            {invites.slice(0, 5).map((inv) => (
              <div key={inv.id} className="flex items-center justify-between text-[11px]">
                <span className="font-mono">
                  #{inv.id} {inv.role} ({inv.uses}/{inv.max_uses}) {inv.active ? "활성" : inv.revoked ? "폐기" : "만료"}
                </span>
                {canManage && inv.active && (
                  <Button
                    size="sm"
                    variant="ghost"
                    onClick={async () => {
                      await api(`api/groups/${group.id}/invites/${inv.id}`, { method: "DELETE" });
                      const lst = await api<{ invites: InviteItem[] }>(`api/groups/${group.id}/invites`);
                      setInvites(lst.invites);
                    }}
                  >
                    폐기
                  </Button>
                )}
              </div>
            ))}
          </div>
          <Separator />
          <div className="space-y-1.5">
            {links.map((l) => (
              <div key={l.id} className="flex items-center justify-between text-xs">
                <span>그룹 {l.group_a} ↔ {l.group_b}</span>
                <div className="flex items-center gap-1">
                  <Badge variant="outline">{l.state}</Badge>
                  {canManage && l.state === "pending" && (
                    <Button size="sm" variant="outline" onClick={async () => { await api(`api/links/${l.id}/approve`, { method: "POST" }); await onReload(); }}>승인</Button>
                  )}
                  {canManage && l.state !== "closed" && (
                    <Button size="sm" variant="ghost" onClick={async () => { await api(`api/links/${l.id}/close`, { method: "POST" }); await onReload(); }}>종료</Button>
                  )}
                </div>
              </div>
            ))}
            {canManage && (
              <div className="flex gap-2 pt-1">
                <Input placeholder="상대 그룹 id" value={otherGid} onChange={(e) => setOtherGid(e.target.value)} />
                <Button variant="outline" onClick={async () => {
                  try {
                    await api(`api/groups/${group.id}/links`, { method: "POST", body: JSON.stringify({ other_group_id: Number(otherGid) }) });
                    setOtherGid(""); await onReload(); toast("링크 요청 완료");
                  } catch (e) { toast((e as Error).message); }
                }}>요청</Button>
              </div>
            )}
          </div>
        </Card>
      </div>

      {/* Open Tasks Control */}
      <Card className="p-4 space-y-2">
        <h3 className="text-sm font-semibold">열린 작업 큐 ({tasks.length})</h3>
        {tasks.length === 0 ? (
          <div className="text-xs text-muted-foreground">열린 작업이 없습니다.</div>
        ) : (
          <div className="divide-y">
            {tasks.map((t) => (
              <div key={t.id} className="flex flex-wrap items-center justify-between gap-2 py-2 text-xs">
                <div className="flex items-center gap-2">
                  <span className="font-mono font-semibold">#{t.message_id}</span>
                  <span>{t.assigner} → <b>{t.assignee}</b></span>
                  <Badge variant={t.stale ? "default" : "outline"}>{t.stale ? "STALE" : t.state}</Badge>
                  {t.node_key && <Badge variant="muted">@{t.node_key}</Badge>}
                </div>
                {canManage && (
                  <Button
                    size="sm"
                    variant="outline"
                    onClick={async () => {
                      await api(`api/groups/${group.id}/tasks/${t.message_id}/cancel`, { method: "POST", body: "{}" });
                      toast(`작업 #${t.message_id} 취소됨`);
                      await onReload();
                    }}
                  >
                    강제 취소
                  </Button>
                )}
              </div>
            ))}
          </div>
        )}
      </Card>

      {/* Danger Zone: Group Delete */}
      {isOwner && group.id !== 1 && (
        <Card className="border-foreground p-4">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div>
              <h3 className="text-sm font-semibold">그룹 삭제</h3>
              <p className="text-xs text-muted-foreground">소속 에이전트 토큰·워크플로우·메시지가 원자적으로 영구 삭제됩니다.</p>
            </div>
            <Button variant="destructive" onClick={() => { setDelGroupOpen(true); setDelGroupConfirm(""); }}>
              <Trash2 className="h-3.5 w-3.5" /> 그룹 영구 삭제
            </Button>
          </div>
        </Card>
      )}

      {/* Delete Agent Modal */}
      <Modal open={!!delAgent} onClose={() => setDelAgent(null)} title="에이전트 삭제" description={`확인하려면 '${delAgent?.name}'을 그대로 입력하세요.`}>
        <Input value={delAgentConfirm} onChange={(e) => setDelAgentConfirm(e.target.value)} placeholder={delAgent?.name} />
        <div className="mt-3 flex gap-2">
          <Button variant="outline" className="flex-1" onClick={() => setDelAgent(null)}>취소</Button>
          <Button variant="destructive" className="flex-1" disabled={delAgentConfirm.trim() !== delAgent?.name} onClick={confirmDeleteAgent}>삭제</Button>
        </div>
      </Modal>

      {/* Delete Group Modal */}
      <Modal open={delGroupOpen} onClose={() => setDelGroupOpen(false)} title="그룹 영구 삭제" description={`삭제 전 필요하면 JSON 내보내기를 먼저 받으세요. 확인하려면 그룹 이름 '${group.name}'을 입력하세요.`}>
        <Input value={delGroupConfirm} onChange={(e) => setDelGroupConfirm(e.target.value)} placeholder={group.name} />
        <div className="mt-3 flex gap-2">
          <Button variant="outline" className="flex-1" onClick={() => setDelGroupOpen(false)}>취소</Button>
          <Button variant="destructive" className="flex-1" disabled={delGroupConfirm.trim() !== group.name} onClick={confirmDeleteGroup}>영구 삭제</Button>
        </div>
      </Modal>
    </div>
  );
}

export function AccountModal({
  open,
  onClose,
  user,
  onRefreshMe,
  toast,
}: {
  open: boolean;
  onClose: () => void;
  user: User;
  onRefreshMe: () => Promise<void>;
  toast: (t: string) => void;
}) {
  const [name, setName] = useState(user.name);
  const [curPw, setCurPw] = useState("");
  const [newPw, setNewPw] = useState("");
  const [recKey, setRecKey] = useState("");
  const [sessions, setSessions] = useState<{ id: string; current: boolean; user_agent: string; created?: string }[]>([]);
  const [adminUsers, setAdminUsers] = useState<{ id: number; username: string; name: string }[]>([]);
  const [resetTarget, setResetTarget] = useState("");
  const [issuedCode, setIssuedCode] = useState("");

  useEffect(() => {
    if (!open) return;
    setName(user.name);
    api<{ sessions: typeof sessions }>("api/auth/sessions").then((d) => setSessions(d.sessions)).catch(() => {});
    if (user.is_system_admin) {
      api<{ users: typeof adminUsers }>("api/admin/users").then((d) => setAdminUsers(d.users)).catch(() => {});
    }
  }, [open, user.name, user.is_system_admin]);

  return (
    <Modal open={open} onClose={onClose} title="계정 · 보안 · 비밀번호 관리" wide>
      <div className="space-y-4">
        <div className="flex gap-2">
          <Input value={name} onChange={(e) => setName(e.target.value)} placeholder="표시 이름" />
          <Button variant="outline" onClick={async () => {
            await api("api/me", { method: "PATCH", body: JSON.stringify({ name }) });
            await onRefreshMe(); toast("이름 변경 완료");
          }}>저장</Button>
        </div>
        <Separator />
        <div className="grid gap-2 sm:grid-cols-3">
          <Input type="password" value={curPw} onChange={(e) => setCurPw(e.target.value)} placeholder="현재 비밀번호" />
          <Input type="password" value={newPw} onChange={(e) => setNewPw(e.target.value)} placeholder="새 비밀번호 (8자+)" />
          <Button onClick={async () => {
            try {
              await api("api/auth/change-password", { method: "POST", body: JSON.stringify({ current_password: curPw, new_password: newPw }) });
              setCurPw(""); setNewPw(""); toast("비밀번호 변경 완료 (다른 기기 로그아웃)");
            } catch (e) { toast((e as Error).message); }
          }}>비밀번호 변경</Button>
        </div>
        <div className="space-y-2 rounded border p-3">
          <div className="flex items-center justify-between gap-2 text-xs">
            <span className="flex items-center gap-1.5 font-medium"><KeyRound className="h-3.5 w-3.5" /> 자가 복구 키 (SSH 없이 비밀번호 재설정)</span>
            <Button size="sm" variant="outline" onClick={async () => {
              const d = await api<{ recovery_key: string }>("api/auth/recovery-key", { method: "POST", body: "{}" });
              setRecKey(d.recovery_key); toast("새 복구 키 발급 완료");
            }}>복구 키 재발급</Button>
          </div>
          {recKey && (
            <div className="flex items-center gap-2 rounded bg-secondary p-2 font-mono text-xs">
              <span className="flex-1">{recKey}</span>
              <Button size="sm" variant="outline" onClick={() => { navigator.clipboard.writeText(recKey); toast("복사됨"); }}>복사</Button>
            </div>
          )}
        </div>
        <div className="space-y-1.5">
          <Label>활성 세션 ({sessions.length})</Label>
          {sessions.map((s) => (
            <div key={s.id} className="flex items-center justify-between rounded border px-2.5 py-1.5 text-[11px]">
              <span className="truncate font-mono">{s.id} {s.current ? "(현재 기기)" : ""} · {fmtTime(s.created)}</span>
              {!s.current && (
                <Button size="sm" variant="ghost" onClick={async () => {
                  await api(`api/auth/sessions/${s.id}`, { method: "DELETE" });
                  setSessions((prev) => prev.filter((x) => x.id !== s.id));
                  toast("세션 강제 종료됨");
                }}>종료</Button>
              )}
            </div>
          ))}
        </div>
        {user.is_system_admin && (
          <>
            <Separator />
            <div className="space-y-2">
              <Label>시스템 관리자: 비밀번호 재설정 코드 웹 발급</Label>
              <div className="flex gap-2">
                <Select className="flex-1" value={resetTarget} onChange={(e) => setResetTarget(e.target.value)}>
                  <option value="">사용자 선택...</option>
                  {adminUsers.map((u) => (
                    <option key={u.id} value={u.username}>@{u.username} ({u.name})</option>
                  ))}
                </Select>
                <Button
                  disabled={!resetTarget}
                  onClick={async () => {
                    try {
                      const d = await api<{ reset_code: string }>("api/admin/password-reset-code", {
                        method: "POST",
                        body: JSON.stringify({ username: resetTarget }),
                      });
                      setIssuedCode(d.reset_code);
                    } catch (e) { toast((e as Error).message); }
                  }}
                >
                  코드 발급
                </Button>
              </div>
              {issuedCode && (
                <div className="flex items-center gap-2 rounded border bg-secondary p-2 font-mono text-xs">
                  <span className="flex-1">{resetTarget}: {issuedCode} (30분 유효, 1회용)</span>
                  <Button size="sm" variant="outline" onClick={() => { navigator.clipboard.writeText(issuedCode); toast("복사됨"); }}>복사</Button>
                </div>
              )}
            </div>
          </>
        )}
      </div>
    </Modal>
  );
}
