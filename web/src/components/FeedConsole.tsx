import React, { useState } from "react";
import { Check, MessageSquare, Search, Send, X } from "lucide-react";
import { api, type Agent, type Message } from "@/lib/api";
import { Badge, Button, Card, Input, Modal, Select, Textarea } from "@/components/ui/primitives";
import { fmtTime } from "@/lib/utils";

interface Props {
  gid: number;
  agents: Agent[];
  messages: Message[];
  totalCount: number;
  canWrite: boolean;
  onReload: (opts?: { q?: string; beforeId?: number }) => Promise<void>;
  toast: (t: string) => void;
}

function renderPL(body: string) {
  if (/^PL[123]\s/.test(body)) {
    return (
      <div className="mt-1.5 rounded border bg-secondary/40 p-2 font-mono text-[11px] leading-relaxed">
        {body.split("\n").map((ln, i) => {
          const m = ln.match(/^([A-Za-z_]+):(.*)$/);
          if (m) {
            return (
              <div key={i}>
                <span className="font-semibold text-foreground">{m[1]}:</span>
                <span className="text-muted-foreground">{m[2]}</span>
              </div>
            );
          }
          return (
            <div key={i} className={i === 0 ? "font-semibold" : "text-muted-foreground"}>
              {ln}
            </div>
          );
        })}
      </div>
    );
  }
  return <div className="mt-1 whitespace-pre-wrap text-xs leading-relaxed">{body}</div>;
}

export function FeedConsole({ gid, agents, messages, totalCount, canWrite, onReload, toast }: Props) {
  const [search, setSearch] = useState("");
  const [to, setTo] = useState(agents[0]?.name || "");
  const [kind, setKind] = useState("say");
  const [body, setBody] = useState("");
  const [thread, setThread] = useState<Message[] | null>(null);

  const sendHuman = async (target?: string, replyTo?: number, text?: string, msgKind?: string) => {
    const recipient = target || to || agents[0]?.name;
    const msgBody = (text ?? body).trim();
    if (!recipient || !msgBody) return;
    try {
      await api(`api/groups/${gid}/messages`, {
        method: "POST",
        body: JSON.stringify({ to: recipient, kind: msgKind || kind, body: msgBody, reply_to: replyTo }),
      });
      if (text === undefined) setBody("");
      toast("메시지 전송 완료");
      await onReload({ q: search });
    } catch (e) {
      toast((e as Error).message);
    }
  };

  const openThread = async (mid: number) => {
    try {
      const d = await api<{ messages: Message[] }>(`api/groups/${gid}/messages?thread_id=${mid}&limit=100`);
      setThread(d.messages);
    } catch (e) {
      toast((e as Error).message);
    }
  };

  const plWarnings = (m: Message): string[] => {
    try {
      return (JSON.parse(m.meta || "{}").pl_warnings as string[]) || [];
    } catch {
      return [];
    }
  };

  const oldestId = messages.length > 0 ? messages[0].id : undefined;

  return (
    <div className="space-y-3">
      {/* Search + Pagination Header */}
      <Card className="flex flex-wrap items-center gap-2 p-2.5">
        <div className="relative flex-1 min-w-[180px]">
          <Search className="pointer-events-none absolute left-2.5 top-2 h-3.5 w-3.5 text-muted-foreground" />
          <Input
            className="pl-8"
            placeholder="본문 · 발신자 · 수신자 · kind 검색"
            value={search}
            onChange={(e) => {
              setSearch(e.target.value);
              onReload({ q: e.target.value });
            }}
          />
        </div>
        <span className="font-mono text-[11px] text-muted-foreground tabular-nums">
          {messages.length} / {totalCount}
        </span>
        {oldestId && oldestId > 1 && (
          <Button variant="outline" size="sm" onClick={() => onReload({ q: search, beforeId: oldestId })}>
            이전 메시지
          </Button>
        )}
      </Card>

      {/* Feed List */}
      <Card className="max-h-[560px] space-y-2 overflow-y-auto p-3">
        {messages.length === 0 ? (
          <div className="py-10 text-center text-xs text-muted-foreground">표시할 메시지가 없습니다.</div>
        ) : (
          messages.map((m) => {
            const warns = plWarnings(m);
            const hasDec = /(^|\n)DEC:/.test(m.body);
            return (
              <div key={m.id} className="rounded-md border bg-card p-2.5">
                <div className="flex flex-wrap items-center gap-1.5 text-xs">
                  <span className="font-semibold">{m.sender}</span>
                  {m.sender_node && <Badge variant="muted">@{m.sender_node}</Badge>}
                  <span className="text-muted-foreground">→</span>
                  <span className="font-medium">{m.recipient}</span>
                  {m.recipient_node && <Badge variant="muted">@{m.recipient_node}</Badge>}
                  <Badge variant={m.kind === "task" || m.kind === "verdict" ? "default" : "outline"}>
                    {m.kind}
                  </Badge>
                  {m.protocol && <Badge variant="secondary">{m.protocol}</Badge>}
                  {m.workflow_run_id && <Badge variant="dashed">WF#{m.workflow_run_id}</Badge>}
                  {m.prio !== undefined && m.prio !== 2 && <Badge variant="outline">prio={m.prio}</Badge>}
                  {(m.re || m.reply_to) && (
                    <button
                      onClick={() => openThread(m.re || m.reply_to!)}
                      className="font-mono text-[10px] underline decoration-dotted hover:text-foreground text-muted-foreground"
                    >
                      re=#{m.re || m.reply_to}
                    </button>
                  )}
                  {warns.length > 0 && <Badge variant="dashed">lint {warns.length}</Badge>}
                  <div className="flex-1" />
                  <span className="font-mono text-[10px] text-muted-foreground tabular-nums">
                    #{m.id} · {fmtTime(m.ts)}
                  </span>
                </div>
                {renderPL(m.body)}
                <div className="mt-2 flex flex-wrap items-center gap-1.5">
                  <Button variant="ghost" size="sm" onClick={() => openThread(m.re || m.id)}>
                    <MessageSquare className="h-3 w-3" /> 스레드
                  </Button>
                  {canWrite && hasDec && (
                    <>
                      <Button
                        size="sm"
                        onClick={() =>
                          sendHuman(
                            m.sender,
                            m.id,
                            `PL3 result human>${m.sender} re=${m.id}\nstate:APPROVED\nans:yes`,
                            "result"
                          )
                        }
                      >
                        <Check className="h-3 w-3" /> DEC 승인
                      </Button>
                      <Button
                        variant="outline"
                        size="sm"
                        onClick={() =>
                          sendHuman(
                            m.sender,
                            m.id,
                            `PL3 result human>${m.sender} re=${m.id}\nstate:REJECTED\nans:no`,
                            "result"
                          )
                        }
                      >
                        <X className="h-3 w-3" /> DEC 반려
                      </Button>
                    </>
                  )}
                </div>
              </div>
            );
          })
        )}
      </Card>

      {/* Human Direct Composer */}
      {canWrite && (
        <Card className="space-y-2 p-3">
          <div className="flex flex-wrap items-center gap-2">
            <Badge variant="default">사람 직접 전송</Badge>
            <Select value={to || agents[0]?.name || ""} onChange={(e) => setTo(e.target.value)}>
              {agents.map((a) => (
                <option key={a.id} value={a.name}>→ {a.name}</option>
              ))}
            </Select>
            <Select value={kind} onChange={(e) => setKind(e.target.value)}>
              <option value="say">say</option>
              <option value="ask">ask</option>
              <option value="task">task</option>
            </Select>
          </div>
          <div className="flex gap-2">
            <Textarea
              rows={2}
              value={body}
              onChange={(e) => setBody(e.target.value)}
              placeholder="에이전트에게 지시하거나 결정 내용을 전송하세요."
            />
            <Button className="self-end" onClick={() => sendHuman()}>
              <Send className="h-3.5 w-3.5" /> 전송
            </Button>
          </div>
        </Card>
      )}

      {/* Thread Modal */}
      <Modal
        open={!!thread}
        onClose={() => setThread(null)}
        title="스레드 보기"
        wide
      >
        <div className="space-y-2">
          {(thread || []).map((m) => (
            <div key={m.id} className="rounded border p-2.5 text-xs">
              <div className="flex items-center justify-between gap-2">
                <span className="font-semibold">
                  #{m.id} {m.sender} → {m.recipient} ({m.kind})
                </span>
                <span className="font-mono text-[10px] text-muted-foreground">{fmtTime(m.ts)}</span>
              </div>
              {renderPL(m.body)}
            </div>
          ))}
        </div>
      </Modal>
    </div>
  );
}
