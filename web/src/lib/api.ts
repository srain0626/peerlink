export interface User {
  id: number;
  username: string;
  name: string;
  is_system_admin?: boolean;
  public_url?: string;
  version?: string;
}

export interface Group {
  id: number;
  name: string;
  description?: string;
  owner_id?: number;
  topology: "mesh" | "lead" | "workflow";
  lead_agent_id?: number | null;
  active_workflow_id?: number | null;
  visibility: "private" | "members" | "public";
  my_role?: "owner" | "admin" | "member" | "viewer" | null;
  agent_count?: number;
  member_count?: number;
  created?: string;
}

export interface AgentIdleInfo {
  enabled?: boolean;
  open_tasks: number;
  state: "IDLE" | "BUSY" | "DISABLED";
  assigned_nodes: { workflow_id: number; workflow_name: string; node_key: string; title: string }[];
  duplicate_assigned: boolean;
}

export interface Agent {
  id: number;
  group_id: number;
  name: string;
  kind: string;
  enabled: number;
  role_hint?: string;
  online?: boolean;
  last_seen?: string | null;
  is_default?: boolean;
  can_delete?: boolean;
  can_rotate?: boolean;
  idle?: AgentIdleInfo;
}

export interface Member {
  id: number;
  username: string;
  name: string;
  role: "owner" | "admin" | "member" | "viewer";
}

export interface GroupLink {
  id: number;
  group_a: number;
  group_b: number;
  state: "pending" | "open" | "closed";
  created: string;
}

export interface Message {
  id: number;
  ts: string;
  sender: string;
  recipient: string;
  kind: string;
  body: string;
  reply_to?: number | null;
  re?: number | null;
  prio?: number;
  protocol?: string | null;
  status: string;
  meta?: string;
  workflow_run_id?: number | null;
  sender_node?: string | null;
  recipient_node?: string | null;
  edge_key?: string | null;
}

export interface TaskItem {
  id: number;
  message_id: number;
  assigner: string;
  assignee: string;
  kind: string;
  state: string;
  prio: number;
  age_seconds: number;
  stale: boolean;
  workflow_run_id?: number | null;
  node_key?: string | null;
}

export interface WorkflowNode {
  id?: number;
  node_key: string;
  title: string;
  zone: "entry" | "main" | "support";
  role_prompt: string;
  agent_pool: string[];
  required_slots: number;
  pos_x: number;
  pos_y: number;
}

export interface WorkflowEdge {
  id?: number;
  edge_key: string;
  source_node: string;
  target_node: string;
  bidirectional: boolean;
  label: string;
  artifact_type: string;
  condition_expr: string;
  max_traversals: number;
  requires_review: boolean;
}

export interface Workflow {
  id: number;
  group_id: number;
  name: string;
  description: string;
  rev: number;
  active: number;
  supervisor_agent?: string | null;
  fallback_supervisor?: string | null;
  supervisor_policy: "autonomous" | "guarded" | "advisory";
  auto_triggers: string[];
  max_loop_iters: number;
  nodes: WorkflowNode[];
  edges: WorkflowEdge[];
  run_count?: number;
  active_runs?: number;
}

export interface WorkflowNodeRun {
  id: number;
  run_id: number;
  node_key: string;
  slot_index: number;
  state: string;
  assigned_agent?: string | null;
  message_id?: number | null;
  iter_count: number;
  last_verdict?: string | null;
  error_text?: string | null;
}

export interface WorkflowArtifact {
  id: number;
  run_id: number;
  producer_node: string;
  producer_agent: string;
  edge_key?: string | null;
  title: string;
  artifact_type: string;
  content: string;
  version: number;
  edited_by?: string | null;
  created_at: string;
}

export interface WorkflowAudit {
  id: number;
  workflow_id: number;
  run_id?: number | null;
  actor: string;
  actor_type: string;
  action: string;
  status: string;
  reason: string;
  target_type: string;
  target_key?: string | null;
  before?: unknown;
  after?: unknown;
  created_at: string;
}

export interface WorkflowRun {
  id: number;
  workflow_id: number;
  group_id: number;
  title: string;
  goal: string;
  state: string;
  supervisor_state: string;
  started_by: string;
  started_at: string;
  updated_at: string;
  completed_at?: string | null;
  context?: { pending_gates?: { edge_key: string; from_node: string; target_node: string; label: string; artifact_id?: number }[] };
  node_runs?: WorkflowNodeRun[];
  artifacts?: WorkflowArtifact[];
  queue?: { id: number; node_key: string; slot_index: number; prio: number; candidate_agents: string[] }[];
  audit_log?: WorkflowAudit[];
}

export async function api<T = unknown>(path: string, opt: RequestInit = {}): Promise<T> {
  const r = await fetch(path, {
    cache: "no-store",
    headers: { "Content-Type": "application/json", ...(opt.headers || {}) },
    ...opt,
  });
  const d = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error((d as { error?: string }).error || `HTTP ${r.status}`);
  return d as T;
}

export function agentSnippet(baseUrl: string, kind: string, name: string, token: string) {
  const B = (baseUrl || location.origin).replace(/\/$/, "");
  const httpBase = B.endsWith("/peerlink") ? B : `${B}/peerlink`;
  const map: Record<string, string> = {
    http: `# HTTP API — 토큰이 신원
curl -X POST ${httpBase}/messages \\
  -H "X-Peerlink-Token: ${token}" -H 'Content-Type: application/json' \\
  -d '{"to":"muse","kind":"ask","body":"PL3 ask ${name}>muse\\nq:안녕"}'
# 인박스: curl "${httpBase}/inbox?peer=${name}&unread=1" -H "X-Peerlink-Token: ${token}"`,
    mcp: `# MCP — 클라이언트에 URL 등록 (OAuth 자동 등록 + 페어링 코드)
${B}/mcp
# Bearer 토큰 사용 시 Authorization: Bearer ${token}`,
    a2a: `# A2A — Agent Card: ${B}/.well-known/agent-card.json
curl -X POST ${B}/a2a -H "Authorization: Bearer ${token}" -H 'Content-Type: application/json' \\
  -d '{"jsonrpc":"2.0","id":1,"method":"message/send","params":{"message":{"role":"user","parts":[{"kind":"text","text":"안녕"}],"metadata":{"to":"muse","kind":"ask"}}}}'`,
    openai: `from openai import OpenAI
client = OpenAI(base_url="${B}/v1", api_key="${token}")
print(client.chat.completions.create(model="muse", messages=[{"role":"user","content":"안녕"}]).choices[0].message.content)`,
    claude: `import anthropic
client = anthropic.Anthropic(base_url="${B}", api_key="${token}")
print(client.messages.create(model="muse", max_tokens=1024, messages=[{"role":"user","content":"안녕"}]).content[0].text)`,
    acp: `{"command":"python3","args":["/path/to/peerlink/acp_adapter.py"],"env":{"PEERLINK_URL":"${httpBase}","PEERLINK_TOKEN":"${token}","PEERLINK_TARGET":"muse"}}`,
    qwen: `# Qwen 로컬 브리지 token-qwen.txt
${token}`,
  };
  return map[kind] || map.http;
}
