import type { AgentTask, TimelineEntry } from "@multica/core/types";
import type { WorkflowStep, WorkflowTaskModel } from "@multica/core/zbs";

export type StepState = "idle" | "running" | "queued" | "done" | "failed" | "cancelled";

export function taskState(status: string): StepState {
  if (status === "running") return "running";
  if (status === "completed") return "done";
  if (status === "failed") return "failed";
  if (status === "cancelled") return "cancelled";
  return "queued";
}

export function newStep(patch: Partial<WorkflowStep> & Pick<WorkflowStep, "kind" | "name">): WorkflowStep {
  return { note: "", label: "", return_label: "", parallel: false, agent_id: "", model: "", thinking_level: "", ...patch };
}

export type Lane = { key: string; kind: WorkflowStep["kind"]; model: string };

/** Columns are stages in order; rows are who runs them: scripts, one row per agent model, humans. */
export function layout(steps: WorkflowStep[], modelOf: (step: WorkflowStep) => string) {
  const laneKey = (step: WorkflowStep) => (step.kind === "agent" ? `agent:${modelOf(step)}` : step.kind);
  const models = [...new Set(steps.filter((s) => s.kind === "agent").map(modelOf))].sort();
  const lanes: Lane[] = [
    ...(steps.some((s) => s.kind === "script") ? [{ key: "script", kind: "script" as const, model: "" }] : []),
    ...models.map((model) => ({ key: `agent:${model}`, kind: "agent" as const, model })),
    ...(steps.some((s) => s.kind === "human") ? [{ key: "human", kind: "human" as const, model: "" }] : []),
  ];
  let column = -1;
  const taken = new Set<string>();
  const nodes = steps.map((step) => {
    const lane = laneKey(step);
    // Two boxes cannot share a cell, so a clash starts a new column.
    if (column < 0 || !step.parallel || taken.has(lane)) {
      column += 1;
      taken.clear();
    }
    taken.add(lane);
    return { step, column, row: lanes.findIndex((l) => l.key === lane) };
  });
  return { lanes, nodes, columns: column + 1 };
}

export function byCreation(tasks: AgentTask[]) {
  return [...tasks].sort((a, b) => a.created_at.localeCompare(b.created_at));
}

/** A first draft from what really ran: each agent once, in order of first appearance. */
export function stepsFromRuns(tasks: AgentTask[], agentName: (id: string) => string): WorkflowStep[] {
  const seen = new Set<string>();
  const steps: WorkflowStep[] = [];
  for (const task of byCreation(tasks)) {
    if (!task.agent_id || seen.has(task.agent_id)) continue;
    seen.add(task.agent_id);
    steps.push(newStep({ kind: "agent", name: agentName(task.agent_id).slice(0, 80), agent_id: task.agent_id }));
  }
  return steps;
}

export function actualModel(task: AgentTask) {
  return task.model_route?.model || [...new Set((task.usage ?? []).map((u) => u.model).filter(Boolean))].join(", ");
}

const bare = (model: string) => model.slice(model.lastIndexOf("/") + 1);

/** True only when both sides are known and name a different model. */
export function modelMismatch(task: AgentTask, asked: WorkflowTaskModel | undefined) {
  const used = actualModel(task);
  return Boolean(asked?.model && used && !used.split(", ").some((m) => bare(m) === bare(asked.model)));
}

export function durationSeconds(task: AgentTask, now: number) {
  if (!task.started_at) return 0;
  const end = task.completed_at ? Date.parse(task.completed_at) : now;
  return Math.max(0, Math.round((end - Date.parse(task.started_at)) / 1000));
}

export function formatDuration(seconds: number) {
  if (seconds < 60) return `${seconds}s`;
  const minutes = Math.floor(seconds / 60);
  return minutes < 60 ? `${minutes}m ${seconds % 60}s` : `${Math.floor(minutes / 60)}h ${minutes % 60}m`;
}

export function tokens(task: AgentTask) {
  const sum = { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 };
  for (const u of task.usage ?? []) {
    sum.input += u.input_tokens;
    sum.output += u.output_tokens;
    sum.cacheRead += u.cache_read_tokens;
    sum.cacheWrite += u.cache_write_tokens;
  }
  return sum;
}

/** All input a set of runs sent, and the share of it the provider served from cache. */
export function inputUsage(runs: AgentTask[]) {
  let total = 0;
  let cached = 0;
  for (const task of runs) {
    const n = tokens(task);
    total += n.input + n.cacheRead + n.cacheWrite;
    cached += n.cacheRead;
  }
  return { total, cachedPercent: total ? Math.round((cached / total) * 100) : 0 };
}

/** Spreadsheet-safe CSV: quote every cell and defuse formula prefixes. */
export function toCSV(rows: (string | number)[][]) {
  const cell = (value: string | number) => {
    const text = String(value);
    return `"${(/^[=+\-@\t\r]/.test(text) ? `'${text}` : text).replaceAll('"', '""')}"`;
  };
  return rows.map((row) => row.map(cell).join(",")).join("\r\n");
}

/** One colour per step type, the same in every workflow and every view. */
export const STEP_STYLE: Record<WorkflowStep["kind"], { card: string; text: string }> = {
  agent: { card: "border-brand bg-brand/10", text: "text-brand" },
  human: { card: "border-warning bg-warning-soft", text: "text-warning" },
  script: { card: "border-category bg-category-soft", text: "text-category" },
};

export type ActivityEvent = { id: string; at: string; kind: WorkflowStep["kind"] } & (
  | { type: "run"; run: AgentTask; output: string }
  | { type: "comment"; actorId: string; text: string }
  | { type: "status"; actorId: string; from: string; to: string }
);

export function plainText(markdown: string) {
  const flat = markdown.replace(/^\s*\|?[\s:|-]*-{3}[\s:|-]*$\n?/gm, "").replace(/^\s*\||\|\s*$/gm, "").replace(/\s*\|\s*/g, " · ");
  return flat.replace(/!?\[([^\]]*)\]\([^)]*\)/g, "$1").replace(/^[#>\s-]+|[*`]/gm, "").trim();
}

/** What happened on an issue, oldest first: each agent run with what it wrote, and what people and the system did. */
// Automation posting with a person's account leaves no other trace than the
// shape of what it writes: a "[SRE …]" marker line or a blocked card.
const AUTOMATED_COMMENT = /^\s*(\[SRE [^\]]*\]|### ⛔)/;

export function buildActivity(runs: AgentTask[], timeline: TimelineEntry[]): ActivityEvent[] {
  const output = new Map<string, string>();
  const known = new Set(runs.map((run) => run.id));
  const events: ActivityEvent[] = [];
  for (const entry of timeline) {
    const actorId = entry.actor_id;
    const automated = entry.type === "comment" && entry.actor_type === "member" && AUTOMATED_COMMENT.test(entry.content ?? "");
    const kind = automated ? "script" : entry.actor_type === "member" ? "human" : entry.actor_type === "agent" ? "agent" : "script";
    if (entry.type === "comment") {
      const task = (entry as { source_task_id?: string | null }).source_task_id;
      const text = plainText(entry.content ?? "");
      if (!text) continue;
      // A run's own comments belong to its card; the last one is its result.
      if (task && known.has(task)) output.set(task, text);
      else events.push({ id: entry.id, at: entry.created_at, kind, type: "comment", actorId, text });
    } else if (entry.action === "status_changed") {
      const { from, to } = (entry.details ?? {}) as { from?: string; to?: string };
      if (to) events.push({ id: entry.id, at: entry.created_at, kind, type: "status", actorId, from: from ?? "", to });
    }
  }
  for (const run of runs) {
    events.push({ id: run.id, at: run.started_at ?? run.created_at, kind: "agent", type: "run", run, output: output.get(run.id) ?? "" });
  }
  return events.sort((a, b) => Date.parse(a.at) - Date.parse(b.at));
}

const isApproval = (status: string) => status === "in_review" || status.startsWith("cho_duyet");
const isWaiting = (status: string) => status === "blocked" || isApproval(status);

/**
 * What an issue is waiting for, or null when it is not waiting. Who and what come
 * only from a comment with both labelled lines; nothing is guessed from prose.
 */
export function waitingOn(status: string, timeline: TimelineEntry[]) {
  if (!isWaiting(status)) return null;
  const sorted = [...timeline].sort((a, b) => Date.parse(a.created_at) - Date.parse(b.created_at));
  const target = (entry?: TimelineEntry) =>
    entry ? ((entry as { source_task_id?: string | null }).source_task_id ?? entry.id) : "";
  let asked: TimelineEntry | undefined;
  let latest: TimelineEntry | undefined;
  let who = "";
  let what = "";
  for (const entry of sorted) {
    if (entry.type === "comment") {
      latest = entry;
      const content = entry.content ?? "";
      const person = /Người xử lý:\**[ \t]*(.+)/.exec(content)?.[1];
      const need = /(?:^|\n)[-* \t]*Cần:\**\s*(.+)/.exec(content)?.[1];
      if (person && need) {
        asked = entry;
        who = plainText(person).replace(/^[^\p{L}\p{N}]+/u, "");
        what = plainText(need);
      }
    } else if (entry.action === "status_changed") {
      // Leaving a waiting state answers whatever had been asked before.
      const { from, to } = (entry.details ?? {}) as { from?: string; to?: string };
      if (from && isWaiting(from) && to && !isWaiting(to)) [asked, who, what] = [undefined, "", ""];
    }
  }
  return { approval: isApproval(status), who, what, at: asked?.created_at ?? "", target: target(asked ?? latest) };
}
