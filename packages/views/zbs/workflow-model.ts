import type { AgentTask } from "@multica/core/types";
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

/** Spreadsheet-safe CSV: quote every cell and defuse formula prefixes. */
export function toCSV(rows: (string | number)[][]) {
  const cell = (value: string | number) => {
    const text = String(value);
    return `"${(/^[=+\-@\t\r]/.test(text) ? `'${text}` : text).replaceAll('"', '""')}"`;
  };
  return rows.map((row) => row.map(cell).join(",")).join("\r\n");
}
