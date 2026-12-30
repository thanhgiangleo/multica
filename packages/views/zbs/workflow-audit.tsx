"use client";

import type { AgentTask } from "@multica/core/types";
import type { WorkflowTaskModel } from "@multica/core/zbs";
import { Button } from "@multica/ui/components/ui/button";
import { cn } from "@multica/ui/lib/utils";
import { TranscriptButton } from "../common/task-transcript";
import { useT } from "../i18n";
import { estimateCost } from "../runtimes/utils";
import { useStateLabel } from "./workflow-diagram";
import { actualModel, durationSeconds, formatDuration, inputUsage, modelMismatch, taskState, toCSV, tokens } from "./workflow-model";

/** Every run of one issue: what was asked for, what ran and what it used. */
export function WorkflowAudit({ runs, asked, agentName, issueName, now }: {
  runs: AgentTask[];
  asked: Map<string, WorkflowTaskModel>;
  agentName: (id: string) => string;
  issueName: string;
  now: number;
}) {
  const { t } = useT("zbs");
  const stateLabel = useStateLabel();
  const exportCSV = () => {
    const header = [
      "task_id", "created_at", "started_at", "completed_at", "agent", "step", "status", "attempt", "workflow_version",
      "requested_model", "thinking", "actual_model", "input_tokens", "output_tokens", "cache_read_tokens",
      "cache_write_tokens", "estimated_cost_usd", "trigger", "error",
    ];
    const rows = runs.map((task) => {
      const a = asked.get(task.id);
      const n = tokens(task);
      return [
        task.id, task.created_at, task.started_at ?? "", task.completed_at ?? "", agentName(task.agent_id),
        a?.step_name ?? "", task.status, task.attempt ?? 1, a?.workflow_version ?? "", a?.model ?? "",
        a?.thinking_level ?? "", actualModel(task), n.input, n.output, n.cacheRead, n.cacheWrite,
        (task.usage ?? []).reduce((sum, u) => sum + estimateCost(u), 0).toFixed(4), task.trigger_summary ?? "",
        task.error ?? "",
      ];
    });
    const url = URL.createObjectURL(new Blob([toCSV([header, ...rows])], { type: "text/csv;charset=utf-8" }));
    const link = document.createElement("a");
    link.href = url;
    link.download = `workflow-audit-${issueName}.csv`;
    link.click();
    URL.revokeObjectURL(url);
  };

  const runRow = (task: AgentTask) => {
    const a: WorkflowTaskModel | undefined = asked.get(task.id);
    const n = tokens(task);
    const cost = (task.usage ?? []).reduce((sum, u) => sum + estimateCost(u), 0);
    return (
      <tr key={task.id} className="border-t align-top [&>td]:py-1.5">
        <td className="whitespace-nowrap pr-3 tabular-nums">{new Date(task.created_at).toLocaleString()}</td>
        <td className="pr-3">{a?.step_name || agentName(task.agent_id)}</td>
        <td className="pr-3">
          <span className="whitespace-nowrap">{stateLabel(taskState(task.status))}</span>
          {task.error && <span className="block max-w-64 truncate text-destructive" title={task.error}>{task.error}</span>}
        </td>
        <td className="pr-3 font-mono">
          {a ? `${a.model || t(($) => $.workflow.default_model)}${a.thinking_level ? ` · ${a.thinking_level}` : ""}` : "—"}
          {a && <span className="block text-muted-foreground">{t(($) => $.workflow.version, { version: a.workflow_version })}{a.overridden ? ` · ${t(($) => $.workflow.overridden)}` : ""}</span>}
        </td>
        <td className={cn("pr-3 font-mono", modelMismatch(task, a) && "text-destructive")}>{actualModel(task) || "—"}</td>
        <td className="whitespace-nowrap pr-3 tabular-nums">{formatDuration(durationSeconds(task, now))}</td>
        <td className="whitespace-nowrap pr-3 tabular-nums">{t(($) => $.workflow.input_value, { total: inputUsage([task]).total.toLocaleString(), cached: inputUsage([task]).cachedPercent })} / {n.output.toLocaleString()}</td>
        <td className="pr-3 tabular-nums">{cost ? `~$${cost.toFixed(2)}` : "—"}</td>
        <td className="pr-3"><span className="block max-w-64 truncate" title={task.trigger_summary ?? ""}>{task.trigger_summary || "—"}</span></td>
        <td><TranscriptButton task={task} agentName={agentName(task.agent_id)} isLive={taskState(task.status) === "running"} /></td>
      </tr>
    );
  };

  return (
        <section className="space-y-2 rounded-2xl border bg-card p-4 shadow-surface" aria-label={t(($) => $.workflow.audit)}>
          <div className="flex items-center gap-2">
            <h2 className="text-body font-semibold">{t(($) => $.workflow.audit)} ({runs.length})</h2>
            <Button className="ml-auto" size="sm" variant="outline" disabled={runs.length === 0} onClick={exportCSV}>{t(($) => $.workflow.export)}</Button>
          </div>
          {runs.length === 0 && <p className="text-muted-foreground">{t(($) => $.workflow.no_runs)}</p>}
          <div className={cn("overflow-x-auto", runs.length === 0 && "hidden")}>
            <table className="w-full text-left text-caption">
              <thead className="text-muted-foreground">
                <tr>
                  {[t(($) => $.workflow.col_time), t(($) => $.workflow.col_step), t(($) => $.workflow.col_status),
                    t(($) => $.workflow.col_requested), t(($) => $.workflow.col_actual), t(($) => $.workflow.col_duration),
                    t(($) => $.workflow.col_tokens), t(($) => $.workflow.col_cost), t(($) => $.workflow.col_trigger),
                    t(($) => $.workflow.col_log)].map((label) => <th key={label} className="pb-1 pr-3 font-medium">{label}</th>)}
                </tr>
              </thead>
              <tbody>{runs.map(runRow)}</tbody>
            </table>
          </div>
          <p className="text-caption text-muted-foreground">{t(($) => $.workflow.token_hint)} {t(($) => $.workflow.cost_hint)}</p>
        </section>
  );
}
