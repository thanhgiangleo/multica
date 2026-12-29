"use client";

import { useEffect, useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { api } from "@multica/core/api";
import { useWorkspaceId } from "@multica/core/hooks";
import { projectListOptions } from "@multica/core/projects/queries";
import { runtimeListOptions } from "@multica/core/runtimes/queries";
import type { Agent, AgentTask } from "@multica/core/types";
import { agentListOptions, memberListOptions } from "@multica/core/workspace/queries";
import {
  saveWorkflow, workflowOptions, workflowProjectsOptions, workflowTaskModelsOptions, type WorkflowStep, type WorkflowTaskModel,
} from "@multica/core/zbs";
import { Button } from "@multica/ui/components/ui/button";
import { Checkbox } from "@multica/ui/components/ui/checkbox";
import { Input } from "@multica/ui/components/ui/input";
import { cn } from "@multica/ui/lib/utils";
import { ModelDropdown } from "../agents/components/model-dropdown";
import { TranscriptButton } from "../common/task-transcript";
import { useT } from "../i18n";
import { PageHeader } from "../layout/page-header";
import { estimateCost } from "../runtimes/utils";
import {
  actualModel, byCreation, durationSeconds, formatDuration, modelMismatch, newStep, stepsFromRuns, taskState, toCSV, tokens,
  type StepState,
} from "./workflow-model";
import { useStateLabel, WorkflowDiagram } from "./workflow-diagram";

const SELECT = "h-8 min-w-0 rounded-md border border-input bg-background px-2 text-body";
const PILL: Record<StepState, string> = {
  idle: "bg-muted", queued: "bg-warning-soft", running: "bg-info-soft", done: "bg-success-soft", failed: "bg-destructive-soft",
  cancelled: "bg-muted",
};

export function WorkflowPage() {
  const { t } = useT("zbs");
  const workspace = useWorkspaceId();
  const queryClient = useQueryClient();
  const stateLabel = useStateLabel();
  const [projectChoice, setProject] = useState("");
  const [issueChoice, setIssue] = useState("");
  const [selected, setSelected] = useState(0);
  const [draft, setDraft] = useState<{ project: string; base: number; steps: WorkflowStep[] } | null>(null);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");
  const [now, setNow] = useState(() => Date.now());

  const enabled = useQuery(workflowProjectsOptions(workspace)).data ?? [];
  const projects = (useQuery(projectListOptions(workspace)).data ?? []).filter((p) => enabled.includes(p.id));
  const project = projectChoice || projects[0]?.id || "";
  const issues = useQuery({
    queryKey: ["zbs-workflow-issues", workspace, project],
    queryFn: () => api.listIssues({ project_id: project, limit: 100, sort_by: "updated_at", sort_direction: "desc" }),
    enabled: Boolean(project),
  }).data?.issues ?? [];
  const issue = issueChoice || issues[0]?.id || "";
  const runsQuery = useQuery({
    queryKey: ["zbs-workflow-tasks", workspace, issue],
    queryFn: () => api.listTasksByIssue(issue),
    enabled: Boolean(issue),
    refetchInterval: (query) =>
      query.state.data?.some((x) => ["queued", "running"].includes(taskState(x.status))) ? 3_000 : 15_000,
  });
  const runs = byCreation(runsQuery.data ?? []);
  const asked = new Map(
    (useQuery({ ...workflowTaskModelsOptions(workspace, issue), refetchInterval: 5_000 }).data ?? []).map((x) => [x.task_id, x]),
  );
  const workflow = useQuery(workflowOptions(workspace, project));
  const agents = useQuery(agentListOptions(workspace)).data ?? [];
  const members = useQuery(memberListOptions(workspace)).data ?? [];
  const runtimes = useQuery(runtimeListOptions(workspace)).data ?? [];
  const agentById = new Map<string, Agent>(agents.map((a) => [a.id, a]));
  const agentName = (id: string) => agentById.get(id)?.name ?? id.slice(0, 8);

  const current = workflow.data?.versions[0];
  const saved = current?.steps ?? [];
  const editing = draft?.project === project ? draft : null;
  const suggested = saved.length === 0 && !editing;
  const steps = editing?.steps ?? (saved.length ? saved : stepsFromRuns(runs, agentName));
  const canEdit = workflow.data?.can_edit ?? false;
  const running = runs.some((x) => taskState(x.status) === "running");

  useEffect(() => {
    if (!running) return;
    const timer = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(timer);
  }, [running]);

  const change = (next: WorkflowStep[]) => {
    setError("");
    setDraft({ project, base: editing?.base ?? current?.version ?? 0, steps: next });
  };
  const chosenIndex = Math.max(0, Math.min(selected, steps.length - 1));
  const patchStep = (patch: Partial<WorkflowStep>) =>
    change(steps.map((step, i) => (i === chosenIndex ? { ...step, ...patch } : step)));
  const move = (by: number) => {
    const next = [...steps];
    const [item] = next.splice(chosenIndex, 1);
    if (item) next.splice(chosenIndex + by, 0, item);
    change(next);
    setSelected(chosenIndex + by);
  };
  const save = async () => {
    setSaving(true);
    setError("");
    try {
      await saveWorkflow(workspace, project, editing?.base ?? current?.version ?? 0, steps);
      await queryClient.invalidateQueries({ queryKey: ["zbs-workflow", workspace, project] });
      setDraft(null);
    } catch (e) {
      setError(e instanceof Error ? e.message : t(($) => $.workflow.save_failed));
    } finally {
      setSaving(false);
    }
  };

  const chosen = steps[chosenIndex];
  const chosenRuntime = chosen ? agentById.get(chosen.agent_id)?.runtime_id : undefined;
  const modelOf = (step: WorkflowStep) => step.model || agentById.get(step.agent_id)?.model || t(($) => $.workflow.default_model);
  const unused = agents.filter((a) => !a.archived_at && !steps.some((step) => step.agent_id === a.id));
  const add = (step: WorkflowStep) => {
    change([...steps, step]);
    setSelected(steps.length);
  };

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
    link.download = `workflow-audit-${issues.find((i) => i.id === issue)?.identifier ?? issue}.csv`;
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
        <td className="whitespace-nowrap pr-3 tabular-nums">{n.input.toLocaleString()} / {n.output.toLocaleString()} / {n.cacheRead.toLocaleString()}</td>
        <td className="pr-3 tabular-nums">{cost ? `~$${cost.toFixed(2)}` : "—"}</td>
        <td className="pr-3"><span className="block max-w-64 truncate" title={task.trigger_summary ?? ""}>{task.trigger_summary || "—"}</span></td>
        <td><TranscriptButton task={task} agentName={agentName(task.agent_id)} isLive={taskState(task.status) === "running"} /></td>
      </tr>
    );
  };

  return (
    <div className="flex min-h-0 flex-1 flex-col bg-background">
      <PageHeader className="justify-between gap-3">
        <h1 className="text-body font-semibold">{t(($) => $.workflow.title)}</h1>
        <div className="flex min-w-0 items-center gap-2">
          <select
            aria-label={t(($) => $.workflow.project)}
            className={SELECT}
            value={project}
            onChange={(e) => { setProject(e.target.value); setIssue(""); setSelected(0); setDraft(null); setError(""); }}
          >
            {projects.map((p) => <option key={p.id} value={p.id}>{p.title}</option>)}
          </select>
          <select
            aria-label={t(($) => $.workflow.issue)}
            className={cn(SELECT, "max-w-96")}
            value={issue}
            onChange={(e) => setIssue(e.target.value)}
          >
            {issues.map((i) => <option key={i.id} value={i.id}>{i.identifier} · {i.title}</option>)}
          </select>
        </div>
      </PageHeader>
      <div className="min-h-0 flex-1 space-y-4 overflow-y-auto p-4">
        {projects.length === 0 && <p className="text-muted-foreground">{t(($) => $.workflow.no_projects)}</p>}
        {(workflow.isError || runsQuery.isError) && <p role="alert" className="text-destructive">{t(($) => $.workflow.load_failed)}</p>}
        <section className="space-y-3 rounded-2xl border bg-card p-4 shadow-surface" aria-label={t(($) => $.workflow.diagram)}>
          <div className="flex flex-wrap items-center gap-2">
            <h2 className="text-body font-semibold">{t(($) => $.workflow.diagram)}</h2>
            <span className="text-caption text-muted-foreground">
              {suggested ? t(($) => $.workflow.suggested) : t(($) => $.workflow.version, { version: current?.version ?? 0 })}
            </span>
            {canEdit && (
              <span className="ml-auto flex gap-2">
                {editing && <Button size="sm" variant="ghost" onClick={() => { setDraft(null); setError(""); }}>{t(($) => $.workflow.discard)}</Button>}
                <Button size="sm" disabled={saving || steps.length === 0 || (!editing && !suggested)} onClick={() => void save()}>
                  {t(($) => $.workflow.save)}
                </Button>
              </span>
            )}
          </div>
          {error && <p role="alert" className="text-destructive">{error}</p>}
          {steps.length === 0
            ? <p className="text-muted-foreground">{t(($) => $.workflow.empty)}</p>
            : (
              <WorkflowDiagram
                steps={steps} runs={runs} asked={asked} modelOf={modelOf} agentName={agentName}
                selected={chosenIndex} onSelect={setSelected} now={now}
              />
            )}
          {canEdit && (
            <div className="flex flex-wrap items-center gap-2">
              <span className="text-caption text-muted-foreground">{t(($) => $.workflow.add_step)}</span>
              <Button size="sm" variant="outline" disabled={unused.length === 0} onClick={() => {
                const agent = unused[0];
                if (agent) add(newStep({ kind: "agent", name: agent.name.slice(0, 80), agent_id: agent.id }));
              }}>{t(($) => $.workflow.kind_agent)}</Button>
              <Button size="sm" variant="outline" onClick={() => add(newStep({ kind: "human", name: t(($) => $.workflow.kind_human) }))}>{t(($) => $.workflow.kind_human)}</Button>
              <Button size="sm" variant="outline" onClick={() => add(newStep({ kind: "script", name: t(($) => $.workflow.kind_script) }))}>{t(($) => $.workflow.kind_script)}</Button>
            </div>
          )}
          {runs.length > 0 && (
            <div className="space-y-1">
              <h3 className="text-caption text-muted-foreground">{t(($) => $.workflow.path)}</h3>
              <ol className="flex flex-wrap items-center gap-1">
                {runs.map((task, i) => (
                  <li key={task.id} className="flex items-center gap-1">
                    {i > 0 && <span aria-hidden="true" className="text-muted-foreground">→</span>}
                    <span className={cn("rounded-full border px-2 py-0.5 text-caption", PILL[taskState(task.status)])}>{agentName(task.agent_id)}</span>
                  </li>
                ))}
              </ol>
            </div>
          )}
        </section>
        {chosen && canEdit && (
          <section className="grid items-start gap-3 rounded-2xl border bg-card p-4 shadow-surface md:grid-cols-4" aria-label={t(($) => $.workflow.step_settings)}>
            <div className="flex flex-wrap items-center gap-2 md:col-span-4">
              <h2 className="text-body font-semibold">{t(($) => $.workflow.step_settings)}{" · "}{chosen.name}</h2>
              <span className="ml-auto flex gap-2">
                <Button size="sm" variant="outline" disabled={chosenIndex === 0} onClick={() => move(-1)}>←</Button>
                <Button size="sm" variant="outline" disabled={chosenIndex === steps.length - 1} onClick={() => move(1)}>→</Button>
                <Button size="sm" variant="ghost" onClick={() => change(steps.filter((_, i) => i !== chosenIndex))}>{t(($) => $.workflow.remove)}</Button>
              </span>
            </div>
            <label className="space-y-1">
              <span className="block text-caption text-muted-foreground">{t(($) => $.workflow.step_name)}</span>
              <Input value={chosen.name} maxLength={80} onChange={(e) => patchStep({ name: e.target.value })} />
            </label>
            <label className="space-y-1">
              <span className="block text-caption text-muted-foreground">{t(($) => $.workflow.note)}</span>
              <Input value={chosen.note} maxLength={200} onChange={(e) => patchStep({ note: e.target.value })} />
            </label>
            <label className="space-y-1">
              <span className="block text-caption text-muted-foreground">{t(($) => $.workflow.label)}</span>
              <Input value={chosen.label} maxLength={40} onChange={(e) => patchStep({ label: e.target.value })} />
            </label>
            <label className="space-y-1">
              <span className="block text-caption text-muted-foreground">{t(($) => $.workflow.return_label)}</span>
              <Input value={chosen.return_label} maxLength={40} onChange={(e) => patchStep({ return_label: e.target.value })} />
            </label>
            {chosen.kind === "agent" && (
              <>
                <label className="flex flex-col gap-1">
                  <span className="text-caption text-muted-foreground">{t(($) => $.workflow.kind_agent)}</span>
                  <select className={SELECT} value={chosen.agent_id} onChange={(e) => patchStep({ agent_id: e.target.value, model: "", thinking_level: "" })}>
                    {agents.filter((a) => a.id === chosen.agent_id || unused.includes(a)).map((a) => <option key={a.id} value={a.id}>{a.name}</option>)}
                  </select>
                </label>
                <div className="min-w-0 space-y-1">
                  <ModelDropdown
                    runtimeId={chosenRuntime ?? null}
                    runtimeOnline={runtimes.some((x) => x.id === chosenRuntime && x.status === "online")}
                    value={chosen.model}
                    onChange={(model) => patchStep({ model })}
                    onAutomaticChange={() => {}}
                  />
                  <p className="text-caption text-muted-foreground">{t(($) => $.workflow.model_hint)}</p>
                </div>
                <label className="flex flex-col gap-1">
                  <span className="text-caption text-muted-foreground">{t(($) => $.workflow.thinking)}</span>
                  <select className={SELECT} value={chosen.thinking_level} onChange={(e) => patchStep({ thinking_level: e.target.value })}>
                    <option value="">{t(($) => $.workflow.default_model)}</option>
                    {["low", "medium", "high"].map((level) => <option key={level} value={level}>{level}</option>)}
                  </select>
                </label>
              </>
            )}
            <label className="flex items-center gap-2 md:col-span-4">
              <Checkbox checked={chosen.parallel} disabled={chosenIndex === 0} onCheckedChange={(value) => patchStep({ parallel: value === true })} />
              <span className="text-caption">{t(($) => $.workflow.parallel)}</span>
            </label>
          </section>
        )}
        <section className="space-y-2 rounded-2xl border bg-card p-4 shadow-surface" aria-label={t(($) => $.workflow.audit)}>
          <div className="flex items-center gap-2">
            <h2 className="text-body font-semibold">{t(($) => $.workflow.audit)} ({runs.length})</h2>
            <Button className="ml-auto" size="sm" variant="outline" disabled={runs.length === 0} onClick={exportCSV}>{t(($) => $.workflow.export)}</Button>
          </div>
          <div className="overflow-x-auto">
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
          <p className="text-caption text-muted-foreground">{t(($) => $.workflow.cost_hint)}</p>
        </section>
        <section className="space-y-2 rounded-2xl border bg-card p-4 shadow-surface" aria-label={t(($) => $.workflow.history)}>
          <h2 className="text-body font-semibold">{t(($) => $.workflow.history)}</h2>
          {!workflow.data?.versions.length && <p className="text-muted-foreground">{t(($) => $.workflow.no_history)}</p>}
          <ul className="space-y-1 text-caption">
            {workflow.data?.versions.map((v) => (
              <li key={v.version} className="border-t pt-1">
                <span className="font-semibold">{t(($) => $.workflow.version, { version: v.version })}</span>
                {" · "}{new Date(v.created_at).toLocaleString()}
                {" · "}{members.find((m) => m.user_id === v.actor_id)?.name ?? v.actor_id.slice(0, 8)}
                <span className="block font-mono text-muted-foreground">
                  {v.steps.map((s) => (s.kind === "agent" ? `${s.name} [${s.model || t(($) => $.workflow.default_model)}${s.thinking_level ? ` · ${s.thinking_level}` : ""}]` : s.name)).join(" → ")}
                </span>
              </li>
            ))}
          </ul>
        </section>
      </div>
    </div>
  );
}
