"use client";

import { useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { runtimeModelsOptions } from "@multica/core/runtimes";
import type { Agent, AgentTask } from "@multica/core/types";
import { saveWorkflow, type Workflow, type WorkflowStep, type WorkflowTaskModel } from "@multica/core/zbs";
import { Button } from "@multica/ui/components/ui/button";
import { Checkbox } from "@multica/ui/components/ui/checkbox";
import { Input } from "@multica/ui/components/ui/input";
import { Bot, SquareTerminal, User } from "@multica/ui/icons";
import { cn } from "@multica/ui/lib/utils";
import { useT } from "../i18n";
import { WorkflowDiagram } from "./workflow-diagram";
import { newStep, STEP_STYLE, stepsFromRuns } from "./workflow-model";
import { Picker } from "./workflow-pickers";

const CARD = "space-y-3 rounded-2xl border bg-card p-4 shadow-surface";
const ICON = { agent: Bot, human: User, script: SquareTerminal };

/** The workflow definition: its diagram, one step's settings and the saved versions. */
export function WorkflowSetup({ workspace, project, workflow, runs, asked, agents, agentName, memberName, now }: {
  workspace: string;
  project: string;
  workflow: Workflow | undefined;
  runs: AgentTask[];
  asked: Map<string, WorkflowTaskModel>;
  agents: Agent[];
  agentName: (id: string) => string;
  memberName: (id: string) => string;
  now: number;
}) {
  const { t } = useT("zbs");
  const queryClient = useQueryClient();
  const [selected, setSelected] = useState(0);
  const [draft, setDraft] = useState<{ base: number; steps: WorkflowStep[] } | null>(null);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");

  const current = workflow?.versions[0];
  const saved = current?.steps ?? [];
  const suggested = saved.length === 0 && !draft;
  const steps = draft?.steps ?? (saved.length ? saved : stepsFromRuns(runs, agentName));
  const canEdit = workflow?.can_edit ?? false;
  const index = Math.max(0, Math.min(selected, steps.length - 1));
  const chosen = steps[index];
  const agentById = new Map(agents.map((a) => [a.id, a]));
  const modelOf = (step: WorkflowStep) => step.model || agentById.get(step.agent_id)?.model || t(($) => $.workflow.default_model);
  const unused = agents.filter((a) => !a.archived_at && !steps.some((step) => step.agent_id === a.id));
  const runtime = chosen?.kind === "agent" ? agentById.get(chosen.agent_id)?.runtime_id : undefined;
  const listed = useQuery(runtimeModelsOptions(runtime ?? null)).data?.models ?? [];
  const models = [...new Set([...listed.map((x) => x.id), ...agents.map((a) => a.model ?? ""), chosen?.model ?? ""])].filter(Boolean).sort();

  const change = (next: WorkflowStep[]) => {
    setError("");
    setDraft({ base: draft?.base ?? current?.version ?? 0, steps: next });
  };
  const patch = (value: Partial<WorkflowStep>) => change(steps.map((step, i) => (i === index ? { ...step, ...value } : step)));
  const move = (by: number) => {
    const next = [...steps];
    const [item] = next.splice(index, 1);
    if (item) next.splice(index + by, 0, item);
    change(next);
    setSelected(index + by);
  };
  const add = (step: WorkflowStep) => {
    change([...steps, step]);
    setSelected(steps.length);
  };
  const save = async () => {
    setSaving(true);
    setError("");
    try {
      await saveWorkflow(workspace, project, draft?.base ?? current?.version ?? 0, steps);
      await queryClient.invalidateQueries({ queryKey: ["zbs-workflow", workspace, project] });
      setDraft(null);
    } catch (e) {
      setError(e instanceof Error ? e.message : t(($) => $.workflow.save_failed));
    } finally {
      setSaving(false);
    }
  };
  const addButton = (kind: WorkflowStep["kind"], label: string, onClick: () => void, disabled = false) => {
    const Icon = ICON[kind];
    return (
      <Button size="sm" variant="outline" disabled={disabled} className={STEP_STYLE[kind].card} onClick={onClick}>
        <Icon aria-hidden="true" className={cn("size-3.5", STEP_STYLE[kind].text)} />
        {label}
      </Button>
    );
  };
  const field = (label: string, value: string, max: number, key: "name" | "note" | "label" | "return_label") => (
    <label className="flex min-w-0 flex-col gap-1">
      <span className="text-caption text-muted-foreground">{label}</span>
      <Input className="h-9" value={value} maxLength={max} onChange={(e) => patch({ [key]: e.target.value })} />
    </label>
  );

  return (
    <div className="space-y-4">
      <section className={CARD} aria-label={t(($) => $.workflow.diagram)}>
        <div className="flex flex-wrap items-center gap-2">
          <h2 className="text-body font-semibold">{t(($) => $.workflow.diagram)}</h2>
          <span className="text-caption text-muted-foreground">
            {suggested ? t(($) => $.workflow.suggested) : t(($) => $.workflow.version, { version: current?.version ?? 0 })}
          </span>
          {canEdit && (
            <span className="ml-auto flex gap-2">
              {draft && <Button size="sm" variant="ghost" onClick={() => { setDraft(null); setError(""); }}>{t(($) => $.workflow.discard)}</Button>}
              <Button size="sm" disabled={saving || steps.length === 0 || (!draft && !suggested)} onClick={() => void save()}>{t(($) => $.workflow.save)}</Button>
            </span>
          )}
        </div>
        {error && <p role="alert" className="text-destructive">{error}</p>}
        {steps.length === 0
          ? <p className="text-muted-foreground">{t(($) => $.workflow.empty)}</p>
          : <WorkflowDiagram steps={steps} runs={runs} asked={asked} modelOf={modelOf} agentName={agentName} selected={index} onSelect={setSelected} now={now} />}
        {canEdit && (
          <div className="flex flex-wrap items-center gap-2">
            <span className="text-caption text-muted-foreground">{t(($) => $.workflow.add_step)}</span>
            {addButton("agent", t(($) => $.workflow.kind_agent), () => {
              const agent = unused[0];
              if (agent) add(newStep({ kind: "agent", name: agent.name.slice(0, 80), agent_id: agent.id }));
            }, unused.length === 0)}
            {addButton("human", t(($) => $.workflow.kind_human), () => add(newStep({ kind: "human", name: t(($) => $.workflow.kind_human) })))}
            {addButton("script", t(($) => $.workflow.kind_script), () => add(newStep({ kind: "script", name: t(($) => $.workflow.kind_script) })))}
          </div>
        )}
      </section>
      {chosen && canEdit && (
        <section className={CARD} aria-label={t(($) => $.workflow.step_settings)}>
          <div className="flex flex-wrap items-center gap-2">
            <h2 className="text-body font-semibold">{t(($) => $.workflow.step_settings)}{" · "}{chosen.name}</h2>
            <span className="ml-auto flex gap-2">
              <Button size="sm" variant="outline" disabled={index === 0} onClick={() => move(-1)}>←</Button>
              <Button size="sm" variant="outline" disabled={index === steps.length - 1} onClick={() => move(1)}>→</Button>
              <Button size="sm" variant="ghost" onClick={() => change(steps.filter((_, i) => i !== index))}>{t(($) => $.workflow.remove)}</Button>
            </span>
          </div>
          <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
            {field(t(($) => $.workflow.step_name), chosen.name, 80, "name")}
            {field(t(($) => $.workflow.note), chosen.note, 200, "note")}
            {field(t(($) => $.workflow.label), chosen.label, 40, "label")}
            {field(t(($) => $.workflow.return_label), chosen.return_label, 40, "return_label")}
            {chosen.kind === "agent" && (
              <>
                <Picker
                  label={t(($) => $.workflow.kind_agent)}
                  value={chosen.agent_id}
                  choices={agents.filter((a) => a.id === chosen.agent_id || unused.includes(a)).map((a) => ({ key: a.id, label: a.name, hint: a.model ?? "" }))}
                  onSelect={(agent_id) => patch({ agent_id, model: "", thinking_level: "" })}
                />
                <Picker
                  label={t(($) => $.workflow.model)}
                  value={chosen.model}
                  allowCustom
                  choices={[{ key: "", label: t(($) => $.workflow.default_model), hint: agentById.get(chosen.agent_id)?.model ?? "" }, ...models.map((id) => ({ key: id, label: id }))]}
                  onSelect={(model) => patch({ model })}
                />
                <Picker
                  label={t(($) => $.workflow.thinking)}
                  value={chosen.thinking_level}
                  choices={["", "low", "medium", "high"].map((key) => ({ key, label: key || t(($) => $.workflow.default_model) }))}
                  onSelect={(thinking_level) => patch({ thinking_level })}
                />
              </>
            )}
          </div>
          <label className="flex items-center gap-2">
            <Checkbox checked={chosen.parallel} disabled={index === 0} onCheckedChange={(value) => patch({ parallel: value === true })} />
            <span className="text-caption">{t(($) => $.workflow.parallel)}</span>
          </label>
          {chosen.kind === "agent" && <p className="text-caption text-muted-foreground">{t(($) => $.workflow.model_hint)}</p>}
        </section>
      )}
      <section className={CARD} aria-label={t(($) => $.workflow.history)}>
        <h2 className="text-body font-semibold">{t(($) => $.workflow.history)}</h2>
        {!workflow?.versions.length && <p className="text-muted-foreground">{t(($) => $.workflow.no_history)}</p>}
        <ul className="space-y-1 text-caption">
          {workflow?.versions.map((v) => (
            <li key={v.version} className="border-t pt-1">
              <span className="font-semibold">{t(($) => $.workflow.version, { version: v.version })}</span>
              {" · "}{new Date(v.created_at).toLocaleString()}{" · "}{memberName(v.actor_id)}
              <span className="block font-mono text-muted-foreground">
                {v.steps.map((s) => (s.kind === "agent" ? `${s.name} [${s.model || t(($) => $.workflow.default_model)}${s.thinking_level ? ` · ${s.thinking_level}` : ""}]` : s.name)).join(" → ")}
              </span>
            </li>
          ))}
        </ul>
      </section>
    </div>
  );
}
