"use client";

import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { api } from "@multica/core/api";
import type { AgentTask } from "@multica/core/types";
import type { WorkflowStep, WorkflowTaskModel } from "@multica/core/zbs";
import { Bot, Check, SquareTerminal, User } from "@multica/ui/icons";
import { cn } from "@multica/ui/lib/utils";
import { TranscriptButton } from "../common/task-transcript";
import { useT } from "../i18n";
import { useStateLabel } from "./workflow-diagram";
import {
  actualModel, durationSeconds, formatDuration, inputUsage, STEP_STYLE, taskState, tokens, type ActivityEvent, type StepState,
} from "./workflow-model";

const ICON = { agent: Bot, human: User, script: SquareTerminal };
const DOT: Record<StepState, string> = {
  idle: "bg-muted-foreground", queued: "bg-muted-foreground", running: "bg-info", done: "bg-success",
  failed: "bg-destructive", cancelled: "bg-muted-foreground",
};

/** The last few things a running agent did. */
function Live({ task }: { task: AgentTask }) {
  const { t } = useT("zbs");
  const messages = useQuery({
    queryKey: ["zbs-workflow-live", task.id],
    queryFn: () => api.listTaskMessages(task.id),
    refetchInterval: 3_000,
  }).data ?? [];
  const recent = messages.filter((m) => m.type === "tool_use" || (m.type === "text" && m.content)).slice(-3);
  return (
    <div className="rounded-md bg-card p-2 font-mono text-caption">
      <p className="font-sans font-semibold text-info">{t(($) => $.workflow.now_doing)}</p>
      {recent.length === 0 && <p className="text-muted-foreground">…</p>}
      {recent.map((m) => (
        <p key={m.seq} className="truncate">{m.type === "tool_use" ? `▸ ${m.tool ?? ""} ${JSON.stringify(m.input ?? {})}` : m.content}</p>
      ))}
    </div>
  );
}

function Excerpt({ text }: { text: string }) {
  const { t } = useT("zbs");
  const [open, setOpen] = useState(false);
  return (
    <div>
      <p className={cn("whitespace-pre-line text-body", open ? "max-h-96 overflow-y-auto" : "line-clamp-3")}>{text}</p>
      {text.length > 220 && (
        <button type="button" className="text-caption text-brand" onClick={() => setOpen(!open)}>
          {open ? t(($) => $.workflow.show_less) : t(($) => $.workflow.show_more)}
        </button>
      )}
    </div>
  );
}

/** Which stages of the saved workflow this issue has been through. */
export function StageStrip({ steps, runs }: { steps: WorkflowStep[]; runs: AgentTask[] }) {
  return (
    <ol className="flex flex-wrap items-center gap-1">
      {steps.map((step, index) => {
        const mine = runs.filter((x) => step.agent_id && x.agent_id === step.agent_id);
        const last = mine.at(-1);
        const state = last ? taskState(last.status) : "idle";
        const Icon = ICON[step.kind];
        return (
          <li key={`${index}-${step.name}`} className="flex items-center gap-1">
            {index > 0 && <span aria-hidden="true" className="text-muted-foreground">→</span>}
            <span
              className={cn(
                "flex items-center gap-1 rounded-full border px-2 py-0.5 text-caption",
                STEP_STYLE[step.kind].card,
                step.kind === "agent" && !last && "border-dashed bg-transparent opacity-60",
                state === "running" && "ring-2 ring-info",
              )}
            >
              <Icon aria-hidden="true" className={cn("size-3", STEP_STYLE[step.kind].text)} />
              {step.name}
              {state === "done" && <Check aria-hidden="true" className="size-3 text-success" />}
              {(state === "failed" || state === "running") && (
                <span aria-hidden="true" className={cn("size-2 rounded-full", DOT[state], state === "running" && "motion-safe:animate-pulse")} />
              )}
              {mine.length > 1 && <span>×{mine.length}</span>}
            </span>
          </li>
        );
      })}
    </ol>
  );
}

export function WorkflowActivity({ events, steps, asked, agentName, memberName, now }: {
  events: ActivityEvent[];
  steps: WorkflowStep[];
  asked: Map<string, WorkflowTaskModel>;
  agentName: (id: string) => string;
  memberName: (id: string) => string;
  now: number;
}) {
  const { t } = useT("zbs");
  const stateLabel = useStateLabel();
  const kindLabel = { agent: t(($) => $.workflow.kind_agent), human: t(($) => $.workflow.kind_human), script: t(($) => $.workflow.kind_system) };
  const who = (event: ActivityEvent) =>
    event.type === "run" ? agentName(event.run.agent_id)
      : event.kind === "agent" ? agentName(event.actorId)
        : event.kind === "human" ? memberName(event.actorId)
          // A scripted comment names the account it was posted with.
          : event.type === "comment" ? t(($) => $.workflow.script_via, { who: memberName(event.actorId) }) : kindLabel.script;
  if (events.length === 0) return <p className="text-muted-foreground">{t(($) => $.workflow.no_activity)}</p>;
  let number = 0;
  return (
    <ol className="space-y-0">
      {events.map((event, index) => {
        const Icon = ICON[event.kind];
        const style = STEP_STYLE[event.kind];
        const run = event.type === "run" ? event.run : null;
        const state = run ? taskState(run.status) : null;
        const step = run ? (asked.get(run.id)?.step_name ?? steps.find((s) => s.agent_id === run.agent_id)?.name) : undefined;
        if (run) number += 1;
        const at = new Date(event.at);
        return (
          <li key={event.id} id={`zbs-activity-${event.id}`} className="flex gap-3">
            <span className="w-20 shrink-0 pt-2 text-right text-caption tabular-nums text-muted-foreground">
              {at.toLocaleTimeString()}
              <span className="block">{at.toLocaleDateString()}</span>
            </span>
            <span className="flex shrink-0 flex-col items-center">
              <span className={cn("relative mt-1 flex size-8 items-center justify-center rounded-full border-2", style.card)}>
                {state === "running" && <span aria-hidden="true" className="absolute inset-0 rounded-full border-2 border-info motion-safe:animate-ping" />}
                <Icon aria-hidden="true" className={cn("size-4", style.text)} />
              </span>
              {index < events.length - 1 && <span aria-hidden="true" className="w-px flex-1 bg-border" />}
            </span>
            <div className="min-w-0 flex-1 pb-3">
              {run && state ? (
                <article className={cn("space-y-2 rounded-xl border-l-4 p-3 shadow-surface", style.card)}>
                  <header className="flex flex-wrap items-center gap-x-3 gap-y-1">
                    <span className="text-body font-semibold">{number}. {step || who(event)}</span>
                    <span className="text-caption text-muted-foreground">{kindLabel.agent} · {who(event)}</span>
                    <span className="ml-auto flex items-center gap-1 text-caption font-semibold">
                      <span aria-hidden="true" className={cn("size-2 rounded-full", DOT[state])} />
                      {stateLabel(state)} · {formatDuration(durationSeconds(run, now))}
                    </span>
                    <TranscriptButton task={run} agentName={who(event)} isLive={state === "running"} />
                  </header>
                  {run.trigger_summary && (
                    <p className="truncate text-caption text-muted-foreground" title={run.trigger_summary}>
                      {t(($) => $.workflow.why)}: {run.trigger_summary}
                    </p>
                  )}
                  {state === "running" && <Live task={run} />}
                  {run.error && <p className="text-body text-destructive">{run.error}</p>}
                  {event.type === "run" && event.output && <Excerpt text={event.output} />}
                  <p className="font-mono text-caption text-muted-foreground">
                    {t(($) => $.workflow.run_usage, { model: actualModel(run) || asked.get(run.id)?.model || "—", tokens: (inputUsage([run]).total + tokens(run).output).toLocaleString() })}
                  </p>
                </article>
              ) : event.type === "status" ? (
                <p className="pt-2 text-body">
                  <span className="font-semibold">{who(event)}</span>{" "}
                  <span className="text-muted-foreground">{t(($) => $.workflow.status_change, { from: event.from, to: event.to })}</span>
                </p>
              ) : event.type === "comment" ? (
                <article className={cn("space-y-1 rounded-xl border-l-4 p-3", style.card)}>
                  <p className="text-body font-semibold">{who(event)} {event.kind !== "script" && <span className="text-caption font-normal text-muted-foreground">{kindLabel[event.kind]}</span>}</p>
                  <Excerpt text={event.text} />
                </article>
              ) : null}
            </div>
          </li>
        );
      })}
    </ol>
  );
}
