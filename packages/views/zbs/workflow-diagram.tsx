"use client";

import { useEffect, useRef, useState } from "react";
import type { AgentTask } from "@multica/core/types";
import type { WorkflowStep, WorkflowTaskModel } from "@multica/core/zbs";
import { Bot, SquareTerminal, User } from "@multica/ui/icons";
import { cn } from "@multica/ui/lib/utils";
import { useT } from "../i18n";
import {
  actualModel, durationSeconds, formatDuration, layout, modelMismatch, taskState, type StepState,
} from "./workflow-model";

const GUTTER = 132;
const COLUMN = 152;
const WIDTH = 132;
const LANE = 132;
const HEIGHT = 108;
const HEADER = 28;

const BORDER: Record<StepState, string> = {
  idle: "border-border", queued: "border-warning", running: "border-info ring-2 ring-info", done: "border-success",
  failed: "border-destructive", cancelled: "border-border",
};
const DOT: Record<StepState, string> = {
  idle: "bg-muted-foreground", queued: "bg-warning", running: "bg-info", done: "bg-success", failed: "bg-destructive",
  cancelled: "bg-muted-foreground",
};

export function useStateLabel() {
  const { t } = useT("zbs");
  return (state: StepState) => ({
    idle: t(($) => $.workflow.idle), queued: t(($) => $.workflow.queued), running: t(($) => $.workflow.running),
    done: t(($) => $.workflow.done), failed: t(($) => $.workflow.failed), cancelled: t(($) => $.workflow.cancelled),
  })[state];
}

/** A swimlane view of a workflow. Only agent steps have runs to report. */
export function WorkflowDiagram({ steps, runs, asked, modelOf, agentName, selected, onSelect, now }: {
  steps: WorkflowStep[];
  runs: AgentTask[];
  asked: Map<string, WorkflowTaskModel>;
  modelOf: (step: WorkflowStep) => string;
  agentName: (id: string) => string;
  selected: number;
  onSelect: (index: number) => void;
  now: number;
}) {
  const { t } = useT("zbs");
  const stateLabel = useStateLabel();
  const { lanes, nodes, columns } = layout(steps, modelOf);
  const width = GUTTER + columns * COLUMN;
  const height = HEADER + lanes.length * LANE;
  // Shrink a long workflow to fit the panel; below 70% it scrolls instead.
  const frame = useRef<HTMLDivElement>(null);
  const [room, setRoom] = useState(0);
  useEffect(() => {
    const element = frame.current;
    if (!element || typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(() => setRoom(element.clientWidth));
    observer.observe(element);
    return () => observer.disconnect();
  }, []);
  const scale = room ? Math.max(0.7, Math.min(1, room / width)) : 1;
  const left = (column: number) => GUTTER + column * COLUMN + (COLUMN - WIDTH) / 2;
  const top = (row: number) => HEADER + row * LANE + (LANE - HEIGHT) / 2;
  const mine = (step: WorkflowStep) => (step.agent_id ? runs.filter((x) => x.agent_id === step.agent_id) : []);
  const state = (step: WorkflowStep): StepState => {
    const last = mine(step).at(-1);
    return last ? taskState(last.status) : "idle";
  };
  const kindLabel = { agent: t(($) => $.workflow.kind_agent), human: t(($) => $.workflow.kind_human), script: t(($) => $.workflow.kind_script) };
  const ICON = { agent: Bot, human: User, script: SquareTerminal };

  const edges = nodes.flatMap((to) => {
    const previous = nodes.filter((from) => from.column === to.column - 1);
    const live = ["running", "queued"].includes(state(to.step));
    const x2 = left(to.column);
    const y2 = top(to.row) + HEIGHT / 2;
    const elbow = x2 - (COLUMN - WIDTH) / 2;
    const forward = previous.map((from, i) => ({
      key: `${from.column}-${from.row}-${to.column}-${to.row}`,
      d: `M${left(from.column) + WIDTH} ${top(from.row) + HEIGHT / 2} H${elbow} V${y2} H${x2 - 1}`,
      live, back: false, label: i === 0 ? to.step.label : "", x: x2 + WIDTH / 2, y: top(to.row) - 3,
    }));
    // Work goes back to the last agent that had it, past any script or approval.
    const earlier = nodes.filter((from) => from.column < to.column);
    const target = earlier.findLast((from) => from.step.kind === "agent") ?? previous[0];
    if (!to.step.return_label || !target) return forward;
    // The way back runs under both boxes, in the gap between lanes.
    const bottom = Math.max(top(to.row), top(target.row)) + HEIGHT + 10;
    return [...forward, {
      key: `back-${to.column}-${to.row}`,
      d: `M${left(to.column) + 24} ${top(to.row) + HEIGHT} V${bottom} H${left(target.column) + WIDTH - 24} V${top(target.row) + HEIGHT + 1}`,
      live: false, back: true, label: to.step.return_label, x: left(to.column) + WIDTH / 2, y: bottom + 2,
    }];
  });

  return (
    <div ref={frame} className="overflow-x-auto">
      <div className="relative" style={{ width, height, zoom: scale }}>
        {lanes.map((lane, row) => (
          <div
            key={lane.key}
            className={cn("absolute left-0 rounded-lg", row % 2 ? "bg-card" : "bg-muted")}
            style={{ top: HEADER + row * LANE, width, height: LANE }}
          >
            <div className="flex h-full flex-col justify-center px-3" style={{ width: GUTTER }}>
              <span className="text-body font-semibold">{kindLabel[lane.kind]}</span>
              <span className="truncate font-mono text-caption text-muted-foreground" title={lane.model}>
                {lane.kind === "agent" ? lane.model.slice(lane.model.lastIndexOf("/") + 1) : lane.kind === "script" ? t(($) => $.workflow.lane_script) : t(($) => $.workflow.lane_human)}
              </span>
            </div>
          </div>
        ))}
        {Array.from({ length: columns }, (_, column) => (
          <span key={column} className="absolute top-1 text-center text-caption font-semibold text-muted-foreground" style={{ left: left(column), width: WIDTH }}>
            {column + 1}
          </span>
        ))}
        <svg width={width} height={height} className="pointer-events-none absolute inset-0" aria-hidden="true">
          <defs>
            <marker id="zbs-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto">
              <path d="M0 0 L8 4 L0 8 Z" className="fill-muted-foreground" />
            </marker>
          </defs>
          {edges.map((edge) => (
            <g key={edge.key}>
              <path
                d={edge.d} fill="none" strokeWidth="1.5" markerEnd="url(#zbs-arrow)"
                strokeDasharray={edge.back || edge.live ? "6 4" : undefined}
                className={edge.live ? "stroke-info" : edge.back ? "stroke-warning" : "stroke-muted-foreground"}
              >
                {edge.live && <animate attributeName="stroke-dashoffset" from="20" to="0" dur="0.8s" repeatCount="indefinite" />}
              </path>
              {edge.label && (
                <text x={edge.x} y={edge.y} textAnchor="middle" paintOrder="stroke" strokeWidth="4" className="fill-foreground stroke-card text-caption font-medium">{edge.label}</text>
              )}
            </g>
          ))}
        </svg>
        <ol>
          {nodes.map(({ step, column, row }, index) => {
            const history = mine(step);
            const last = history.at(-1);
            const current = state(step);
            const human = step.kind === "human";
            const Icon = ICON[step.kind];
            const spent = history.reduce((sum, x) => sum + durationSeconds(x, now), 0);
            const wrong = last && modelMismatch(last, asked.get(last.id));
            return (
              <li key={`${column}-${row}`} className="absolute" style={{ left: left(column), top: top(row), width: WIDTH, height: HEIGHT }}>
                <button
                  type="button"
                  aria-pressed={selected === index}
                  onClick={() => onSelect(index)}
                  title={step.kind === "agent" ? agentName(step.agent_id) : step.note}
                  className={cn(
                    "flex size-full flex-col gap-0.5 overflow-hidden border-2 p-2 text-left shadow-surface",
                    human && "rounded-2xl border-foreground bg-foreground text-background",
                    step.kind === "script" && "rounded-md border-dashed border-muted-foreground bg-background",
                    step.kind === "agent" && cn("rounded-xl bg-card", BORDER[current]),
                    selected === index && "outline-2 outline-offset-2 outline-ring",
                  )}
                >
                  <span className="flex items-center gap-1 text-caption font-semibold">
                    <Icon aria-hidden="true" className="size-3.5 shrink-0" />
                    {kindLabel[step.kind]}
                    {step.kind === "agent" && history.length > 0 && (
                      <span className="ml-auto flex items-center gap-1">
                        {history.length > 1 && <span>×{history.length}</span>}
                        <span className="relative flex size-2.5">
                          {current === "running" && <span className={cn("absolute inset-0 rounded-full opacity-60 motion-safe:animate-ping", DOT[current])} />}
                          <span className={cn("relative size-2.5 rounded-full", DOT[current])} />
                        </span>
                      </span>
                    )}
                  </span>
                  <span className="truncate text-body font-semibold">{step.name}</span>
                  <span className={cn("line-clamp-2 text-caption", human ? "opacity-80" : "text-muted-foreground")}>
                    {step.note || (step.kind === "agent" ? agentName(step.agent_id) : "")}
                  </span>
                  {step.kind === "agent" && (
                    <span className={cn("mt-auto truncate text-caption", wrong && "text-destructive")}>
                      {wrong ? t(($) => $.workflow.ran_with, { model: actualModel(last) })
                        : history.length ? `${stateLabel(current)} · ${formatDuration(spent)}` : stateLabel(current)}
                    </span>
                  )}
                </button>
              </li>
            );
          })}
        </ol>
      </div>
    </div>
  );
}
