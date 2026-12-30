"use client";

import { useEffect, useRef, useState } from "react";
import type { WorkflowStep } from "@multica/core/zbs";
import { Bot, SquareTerminal, User } from "@multica/ui/icons";
import { cn } from "@multica/ui/lib/utils";
import { useT } from "../i18n";
import { layout, STEP_STYLE, type StepState } from "./workflow-model";

const GUTTER = 132;
const COLUMN = 152;
const WIDTH = 132;
const LANE = 132;
const HEIGHT = 108;
const HEADER = 28;

export function useStateLabel() {
  const { t } = useT("zbs");
  return (state: StepState) => ({
    idle: t(($) => $.workflow.idle), queued: t(($) => $.workflow.queued), running: t(($) => $.workflow.running),
    done: t(($) => $.workflow.done), failed: t(($) => $.workflow.failed), cancelled: t(($) => $.workflow.cancelled),
  })[state];
}

/** A swimlane view of a workflow definition; runs are shown per issue, not here. */
export function WorkflowDiagram({ steps, modelOf, agentName, selected, onSelect }: {
  steps: WorkflowStep[];
  modelOf: (step: WorkflowStep) => string;
  agentName: (id: string) => string;
  selected: number;
  onSelect: (index: number) => void;
}) {
  const { t } = useT("zbs");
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
  const kindLabel = { agent: t(($) => $.workflow.kind_agent), human: t(($) => $.workflow.kind_human), script: t(($) => $.workflow.kind_script) };
  const ICON = { agent: Bot, human: User, script: SquareTerminal };

  const edges = nodes.flatMap((to) => {
    const previous = nodes.filter((from) => from.column === to.column - 1);
    const x2 = left(to.column);
    const y2 = top(to.row) + HEIGHT / 2;
    const elbow = x2 - (COLUMN - WIDTH) / 2;
    const forward = previous.map((from, i) => ({
      key: `${from.column}-${from.row}-${to.column}-${to.row}`,
      d: `M${left(from.column) + WIDTH} ${top(from.row) + HEIGHT / 2} H${elbow} V${y2} H${x2 - 1}`,
      back: false, label: i === 0 ? to.step.label : "", x: x2 + WIDTH / 2, y: top(to.row) - 3,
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
      back: true, label: to.step.return_label, x: left(to.column) + WIDTH / 2, y: bottom + 2,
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
                strokeDasharray={edge.back ? "6 4" : undefined}
                className={edge.back ? "stroke-warning" : "stroke-muted-foreground"}
              >
              </path>
              {edge.label && (
                <text x={edge.x} y={edge.y} textAnchor="middle" paintOrder="stroke" strokeWidth="4" className="fill-foreground stroke-card text-caption font-medium">{edge.label}</text>
              )}
            </g>
          ))}
        </svg>
        <ol>
          {nodes.map(({ step, column, row }, index) => {
            const Icon = ICON[step.kind];
            return (
              <li key={`${column}-${row}`} className="absolute" style={{ left: left(column), top: top(row), width: WIDTH, height: HEIGHT }}>
                <button
                  type="button"
                  aria-pressed={selected === index}
                  onClick={() => onSelect(index)}
                  title={step.kind === "agent" ? agentName(step.agent_id) : step.note}
                  className={cn(
                    "flex size-full flex-col gap-0.5 overflow-hidden border-2 p-2 text-left shadow-surface",
                    "rounded-xl",
                    STEP_STYLE[step.kind].card,
                    selected === index && "outline-2 outline-offset-2 outline-ring",
                  )}
                >
                  <span className="flex items-center gap-1 text-caption font-semibold">
                    <Icon aria-hidden="true" className={cn("size-3.5 shrink-0", STEP_STYLE[step.kind].text)} />
                    {kindLabel[step.kind]}
                  </span>
                  <span className="truncate text-body font-semibold">{step.name}</span>
                  <span className="line-clamp-2 text-caption text-muted-foreground">
                    {step.note || (step.kind === "agent" ? agentName(step.agent_id) : "")}
                  </span>
                </button>
              </li>
            );
          })}
        </ol>
      </div>
    </div>
  );
}
