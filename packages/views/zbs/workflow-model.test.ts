// @vitest-environment node
import { describe, expect, it } from "vitest";
import type { AgentTask } from "@multica/core/types";
import { layout, modelMismatch, newStep, stepsFromRuns, toCSV } from "./workflow-model";

const task = (agent_id: string, created_at: string, model = "") =>
  ({ id: created_at, agent_id, created_at, usage: model ? [{ model }] : [] }) as unknown as AgentTask;

describe("workflow model", () => {
  it("drafts one step per agent in order of first appearance", () => {
    const steps = stepsFromRuns([task("b", "2"), task("a", "1"), task("a", "3")], (id) => `agent ${id}`);
    expect(steps.map((s) => s.agent_id)).toEqual(["a", "b"]);
  });

  it("places scripts, agent models and humans in their own rows", () => {
    const { lanes, nodes, columns } = layout([
      newStep({ kind: "script", name: "collect" }),
      newStep({ kind: "agent", name: "watch", agent_id: "a", parallel: true }),
      newStep({ kind: "human", name: "approve" }),
    ], () => "model-a");
    expect(lanes.map((l) => l.kind)).toEqual(["script", "agent", "human"]);
    expect(nodes.map((n) => [n.column, n.row])).toEqual([[0, 0], [0, 1], [1, 2]]);
    expect(columns).toBe(2);
  });

  it("flags a run that used a different model than asked", () => {
    const asked = { model: "vendor/model-a" } as never;
    expect(modelMismatch(task("a", "1", "model-b"), asked)).toBe(true);
    expect(modelMismatch(task("a", "1", "model-a"), asked)).toBe(false);
    expect(modelMismatch(task("a", "1"), asked)).toBe(false);
  });

  it("defuses spreadsheet formulas in the export", () => {
    expect(toCSV([["=1+1", 'say "hi"']])).toBe('"\'=1+1","say ""hi"""');
  });
});
