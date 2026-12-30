// @vitest-environment node
import { describe, expect, it } from "vitest";
import type { AgentTask } from "@multica/core/types";
import { buildActivity, layout, modelMismatch, newStep, stepsFromRuns, toCSV, waitingOn } from "./workflow-model";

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

  it("folds a run's own comments into its card and keeps people's actions", () => {
    const events = buildActivity([task("a", "2026-01-01T00:00:00Z")], [
      { type: "comment", id: "c1", actor_type: "agent", actor_id: "a", created_at: "2026-01-01T00:01:00Z", content: "**done**", source_task_id: "2026-01-01T00:00:00Z" },
      { type: "comment", id: "c2", actor_type: "member", actor_id: "u", created_at: "2026-01-01T00:02:00Z", content: "ok" },
      { type: "activity", id: "s", actor_type: "system", actor_id: "", created_at: "2025-12-31T00:00:00Z", action: "status_changed", details: { from: "todo", to: "done" } },
    ] as never);
    expect(events.map((e) => [e.type, e.kind])).toEqual([["status", "script"], ["run", "agent"], ["comment", "human"]]);
    expect(events[1]).toMatchObject({ output: "done" });
  });

  it("reads who is waited on only from a labelled comment that is still open", () => {
    const comment = (id: string, at: string, content: string) => ({ type: "comment", id, actor_type: "member", actor_id: "u", created_at: at, content });
    const ask = comment("ask", "2026-01-01T00:00:00Z", "- **Người xử lý:** 👤 Owner\n\n**Cần:**\n\nCheck the logs");
    const note = comment("note", "2026-01-02T00:00:00Z", "Cần thêm thời gian");
    expect(waitingOn("done", [ask] as never)).toBeNull();
    expect(waitingOn("blocked", [ask, note] as never)).toMatchObject({ who: "Owner", what: "Check the logs", target: "ask", approval: false });
    const resumed = { type: "activity", id: "s", actor_type: "system", actor_id: "", created_at: "2026-01-01T12:00:00Z", action: "status_changed", details: { from: "blocked", to: "in_progress" } };
    expect(waitingOn("cho_duyet_fix", [ask, resumed, note] as never)).toMatchObject({ who: "", what: "", target: "note", approval: true });
  });

  it("does not count a scripted comment from a member account as a person", () => {
    const comment = (id: string, content: string) => ({ type: "comment", id, actor_type: "member", actor_id: "u", created_at: "2026-01-01T00:00:00Z", content });
    const events = buildActivity([], [comment("a", "[SRE check 1]\nstill failing"), comment("b", "### ⛔ Blocked"), comment("c", "please retry [SRE]")] as never);
    expect(events.map((e) => e.kind)).toEqual(["script", "script", "human"]);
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
