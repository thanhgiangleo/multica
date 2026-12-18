// @vitest-environment node
import { expect, it } from "vitest";
import { AgentTaskSchema } from "./schemas";

const task = { id: "task", model_route: { model: "claude-sonnet-5-5", thinking: "high", fallback: false, source: "reported" } };
it("preserves model observations at the API boundary", () => {
  expect(AgentTaskSchema.parse(task).model_route).toEqual(task.model_route);
});
it("ignores malformed optional observations without dropping the task", () => {
  expect(AgentTaskSchema.parse({ ...task, model_route: { model: 123 } }).model_route).toBeUndefined();
  expect(AgentTaskSchema.parse({ id: "old-task" }).model_route).toBeUndefined();
});
