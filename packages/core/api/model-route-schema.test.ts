// @vitest-environment node
import { expect, it } from "vitest";
import { promotePendingChatTask } from "../chat/pending";
import { AgentTaskSchema, ChatPendingTaskSchema, ChatMessageSchema } from "./schemas";

it("retains response evidence on a completed chat reply", () => {
  const route = { model: "provider/model-b", requested: "alias", response_model: "provider/model-b", evidence: "response", thinking: "high", source: "reported", fallback: false };
  const reply = { id: "m", chat_session_id: "s", role: "assistant", content: "done", model_route: route };
  expect(ChatMessageSchema.parse(reply).model_route).toEqual(route);
  expect(AgentTaskSchema.parse({ id: "t", model_route: route }).model_route).toEqual(route);
  expect(ChatMessageSchema.parse({ ...reply, model_route: { model: 7 } }).model_route).toBeUndefined();
});

const task = { id: "task", model_route: { model: "claude-sonnet-5-5", thinking: "high", fallback: false, source: "reported" } };
it("preserves model observations at the API boundary", () => {
  expect(AgentTaskSchema.parse(task).model_route).toEqual(task.model_route);
});
it("ignores malformed optional observations without dropping the task", () => {
  expect(AgentTaskSchema.parse({ ...task, model_route: { model: 123 } }).model_route).toBeUndefined();
  expect(AgentTaskSchema.parse({ id: "old-task" }).model_route).toBeUndefined();
});

const pending = { task_id: "t1", status: "running", created_at: "2026-12-18T00:00:00Z", model_route: task.model_route };
it("keeps the route on the chat pending-task response", () => {
  expect(ChatPendingTaskSchema.parse(pending).model_route).toEqual(task.model_route);
});
it("drops a malformed chat route without losing the pending task", () => {
  const parsed = ChatPendingTaskSchema.parse({ ...pending, model_route: { model: 7 } });
  expect(parsed.model_route).toBeUndefined();
  expect(parsed.task_id).toBe("t1");
  expect(ChatPendingTaskSchema.parse({ task_id: "old", status: "running" }).model_route).toBeUndefined();
});
it("does not lose the route when a lifecycle event promotes the same task", () => {
  expect(promotePendingChatTask(ChatPendingTaskSchema.parse(pending), "t1", "running").model_route).toEqual(task.model_route);
});
