// @vitest-environment jsdom
import { cleanup, screen } from "@testing-library/react";
import { afterEach, describe, expect, it } from "vitest";
import { TooltipProvider } from "@multica/ui/components/ui/tooltip";
import type { ChatPendingTask } from "@multica/core/types";
import { renderWithI18n } from "../../test/i18n";
import { TaskStatusPill } from "./task-status-pill";

afterEach(cleanup);

const route = { model: "openai/cc/claude-sonnet-5-5", thinking: "high", fallback: false, source: "reported" };
const view = (pendingTask: ChatPendingTask) =>
  renderWithI18n(
    <TooltipProvider>
      <TaskStatusPill pendingTask={pendingTask} taskMessages={[]} availability="online" />
    </TooltipProvider>,
  );

describe("TaskStatusPill model chip", () => {
  it("shows the model and thinking beside the running status", () => {
    view({ task_id: "t", status: "running", created_at: new Date().toISOString(), model_route: route });
    expect(screen.getByText("claude-sonnet-5-5 · high")).toBeTruthy();
  });

  it("marks a confirmed fallback", () => {
    view({
      task_id: "t", status: "running", created_at: new Date().toISOString(),
      model_route: { model: "direct/qwen3.8-27b", thinking: "high", fallback: true, fallback_source: "hermes", source: "reported" },
    });
    expect(screen.getByText("qwen3.8-27b · high")).toBeTruthy();
    expect(screen.getByText("Fallback")).toBeTruthy();
  });

  it("keeps the chip out of the live region so a route change is not announced as a status change", () => {
    const { container } = view({ task_id: "t", status: "running", created_at: new Date().toISOString(), model_route: route });
    const chip = container.querySelector("[data-model-route]");
    expect(chip).not.toBeNull();
    expect(chip?.closest("[aria-live]")).toBeNull();
    expect(container.querySelector("[aria-live]")).not.toBeNull();
  });

  it("shows nothing before the run starts or when no route was reported", () => {
    const { container, rerender } = view({ task_id: "t", status: "queued", created_at: new Date().toISOString(), model_route: route });
    expect(container.querySelector("[data-model-route]")).toBeNull();
    rerender(
      <TooltipProvider>
        <TaskStatusPill pendingTask={{ task_id: "t", status: "running", created_at: new Date().toISOString() }} taskMessages={[]} availability="online" />
      </TooltipProvider>,
    );
    expect(container.querySelector("[data-model-route]")).toBeNull();
  });
});
