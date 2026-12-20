// @vitest-environment jsdom
import { cleanup, screen } from "@testing-library/react";
import { afterEach, expect, it } from "vitest";
import { renderWithI18n } from "../../test/i18n";
import { ModelRouteChip, shortModelName } from "./model-route-chip";

afterEach(cleanup);

it("shortens route prefixes without guessing a model family", () => {
  expect(shortModelName("openai/cc/claude-sonnet-5-5")).toBe("claude-sonnet-5-5");
  expect(shortModelName("direct/qwen3.8-27b")).toBe("qwen3.8-27b");
});

it("renders the latest model and thinking, updating when a fallback arrives", () => {
  const view = renderWithI18n(<ModelRouteChip route={{model: "openai/cc/claude-sonnet-5-5", thinking: "high", fallback: false, source: "reported"}} />);
  expect(screen.getByText("claude-sonnet-5-5 · high")).toBeTruthy();
  view.rerender(<ModelRouteChip route={{model: "direct/qwen3.8-27b", thinking: "low", fallback: true, source: "reported"}} />);
  expect(screen.getByText("qwen3.8-27b · low")).toBeTruthy();
  expect(screen.getByText("Fallback")).toBeTruthy();
  expect(screen.queryByText("claude-sonnet-5-5 · high")).toBeNull();
});

it("does not show a question mark as a thinking level when none was reported", () => {
  renderWithI18n(<ModelRouteChip route={{model: "alias", fallback: false, source: "configured"}} />);
  expect(screen.getByLabelText("alias")).toBeTruthy();
  expect(screen.queryByText("alias · ?")).toBeNull();
});

it("does not invent a chip when no observation exists", () => {
  const { container } = renderWithI18n(<ModelRouteChip route={undefined} />);
  expect(container.querySelector("[data-model-route]")).toBeNull();
});

it("marks configuration-only values instead of presenting them as observed", () => {
  const { container } = renderWithI18n(<ModelRouteChip route={{model: "configured-alias", fallback: false, source: "configured"}} />);
  expect(container.querySelector("[data-model-route]")?.className).toContain("border-dashed");
});
