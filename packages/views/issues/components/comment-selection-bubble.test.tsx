import { render, screen, waitFor, cleanup } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { CommentSelectionBubble } from "./comment-selection-bubble";

beforeEach(() => {
  Object.defineProperty(document.documentElement, "clientWidth", { configurable: true, value: 1024 });
  Object.defineProperty(document.documentElement, "clientHeight", { configurable: true, value: 768 });
  vi.spyOn(HTMLElement.prototype, "offsetWidth", "get").mockReturnValue(24);
  vi.spyOn(HTMLElement.prototype, "offsetHeight", "get").mockReturnValue(24);
});
afterEach(() => { cleanup(); vi.restoreAllMocks(); });

function fixture(tops: number[], right = 1024) {
  const source = document.createElement("div");
  source.textContent = "Selected text";
  document.body.append(source);
  const geometry = { right, tops };
  vi.spyOn(source, "getBoundingClientRect").mockImplementation(() => new DOMRect(10, 10, geometry.right - 10, 700));
  const ranges = tops.map((_, i) => {
    const range = document.createRange();
    range.selectNodeContents(source);
    range.getBoundingClientRect = () => new DOMRect(10, geometry.tops[i], 120, 20);
    return range;
  });
  const view = render(<>{ranges.map((range, i) =>
    <CommentSelectionBubble key={i} range={range} source={source} owner="test" markerRanges={ranges}>
      <button>{i + 1}</button>
    </CommentSelectionBubble>,
  )}</>);
  return { geometry, source, dispose: () => { view.unmount(); source.remove(); } };
}

// Real Floating UI middleware, with only browser geometry supplied by jsdom.
describe("annotation marker layout", () => {
  it("keeps a visible quote's marker visible at the viewport's right edge", async () => {
    const { dispose } = fixture([100]);
    const marker = await screen.findByRole("button", { name: "1" });
    expect(marker).toBeVisible();
    expect(parseFloat(marker.parentElement!.style.left)).toBeLessThanOrEqual(992);
    dispose();
  });

  it("tracks range movement without a resize event and hides offscreen quotes", async () => {
    const { geometry, dispose } = fixture([100], 600);
    const marker = await screen.findByRole("button", { name: "1" });
    const overlay = marker.parentElement!;
    await waitFor(() => expect(overlay.style.top).toBe("100px"));
    geometry.tops[0] = 240;
    await waitFor(() => expect(overlay.style.top).toBe("240px"));
    geometry.tops[0] = -100;
    await waitFor(() => expect(marker).not.toBeVisible());
    geometry.tops[0] = 300;
    await waitFor(() => expect(marker).toBeVisible());
    dispose();
  });

  it("stacks nearby markers without clamping them onto each other at the bottom", async () => {
    const { dispose } = fixture([740, 741]);
    const first = await screen.findByRole("button", { name: "1" });
    const second = await screen.findByRole("button", { name: "2" });
    expect(parseFloat(second.parentElement!.style.top) - parseFloat(first.parentElement!.style.top)).toBe(28);
    dispose();
  });
});


describe("annotation editor layout", () => {
  it("keeps the note focused above the mobile keyboard when its quote is clipped", async () => {
    const viewport = new EventTarget();
    const geometry = { width: 390, height: 768, offsetTop: 0, offsetLeft: 0, scale: 1 };
    for (const key of Object.keys(geometry) as (keyof typeof geometry)[]) {
      Object.defineProperty(viewport, key, { get: () => geometry[key] });
    }
    vi.stubGlobal("visualViewport", viewport);
    vi.spyOn(HTMLElement.prototype, "offsetWidth", "get").mockReturnValue(320);
    vi.spyOn(HTMLElement.prototype, "offsetHeight", "get").mockReturnValue(80);
    const source = document.createElement("div");
    source.textContent = "Selected text below the visible viewport";
    document.body.append(source);
    const range = document.createRange();
    range.selectNodeContents(source);
    range.getBoundingClientRect = () => new DOMRect(40, 620, 120, 20);
    const view = render(<CommentSelectionBubble range={range} source={source} owner="test" keepVisibleWhenDetached>
      <textarea aria-label="Annotation note" />
    </CommentSelectionBubble>);
    try {
      const input = await screen.findByRole("textbox", { name: "Annotation note" });
      const overlay = input.parentElement!;
      input.focus();
      geometry.height = 300;
      geometry.offsetTop = 60;
      viewport.dispatchEvent(new Event("resize"));
      await waitFor(() => {
        expect(input).toBeVisible();
        expect(parseFloat(overlay.style.top)).toBeGreaterThanOrEqual(68);
        expect(parseFloat(overlay.style.top) + 80).toBeLessThanOrEqual(352);
      });
      expect(input).toHaveFocus();
    } finally { view.unmount(); source.remove(); vi.unstubAllGlobals(); }
  });

  it("keeps the portaled editor inside its source scroll panel", async () => {
    const panel = document.createElement("div");
    panel.style.cssText = "position: relative; overflow: auto; width: 500px; height: 700px;";
    const source = document.createElement("div");
    source.textContent = "Selected text near the left edge";
    panel.append(source);
    document.body.append(panel);
    vi.spyOn(panel, "getBoundingClientRect").mockReturnValue(new DOMRect(400, 0, 500, 700));
    for (const [key, value] of Object.entries({ clientWidth: 500, clientHeight: 700, offsetWidth: 500, offsetHeight: 700 })) {
      Object.defineProperty(panel, key, { configurable: true, value });
    }
    vi.spyOn(source, "getBoundingClientRect").mockReturnValue(new DOMRect(420, 100, 460, 500));
    const range = document.createRange();
    range.selectNodeContents(source);
    range.getBoundingClientRect = () => new DOMRect(420, 100, 100, 20);
    vi.spyOn(HTMLElement.prototype, "offsetWidth", "get").mockReturnValue(320);
    const view = render(<CommentSelectionBubble range={range} source={source} owner="test">
      <textarea aria-label="Annotation note" />
    </CommentSelectionBubble>);
    try {
      const input = await screen.findByRole("textbox", { name: "Annotation note" });
      // Centering on the quote alone would put the editor at x=310, over
      // Inbox's list. Its reference clipping ancestors provide the boundary.
      await waitFor(() => expect(parseFloat(input.parentElement!.style.left)).toBe(408));
    } finally { view.unmount(); panel.remove(); }
  });
});
