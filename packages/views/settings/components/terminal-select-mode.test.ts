import { describe, expect, it } from "vitest";
import { enableSelectMode } from "./terminal-select-mode";

function press(target: Element, init: MouseEventInit = {}) {
  const event = new MouseEvent("mousedown", { bubbles: true, cancelable: true, button: 0, ...init });
  target.dispatchEvent(event);
  return event;
}

describe("enableSelectMode", () => {
  it("replays a plain press with both force-selection modifiers", () => {
    const host = document.createElement("div");
    const screen = document.createElement("div");
    host.append(screen);
    const seen: MouseEvent[] = [];
    // Stands in for xterm's own listener, registered below the host.
    screen.addEventListener("mousedown", (e) => seen.push(e));
    const stop = enableSelectMode(host);

    // jsdom dispatches script events as untrusted; mark this one as real.
    const real = new MouseEvent("mousedown", { bubbles: true, cancelable: true, button: 0, clientX: 7 });
    Object.defineProperty(real, "isTrusted", { value: true });
    screen.dispatchEvent(real);

    expect(seen).toHaveLength(1);
    expect(seen[0]!.altKey).toBe(true);
    expect(seen[0]!.shiftKey).toBe(true);
    expect(seen[0]!.clientX).toBe(7);
    stop();
  });

  it("leaves events alone once switched off", () => {
    const host = document.createElement("div");
    const screen = document.createElement("div");
    host.append(screen);
    const seen: MouseEvent[] = [];
    screen.addEventListener("mousedown", (e) => seen.push(e));
    enableSelectMode(host)();

    press(screen);
    expect(seen).toHaveLength(1);
    expect(seen[0]!.altKey).toBe(false);
  });

  it("does not loop on its own replayed event", () => {
    const host = document.createElement("div");
    const screen = document.createElement("div");
    host.append(screen);
    let count = 0;
    screen.addEventListener("mousedown", () => count++);
    enableSelectMode(host);
    const real = new MouseEvent("mousedown", { bubbles: true, cancelable: true, button: 0 });
    Object.defineProperty(real, "isTrusted", { value: true });
    screen.dispatchEvent(real);
    expect(count).toBe(1);
  });
});
