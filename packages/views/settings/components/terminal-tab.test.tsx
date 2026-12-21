import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, assert, beforeEach, describe, expect, it, vi } from "vitest";
import { renderWithI18n } from "../../test/i18n";
import { TerminalTab } from "./terminal-tab";

const { createTicket, dispose, focus } = vi.hoisted(() => ({
  createTicket: vi.fn<() => Promise<{ ticket: string }>>(),
  dispose: vi.fn(),
  focus: vi.fn(),
}));

vi.mock("@multica/core/paths", () => ({ useCurrentWorkspace: () => ({ id: "ws-1" }) }));
vi.mock("@multica/core/api", () => ({
  api: {
    getTerminalStatus: async () => ({ enabled: true, label: "Test host" }),
    createTerminalTicket: createTicket,
  },
}));
vi.mock("@multica/core/realtime", () => ({
  useWS: () => ({ collabUrl: "wss://example.test/collab" }),
  terminalUrlFromCollabUrl: () => "wss://example.test/terminal",
}));
vi.mock("./terminal-preview-tab", () => ({ TerminalPreviewTab: () => null }));
vi.mock("@xterm/xterm", () => ({
  Terminal: class {
    open() {}
    loadAddon() {}
    attachCustomKeyEventHandler() {}
    attachCustomWheelEventHandler() {}
    onData() {}
    dispose = dispose;
    focus = focus;
  },
}));
vi.mock("@xterm/addon-fit", () => ({ FitAddon: class { fit() {} } }));
vi.mock("@xterm/addon-clipboard", () => ({ ClipboardAddon: class {} }));

class TestSocket {
  static instances: TestSocket[] = [];
  static OPEN = 1;
  readyState = 0;
  close = vi.fn();
  send = vi.fn();
  onopen?: () => void;

  constructor(readonly url: string) {
    TestSocket.instances.push(this);
  }

  open() {
    this.readyState = TestSocket.OPEN;
    this.onopen?.();
  }
}

function renderTerminal() {
  return renderWithI18n(
    <QueryClientProvider client={new QueryClient()}>
      <TerminalTab />
    </QueryClientProvider>,
  );
}

function reconnect() {
  fireEvent.click(screen.getByRole("button", { name: "Reconnect" }));
}

beforeEach(() => {
  TestSocket.instances = [];
  vi.stubGlobal("WebSocket", TestSocket);
  createTicket.mockReset().mockResolvedValue({ ticket: "fresh" });
  dispose.mockClear();
  focus.mockClear();
});

afterEach(() => vi.unstubAllGlobals());

describe("Terminal reconnect", () => {
  it("replaces a live connection and uses a fresh ticket", async () => {
    createTicket.mockResolvedValueOnce({ ticket: "original" });
    renderTerminal();
    await waitFor(() => expect(TestSocket.instances).toHaveLength(1));
    const [original] = TestSocket.instances;
    assert(original);
    act(() => original.open());
    expect(screen.getByRole("status")).toHaveTextContent("Connected");

    reconnect();

    expect(original.close).toHaveBeenCalledOnce();
    expect(dispose).toHaveBeenCalledOnce();
    expect(screen.getByRole("status")).toHaveTextContent("Connecting...");
    await waitFor(() => expect(TestSocket.instances).toHaveLength(2));
    const replacement = TestSocket.instances[1];
    assert(replacement);
    expect(new URL(original.url).searchParams.get("ticket")).toBe("original");
    expect(new URL(replacement.url).searchParams.get("ticket")).toBe("fresh");
    act(() => original.open());
    expect(screen.getByRole("status")).toHaveTextContent("Connecting...");
    expect(focus).toHaveBeenCalledOnce();
    act(() => replacement.open());
    expect(screen.getByRole("status")).toHaveTextContent("Connected");
  });

  it("retries a stalled ticket request without using its late result", async () => {
    let resolveOriginal!: (result: { ticket: string }) => void;
    createTicket.mockReturnValueOnce(new Promise((resolve) => { resolveOriginal = resolve; }));
    renderTerminal();
    await waitFor(() => expect(createTicket).toHaveBeenCalledOnce());

    reconnect();

    await waitFor(() => expect(TestSocket.instances).toHaveLength(1));
    await act(async () => resolveOriginal({ ticket: "stale" }));
    expect(TestSocket.instances).toHaveLength(1);
    const [replacement] = TestSocket.instances;
    assert(replacement);
    expect(new URL(replacement.url).searchParams.get("ticket")).toBe("fresh");
    expect(dispose).toHaveBeenCalledOnce();
  });
});
