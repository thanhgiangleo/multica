// @vitest-environment jsdom

import { describe, it, expect, vi } from "vitest";
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { I18nProvider } from "@multica/core/i18n/react";
import enAgents from "../../locales/en/agents.json";
import type { AgentConnection, AgentRuntime } from "@multica/core/types";
import { AgentConnectionSection } from "./agent-connection-section";

function runtime(over: Partial<AgentRuntime> = {}): AgentRuntime {
  return {
    id: "rt-1",
    workspace_id: "ws-1",
    daemon_id: "daemon-1",
    name: "host",
    runtime_mode: "local",
    provider: "hermes",
    launch_header: "",
    status: "offline",
    device_info: "",
    metadata: {},
    owner_id: "u-1",
    visibility: "private",
    last_seen_at: null,
    created_at: "2026-01-01T00:00:00Z",
    updated_at: "2026-01-01T00:00:00Z",
    ...over,
  };
}

type FakeClient = Parameters<typeof AgentConnectionSection>[0]["client"];

function renderSection(
  over: {
    runtime?: AgentRuntime | null;
    canEdit?: boolean;
    client?: FakeClient;
    pollIntervalMs?: number;
  } = {},
) {
  const getAgentConnection = vi.fn(async () => null);
  const requestAgentConnection = vi.fn(async () => null as unknown as AgentConnection);
  const defaultClient = { getAgentConnection, requestAgentConnection } as unknown as FakeClient;
  const client = over.client ?? defaultClient;
  const result = render(
    <I18nProvider locale="en" resources={{ en: { agents: enAgents } }}>
      <AgentConnectionSection
        agentId="agent-1"
        runtime={over.runtime ?? runtime()}
        canEdit={over.canEdit ?? true}
        client={client}
        pollIntervalMs={over.pollIntervalMs ?? 0}
      />
    </I18nProvider>,
  );
  return { ...result, client, getAgentConnection, requestAgentConnection };
}

describe("AgentConnectionSection", () => {
  it("hides the section for unsupported providers", () => {
    const { container } = renderSection({ runtime: runtime({ provider: "dsh" }) });
    expect(container.querySelector("section")).toBeNull();
  });

  it("disables recovery while the runtime is online but keeps the check", () => {
    renderSection({ runtime: runtime({ status: "online", last_seen_at: "2026-01-01T00:00:00Z" }) });
    const check = screen.getByRole("button", { name: "Check connection" });
    const recover = screen.getByRole("button", { name: "Restore connection" });
    expect(check).toBeEnabled();
    expect(recover).toBeDisabled();
    expect(screen.getByText("Available only while the runtime is offline.")).toBeInTheDocument();
  });

  it("enables recovery while the runtime is offline", () => {
    renderSection({ runtime: runtime({ status: "offline" }) });
    expect(screen.getByRole("button", { name: "Restore connection" })).toBeEnabled();
  });

  it("queues a check and renders the waiting status", async () => {
    const pending: AgentConnection = {
      id: "req-1",
      agent_id: "agent-1",
      runtime_id: "rt-1",
      provider: "hermes",
      action: "check",
      status: "pending",
      steps: [],
      created_at: "2026-01-01T00:00:00Z",
      updated_at: "2026-01-01T00:00:00Z",
      expires_at: "2026-01-01T00:02:00Z",
    };
    const injectedRequest = vi.fn(async () => pending);
    renderSection({
      client: {
        getAgentConnection: vi.fn(async () => null),
        requestAgentConnection: injectedRequest,
      } as unknown as FakeClient,
      pollIntervalMs: 0,
    });
    fireEvent.click(screen.getByRole("button", { name: "Check connection" }));
    await waitFor(() => {
      expect(injectedRequest).toHaveBeenCalledWith("agent-1", "check");
    });
    expect(screen.getByText("Waiting for the daemon to pick this up...")).toBeInTheDocument();
  });

  it("shows the failing step and its cause on a failed check", async () => {
    const failed: AgentConnection = {
      id: "req-2",
      agent_id: "agent-1",
      runtime_id: "rt-1",
      provider: "claude",
      action: "check",
      status: "failed",
      steps: [
        { name: "dns", status: "passed" },
        { name: "multica", status: "failed", code: "connect_failed" },
        { name: "cli", status: "skipped" },
      ],
      created_at: "2026-01-01T00:00:00Z",
      updated_at: "2026-01-01T00:00:00Z",
      expires_at: "2026-01-01T00:02:00Z",
    };
    renderSection({
      client: {
        getAgentConnection: vi.fn(async () => failed),
        requestAgentConnection: vi.fn(),
      } as unknown as FakeClient,
      pollIntervalMs: 0,
    });
    await waitFor(() => {
      expect(screen.getByText("A check failed.")).toBeInTheDocument();
    });
    expect(screen.getByText("Multica server")).toBeInTheDocument();
    expect(screen.getByText("the host could not reach the server")).toBeInTheDocument();
  });

  it("keeps both actions disabled when the viewer cannot edit", () => {
    renderSection({ canEdit: false });
    expect(screen.getByRole("button", { name: "Check connection" })).toBeDisabled();
    expect(screen.getByRole("button", { name: "Restore connection" })).toBeDisabled();
  });
});
