// @vitest-environment jsdom

import { type ReactNode } from "react";
import { describe, it, expect, beforeEach, vi } from "vitest";
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { I18nProvider } from "@multica/core/i18n/react";
import enCommon from "../locales/en/common.json";
import enZbs from "../locales/en/zbs.json";
import zhCommon from "../locales/zh-Hans/common.json";
import zhZbs from "../locales/zh-Hans/zbs.json";
import { ApiError } from "@multica/core/api";

type MemberRole = "owner" | "admin" | "member" | "guest";

const membersRef = vi.hoisted(() => ({
  current: [{ user_id: "user-1", role: "owner" as MemberRole }],
}));
const installationsRef = vi.hoisted(() => ({
  current: {
    installations: [] as unknown[],
    configured: true,
    install_supported: true,
  },
}));
const mockRegister = vi.hoisted(() => vi.fn());
const mockDeleteInstallation = vi.hoisted(() => vi.fn());
const mockOpenExternal = vi.hoisted(() => vi.fn());
const mockInvalidate = vi.hoisted(() => vi.fn());
const mockToastError = vi.hoisted(() => vi.fn());
const zaloQueryErrorRef = vi.hoisted(() => ({ current: false }));
const zaloQueryLoadingRef = vi.hoisted(() => ({ current: false }));

vi.mock("@tanstack/react-query", () => ({
  useQuery: (opts: { queryKey: unknown[]; enabled?: boolean }) => {
    if (opts.enabled === false) return { data: undefined, isLoading: false };
    const key = JSON.stringify(opts.queryKey);
    if (key.includes("members")) return { data: membersRef.current, isLoading: false };
    if (key.includes("installations")) {
      return {
        data: zaloQueryLoadingRef.current ? undefined : installationsRef.current,
        isLoading: zaloQueryLoadingRef.current,
        isError: zaloQueryErrorRef.current,
      };
    }
    return { data: undefined, isLoading: false };
  },
  useQueryClient: () => ({ invalidateQueries: mockInvalidate }),
  queryOptions: <T,>(opts: T) => opts,
}));

vi.mock("@multica/core/hooks", () => ({ useWorkspaceId: () => "workspace-1" }));

vi.mock("@multica/core/workspace/queries", () => ({
  memberListOptions: () => ({ queryKey: ["members"], queryFn: vi.fn() }),
}));

vi.mock("@multica/core/workspace/hooks", () => ({
  useActorName: () => ({
    getAgentName: (agentId: string) => `Agent ${agentId}`,
    getMemberName: () => "Unknown",
    getSquadName: () => "Unknown Squad",
    getActorName: () => "Unknown",
    getActorInitials: () => "??",
    getActorAvatarUrl: () => null,
  }),
}));

vi.mock("../common/actor-avatar", () => ({
  ActorAvatar: ({ actorId }: { actorId: string }) => (
    <span data-testid="actor-avatar" data-actor-id={actorId} />
  ),
}));

vi.mock("@multica/core/zbs", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@multica/core/zbs")>()),
  zaloInstallationsOptions: () => ({
    queryKey: ["zalo", "installations"],
    queryFn: vi.fn(),
  }),
  zaloKeys: { installations: (wsId: string) => ["zalo", "installations", wsId] },
  zbsApi: {
    registerZaloBot: mockRegister,
    deleteZaloInstallation: mockDeleteInstallation,
  },
}));

vi.mock("@multica/core/auth", () => {
  const useAuthStore = Object.assign(
    (sel?: (s: { user: { id: string } }) => unknown) =>
      sel ? sel({ user: { id: "user-1" } }) : { user: { id: "user-1" } },
    { getState: () => ({ user: { id: "user-1" } }) },
  );
  return { useAuthStore };
});

vi.mock("sonner", () => ({
  toast: { success: vi.fn(), error: mockToastError, message: vi.fn() },
}));

vi.mock("../platform", () => ({ openExternal: mockOpenExternal }));

import { ZaloAgentBindButton, ZaloTab } from "./zalo-tab";

const TEST_RESOURCES = {
  en: { common: enCommon, zbs: enZbs },
  "zh-Hans": { common: zhCommon, zbs: zhZbs },
};

function renderUI(children: ReactNode, locale: "en" | "zh-Hans" = "en") {
  return render(
    <I18nProvider locale={locale} resources={TEST_RESOURCES}>
      {children}
    </I18nProvider>,
  );
}

function resetFixtures() {
  vi.clearAllMocks();
  mockRegister.mockReset();
  mockDeleteInstallation.mockReset();
  membersRef.current = [{ user_id: "user-1", role: "owner" }];
  installationsRef.current = { installations: [], configured: true, install_supported: true };
  zaloQueryErrorRef.current = false;
  zaloQueryLoadingRef.current = false;
}

describe("ZaloAgentBindButton", () => {
  beforeEach(resetFixtures);

  it("opens the connect dialog and submits the pasted bot token", async () => {
    mockRegister.mockResolvedValue({ id: "i1", agent_id: "agent-1", status: "active" });
    renderUI(<ZaloAgentBindButton agentId="agent-1" agentName="Bot" />);
    await userEvent.click(screen.getByTestId("zalo-agent-connect"));
    const tokenInput = await screen.findByTestId("zalo-bot-token");
    expect(tokenInput).toHaveAttribute("type", "password");
    await userEvent.type(tokenInput, "fake-zalo-test-token");
    await userEvent.click(screen.getByTestId("zalo-connect-submit"));
    await waitFor(() =>
      expect(mockRegister).toHaveBeenCalledWith("workspace-1", "agent-1", {
        bot_token: "fake-zalo-test-token",
      }),
    );
    expect(mockOpenExternal).not.toHaveBeenCalled();
  });

  it("opens the localized Zalo setup guide", async () => {
    renderUI(<ZaloAgentBindButton agentId="agent-1" agentName="Bot" />);
    await userEvent.click(screen.getByTestId("zalo-agent-connect"));
    await userEvent.click(await screen.findByTestId("zalo-docs-link"));
    expect(mockOpenExternal).toHaveBeenCalledWith(
      "https://multica.ai/docs/zalo-bot-integration",
    );
  });

  it("opens the Chinese guide rather than the bot management site", async () => {
    renderUI(<ZaloAgentBindButton agentId="agent-1" />, "zh-Hans");
    await userEvent.click(screen.getByTestId("zalo-agent-connect"));
    await userEvent.click(await screen.findByTestId("zalo-docs-link"));
    expect(mockOpenExternal).toHaveBeenCalledWith("https://multica.ai/docs/zh/zalo-bot-integration");
  });

  // HTTP/transport classification belongs to clientErrorMessage's core tests;
  // these regressions cover its connect-dialog wiring.
  it.each([
    [new ApiError("Bot already connected", 409, "Conflict"), "Bot already connected"],
    [new ApiError("private backend detail", 503, "Unavailable"), enZbs.zalo.connect_failed_toast],
    [new Error("private transport detail"), enZbs.zalo.connect_failed_toast],
  ])("shows safe connect feedback for %s", async (error, expected) => {
    mockRegister.mockRejectedValue(error);
    renderUI(<ZaloAgentBindButton agentId="agent-1" />);
    await userEvent.click(screen.getByTestId("zalo-agent-connect"));
    fireEvent.change(await screen.findByTestId("zalo-bot-token"), { target: { value: "fake-zalo-test-token" } });
    fireEvent.click(screen.getByTestId("zalo-connect-submit"));
    await waitFor(() => expect(mockToastError).toHaveBeenCalledWith(expected));
    expect(screen.getByTestId("zalo-bot-token")).toHaveValue("fake-zalo-test-token");
    expect(mockInvalidate).not.toHaveBeenCalled();
  });

  it("does not report success for a malformed install response", async () => {
    mockRegister.mockResolvedValue({});
    renderUI(<ZaloAgentBindButton agentId="agent-1" agentName="Bot" />);
    await userEvent.click(screen.getByTestId("zalo-agent-connect"));
    fireEvent.change(await screen.findByTestId("zalo-bot-token"), { target: { value: "fake-zalo-test-token" } });
    fireEvent.click(screen.getByTestId("zalo-connect-submit"));
    await waitFor(() => expect(mockToastError).toHaveBeenCalled());
    expect(mockInvalidate).not.toHaveBeenCalled();
  });

  it("shows the connected badge (not the CTA) when the agent already has an active install", () => {
    installationsRef.current = {
      installations: [
        { id: "i1", agent_id: "agent-1", status: "active", bot_name: "Multica Zalo Bot" },
      ],
      configured: true,
      install_supported: true,
    };
    renderUI(<ZaloAgentBindButton agentId="agent-1" />);
    expect(screen.getByTestId("zalo-agent-bot-connected")).toBeTruthy();
    expect(screen.getByTestId("zalo-agent-bot-disconnect")).toBeTruthy();
    expect(screen.queryByTestId("zalo-agent-connect")).toBeNull();
  });

  it("opens Zalo Bot Platform to manage the connected bot", async () => {
    installationsRef.current = {
      installations: [
        { id: "i1", agent_id: "agent-1", status: "active", bot_name: "Multica Zalo Bot" },
      ],
      configured: true,
      install_supported: true,
    };
    renderUI(<ZaloAgentBindButton agentId="agent-1" />);

    await userEvent.click(screen.getByRole("button", { name: /Manage on Zalo Bot Platform/i }));

    expect(mockOpenExternal).toHaveBeenCalledWith("https://bot.zaloplatforms.com");
  });

  it("disconnects an agent bot only after confirmation", async () => {
    mockDeleteInstallation.mockResolvedValue(undefined);
    installationsRef.current = {
      installations: [
        { id: "i1", agent_id: "agent-1", status: "active", bot_name: "Multica Zalo Bot" },
      ],
      configured: true,
      install_supported: true,
    };
    renderUI(<ZaloAgentBindButton agentId="agent-1" />);

    await userEvent.click(screen.getByTestId("zalo-agent-bot-disconnect"));
    expect(mockDeleteInstallation).not.toHaveBeenCalled();
    const actions = await screen.findAllByRole("button", { name: /^Disconnect$/i });
    await userEvent.click(actions.at(-1)!);

    await waitFor(() =>
      expect(mockDeleteInstallation).toHaveBeenCalledWith("workspace-1", "i1"),
    );
    expect(mockInvalidate).toHaveBeenCalled();
  });

  it("keeps an agent bot connected when disconnect fails", async () => {
    mockDeleteInstallation.mockRejectedValue(new Error("network failed"));
    installationsRef.current = {
      installations: [
        { id: "i1", agent_id: "agent-1", status: "active", bot_name: "Multica Zalo Bot" },
      ],
      configured: true,
      install_supported: true,
    };
    renderUI(<ZaloAgentBindButton agentId="agent-1" />);

    await userEvent.click(screen.getByTestId("zalo-agent-bot-disconnect"));
    const actions = await screen.findAllByRole("button", { name: /^Disconnect$/i });
    await userEvent.click(actions.at(-1)!);

    await waitFor(() => expect(mockToastError).toHaveBeenCalledWith("Disconnect failed"));
    expect(screen.getByTestId("zalo-agent-bot-connected")).toBeTruthy();
    expect(mockInvalidate).not.toHaveBeenCalled();
  });

  it("renders nothing for a non-manager", () => {
    membersRef.current = [{ user_id: "user-1", role: "member" }];
    const { container } = renderUI(<ZaloAgentBindButton agentId="agent-1" />);
    expect(container).toBeEmptyDOMElement();
  });

  it("renders nothing when install is unavailable and the agent is unbound", () => {
    installationsRef.current = { installations: [], configured: true, install_supported: false };
    const { container } = renderUI(<ZaloAgentBindButton agentId="agent-1" />);
    expect(container).toBeEmptyDOMElement();
  });
});

describe("ZaloTab", () => {
  beforeEach(resetFixtures);

  it("shows a loading state without claiming Zalo is disabled", () => {
    zaloQueryLoadingRef.current = true;
    renderUI(<ZaloTab />);
    expect(screen.getByText("Loading...")).toBeTruthy();
    expect(screen.queryByText(/Zalo integration not enabled/i)).toBeNull();
  });

  it("surfaces the not-enabled notice when the deployment has no Zalo key", () => {
    installationsRef.current = { installations: [], configured: false, install_supported: false };
    renderUI(<ZaloTab />);
    expect(screen.getByText(/Zalo integration not enabled/i)).toBeTruthy();
  });

  it("links disabled self-host installations to real setup docs", async () => {
    installationsRef.current = { installations: [], configured: false, install_supported: false };
    renderUI(<ZaloTab />);
    await userEvent.click(screen.getByRole("button", { name: enZbs.zalo.connect_docs_link }));
    expect(mockOpenExternal).toHaveBeenCalledWith("https://multica.ai/docs/zalo-bot-integration");
  });

  it("shows the empty state when configured but nothing is connected", () => {
    renderUI(<ZaloTab />);
    expect(screen.getByText(/No bots connected yet/i)).toBeTruthy();
  });

  it("lists a connected installation with its agent name and a disconnect control", () => {
    installationsRef.current = {
      installations: [
        { id: "i1", agent_id: "agent-7", status: "active", bot_name: "Multica Zalo Bot" },
      ],
      configured: true,
      install_supported: true,
    };
    renderUI(<ZaloTab />);
    expect(screen.getByText("Agent agent-7")).toBeTruthy();
    expect(screen.getByText("Multica Zalo Bot")).toBeTruthy();
    expect(screen.getByText(/Disconnect/i)).toBeTruthy();
  });

  it("disconnects only after confirmation and refreshes the installation list", async () => {
    mockDeleteInstallation.mockResolvedValue(undefined);
    installationsRef.current = {
      installations: [
        { id: "i1", agent_id: "agent-7", status: "active", bot_name: "Multica Zalo Bot" },
      ],
      configured: true,
      install_supported: true,
    };
    renderUI(<ZaloTab />);
    await userEvent.click(screen.getByRole("button", { name: /Disconnect/i }));
    expect(mockDeleteInstallation).not.toHaveBeenCalled();
    const actions = await screen.findAllByRole("button", { name: /^Disconnect$/i });
    await userEvent.click(actions.at(-1)!);
    await waitFor(() =>
      expect(mockDeleteInstallation).toHaveBeenCalledWith("workspace-1", "i1"),
    );
    expect(mockInvalidate).toHaveBeenCalled();
  });

  it("keeps the installation visible when disconnect fails", async () => {
    mockDeleteInstallation.mockRejectedValue(new Error("network failed"));
    installationsRef.current = {
      installations: [
        { id: "i1", agent_id: "agent-7", status: "active", bot_name: "Multica Zalo Bot" },
      ],
      configured: true,
      install_supported: true,
    };
    renderUI(<ZaloTab />);
    await userEvent.click(screen.getByRole("button", { name: /Disconnect/i }));
    const actions = await screen.findAllByRole("button", { name: /^Disconnect$/i });
    await userEvent.click(actions.at(-1)!);
    await waitFor(() => expect(mockToastError).toHaveBeenCalledWith("Disconnect failed"));
    expect(screen.getByText("Multica Zalo Bot")).toBeTruthy();
    expect(mockInvalidate).not.toHaveBeenCalled();
  });

  // Malformed-response defense (CLAUDE.md → API Compatibility): a response
  // missing `installations` must not crash the panel.
  it("tolerates a malformed installations response", () => {
    installationsRef.current = { configured: true } as never;
    renderUI(<ZaloTab />);
    expect(screen.getByText(/No bots connected yet/i)).toBeTruthy();
  });

  it("shows a load error instead of pretending Zalo is disabled", () => {
    zaloQueryErrorRef.current = true;
    renderUI(<ZaloTab />);
    expect(screen.getByText(/Failed to load Zalo installations/i)).toBeTruthy();
    expect(screen.queryByText(/Zalo integration not enabled/i)).toBeNull();
  });
});
