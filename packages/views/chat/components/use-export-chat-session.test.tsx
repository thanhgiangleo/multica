import { act, renderHook } from "@testing-library/react";
import type { ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { I18nProvider } from "@multica/core/i18n/react";
import type { ChatSession } from "@multica/core/types";

import enChat from "../../locales/en/chat.json";

const listChatMessages = vi.hoisted(() => vi.fn());
const downloadChatExport = vi.hoisted(() => vi.fn());
const success = vi.hoisted(() => vi.fn());
const error = vi.hoisted(() => vi.fn());

vi.mock("@multica/core/api", () => ({ api: { listChatMessages } }));
vi.mock("sonner", () => ({ toast: { success, error } }));
vi.mock("../lib/export-chat", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../lib/export-chat")>();
  return { ...actual, downloadChatExport };
});

import { useExportChatSession } from "./use-export-chat-session";

const session: ChatSession = {
  id: "session-1",
  workspace_id: "ws-1",
  agent_id: "agent-1",
  creator_id: "user-1",
  title: "Deploy notes",
  status: "active",
  has_unread: false,
  created_at: "2026-12-07T10:00:00Z",
  updated_at: "2026-12-07T10:00:00Z",
};

function wrapper({ children }: { children: ReactNode }) {
  return (
    <I18nProvider locale="en" resources={{ en: { chat: enChat } }}>
      {children}
    </I18nProvider>
  );
}

function renderExport() {
  return renderHook(() => useExportChatSession(), { wrapper });
}

describe("useExportChatSession", () => {
  beforeEach(() => {
    listChatMessages.mockReset();
    downloadChatExport.mockReset();
    success.mockReset();
    error.mockReset();
  });

  it("fetches the whole transcript and downloads it as Markdown", async () => {
    listChatMessages.mockResolvedValue([
      {
        id: "message-1",
        chat_session_id: "session-1",
        role: "user",
        content: "Please deploy it.",
        task_id: null,
        created_at: "2026-12-07T10:00:00Z",
      },
    ]);
    const { result } = renderExport();

    await act(async () => {
      await result.current.exportSession(session, { name: "Mika" } as never);
    });

    expect(listChatMessages).toHaveBeenCalledWith("session-1");
    expect(downloadChatExport).toHaveBeenCalledTimes(1);
    const [markdown, filename] = downloadChatExport.mock.calls[0] as [string, string];
    expect(markdown).toContain("# Deploy notes");
    expect(markdown).toContain("- **Agent:** Mika");
    expect(markdown).toContain("Please deploy it.");
    expect(filename).toMatch(/^deploy-notes-\d{4}-\d{2}-\d{2}\.md$/);
    expect(success).toHaveBeenCalled();
    expect(result.current.isExporting).toBe(false);
  });

  it("reports a failed export instead of downloading a partial file", async () => {
    listChatMessages.mockRejectedValue(new Error("offline"));
    const { result } = renderExport();

    await act(async () => {
      await result.current.exportSession(session, null);
    });

    expect(downloadChatExport).not.toHaveBeenCalled();
    expect(error).toHaveBeenCalled();
    expect(result.current.isExporting).toBe(false);
  });
});
