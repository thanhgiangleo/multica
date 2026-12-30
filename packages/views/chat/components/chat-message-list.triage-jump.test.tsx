import { describe, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { I18nProvider } from "@multica/core/i18n/react";
import { chatKeys } from "@multica/core/chat/queries";
import type { ChatMessage, ChatMessageTriageState } from "@multica/core/types";
import type { ReactElement } from "react";
import enChat from "../../locales/en/chat.json";
import { ChatMessageList } from "./chat-message-list";
import { ChatTriageBar, ChatTriageJumpProvider } from "./message-triage";

// Queue -> transcript jump. The provider (covered in message-triage.test.tsx)
// owns loading pages the transcript has not pulled yet; this suite pins the
// other half: once the target is in the list, Virtuoso is asked to centre that
// reply instead of the click quietly doing nothing.

const mocks = vi.hoisted(() => ({
  scrollToIndex: vi.fn(),
  toastError: vi.fn(),
}));

vi.mock("./chat-virtual-list", () => ({
  ChatVirtualList: ({
    ref,
    data,
    itemContent,
  }: {
    ref?: { current: unknown } | ((handle: unknown) => void);
    data: { key: string }[];
    itemContent: (i: number, item: unknown) => ReactElement;
  }) => {
    const handle = {
      scrollToEnd: () => {},
      readingAnchor: () => undefined,
      scrollToIndex: mocks.scrollToIndex,
    };
    if (typeof ref === "function") ref(handle);
    else if (ref) ref.current = handle;
    return (
      <div>
        {data.map((item, i) => (
          <div key={item.key} data-row-key={item.key}>
            {itemContent(i, item)}
          </div>
        ))}
      </div>
    );
  },
}));

vi.mock("sonner", () => ({ toast: { error: mocks.toastError } }));

vi.mock("@multica/core/api", () => ({
  api: {
    listChatMessageTriage: vi.fn(async () => ({ states: [], open_count: 0 })),
    listChatMessagesPage: vi.fn(async () => ({
      messages: [],
      limit: 50,
      has_more: false,
      next_cursor: null,
    })),
  },
}));

const TEST_RESOURCES = { en: { chat: enChat } };

function message(id: string, content: string): ChatMessage {
  return {
    id,
    chat_session_id: "s1",
    role: "user",
    content,
    created_at: "2026-11-26T09:00:00Z",
  } as ChatMessage;
}

function flagged(messageId: string): ChatMessageTriageState {
  return {
    chat_message_id: messageId,
    flagged: true,
    handled: false,
    flagged_at: "2026-11-26T10:00:00Z",
    revision: 1,
  };
}

function renderConversation() {
  const older = message("m1", "Older reply");
  const newer = message("m2", "Newer reply");
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const source = {
    pages: [{ messages: [older, newer], limit: 50, has_more: false, next_cursor: null }],
    hasNextPage: false,
    fetchNextPage: vi.fn(),
  };
  qc.setQueryData(chatKeys.triage("s1"), { states: [flagged("m1")], open_count: 1 });
  render(
    <I18nProvider locale="en" resources={TEST_RESOURCES}>
      <QueryClientProvider client={qc}>
        <ChatTriageJumpProvider sessionId="s1" source={source}>
          <ChatTriageBar sessionId="s1" source={source} />
          <ChatMessageList
            messages={[older, newer]}
            pendingTask={null}
            availability={undefined}
          />
        </ChatTriageJumpProvider>
      </QueryClientProvider>
    </I18nProvider>,
  );
  return { older, newer };
}

describe("ChatMessageList triage jump", () => {
  it("scrolls the transcript to a queued reply", async () => {
    renderConversation();

    fireEvent.click(screen.getByRole("button", { name: /reply is marked as needing action/ }));
    fireEvent.click(screen.getByRole("button", { name: /Older reply/ }));

    await waitFor(() =>
      expect(mocks.scrollToIndex).toHaveBeenCalledWith({ index: 0, align: "center", behavior: "auto" }),
    );
    expect(mocks.toastError).not.toHaveBeenCalled();
    cleanup();
  });
});
