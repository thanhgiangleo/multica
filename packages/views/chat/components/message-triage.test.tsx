// @vitest-environment jsdom
import { beforeEach, describe, expect, it, vi } from "vitest";
import { act, fireEvent, screen, waitFor } from "@testing-library/react";
import { renderWithI18n } from "../../test/i18n";
import enChat from "../../locales/en/chat.json";
import type { ChatMessageTriageState } from "@multica/core/types";

// The triage surface is three pieces of UI reading one query and writing three
// mutations. These tests pin the wiring the transcript relies on: the chip and
// the rail follow the stored decision, the actions fire the right mutation for
// the row's current state, and the bar only exists while replies are waiting.
// Cache projection is covered in core/chat/triage-cache.test.ts.

const mutate = vi.hoisted(() => ({
  flag: vi.fn(),
  unflag: vi.fn(),
  handle: vi.fn(),
  unhandle: vi.fn(),
  handleAll: vi.fn(),
}));
const queryData = vi.hoisted<{ current: { states: ChatMessageTriageState[]; open_count: number } | undefined }>(
  () => ({ current: undefined }),
);

const messagesData = vi.hoisted<{
  current:
    | {
        pages: {
          messages: unknown[];
          limit?: number;
          has_more?: boolean;
          next_cursor?: unknown;
        }[];
      }
    | undefined;
}>(() => ({ current: undefined }));

const messagesQuery = vi.hoisted(() => ({ fetchNextPage: vi.fn() }));

vi.mock("@tanstack/react-query", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@tanstack/react-query")>();
  return {
    ...actual,
    useQuery: () => ({ data: queryData.current }),
  };
});

const toastError = vi.hoisted(() => vi.fn());
vi.mock("sonner", () => ({ toast: { error: toastError } }));

vi.mock("@multica/core/chat/mutations", () => ({
  useFlagChatMessage: () => ({ mutate: mutate.flag, isPending: false }),
  useUnflagChatMessage: () => ({ mutate: mutate.unflag, isPending: false }),
  useHandleChatMessage: () => ({ mutate: mutate.handle, isPending: false }),
  useUnhandleChatMessage: () => ({ mutate: mutate.unhandle, isPending: false }),
  useHandleAllOpenChatMessages: () => ({ mutate: mutate.handleAll, isPending: false }),
}));

import type { ChatAnnotationPagesSource } from "./use-chat-annotations";
import type { ChatMessage } from "@multica/core/types";
import {
  ChatTriageBar,
  ChatTriageHeaderChip,
  ChatTriageJumpProvider,
  ChatTriageProvider,
  TriageActions,
  TriageFlagChip,
  TriageRail,
  useChatTriageJumpTarget,
  useMessageTriageState,
} from "./message-triage";

function flaggedRow(): ChatMessageTriageState {
  return {
    chat_message_id: "m1",
    flagged: true,
    handled: false,
    flagged_at: "2026-11-26T10:00:00Z",
    revision: 1,
  };
}

function reply(id: string, content: string): ChatMessage {
  return {
    id,
    chat_session_id: "s1",
    role: "assistant",
    content,
    created_at: "2026-11-26T09:00:00Z",
  } as ChatMessage;
}

function messageSource() {
  return {
    pages: messagesData.current?.pages as ChatAnnotationPagesSource["pages"],
    hasNextPage: Boolean(messagesData.current?.pages.at(-1)?.has_more),
    fetchNextPage: messagesQuery.fetchNextPage,
  };
}

beforeEach(() => {
  queryData.current = undefined;
  messagesData.current = undefined;
  vi.clearAllMocks();
});

describe("TriageActions", () => {
  it("flags an untouched reply", () => {
    renderWithI18n(
      <ChatTriageProvider sessionId="s1">
        <TriageActions messageId="m1" state={null} />
      </ChatTriageProvider>,
    );
    fireEvent.click(screen.getByRole("button", { name: enChat.message_list.triage_flag }));
    expect(mutate.flag).toHaveBeenCalledWith({ sessionId: "s1", messageId: "m1" });
  });

  it("unflags a flagged reply from the same button", () => {
    renderWithI18n(
      <ChatTriageProvider sessionId="s1">
        <TriageActions messageId="m1" state={flaggedRow()} />
      </ChatTriageProvider>,
    );
    const button = screen.getByRole("button", { name: enChat.message_list.triage_unflag });
    expect(button).toHaveAttribute("aria-pressed", "true");
    fireEvent.click(button);
    expect(mutate.unflag).toHaveBeenCalledWith({ sessionId: "s1", messageId: "m1" });
  });

  it("marks a reply done", () => {
    renderWithI18n(
      <ChatTriageProvider sessionId="s1">
        <TriageActions messageId="m1" state={flaggedRow()} />
      </ChatTriageProvider>,
    );
    fireEvent.click(screen.getByRole("button", { name: enChat.message_list.triage_handle }));
    expect(mutate.handle).toHaveBeenCalledWith({ sessionId: "s1", messageId: "m1" });
  });

  it("renders nothing without a chat session above it", () => {
    // The agent-builder conversation reuses the message list with no provider.
    renderWithI18n(<TriageActions messageId="m1" state={null} />);
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
  });
});

describe("decision markers", () => {
  it("labels the needs-action chip in words, not only colour", () => {
    renderWithI18n(<TriageFlagChip />);
    expect(screen.getByText(enChat.message_list.triage_needs_action)).toBeInTheDocument();
  });

  it("exposes the row decision through the provider", () => {
    queryData.current = { states: [flaggedRow()], open_count: 1 };
    function Probe() {
      const state = useMessageTriageState("m1");
      return <span>{state ? `${state.flagged}:${state.handled}` : "none"}</span>;
    }
    renderWithI18n(
      <ChatTriageProvider sessionId="s1">
        <Probe />
      </ChatTriageProvider>,
    );
    expect(screen.getByText("true:false")).toBeInTheDocument();
  });

  it("renders no rail element of its own text", () => {
    const { container } = renderWithI18n(
      <div className="relative">
        <TriageRail />
      </div>,
    );
    expect(container.querySelector(".bg-warning")).not.toBeNull();
  });
});

describe("session-level triage", () => {
  it("hides the bar when nothing is outstanding", () => {
    queryData.current = { states: [], open_count: 0 };
    renderWithI18n(<ChatTriageBar source={messageSource()} sessionId="s1" />);
    expect(screen.queryByText(enChat.window.triage_handle_all)).not.toBeInTheDocument();
  });

  it("shows the outstanding count and discharges it all", () => {
    queryData.current = { states: [flaggedRow()], open_count: 1 };
    renderWithI18n(<ChatTriageBar source={messageSource()} sessionId="s1" />);
    fireEvent.click(screen.getByRole("button", { name: enChat.window.triage_handle_all }));
    expect(mutate.handleAll).toHaveBeenCalledWith("s1");
  });

  it("opens the queue with one row per outstanding reply and jumps on click", () => {
    queryData.current = {
      states: [
        { ...flaggedRow(), chat_message_id: "m1" },
        { ...flaggedRow(), chat_message_id: "m2", flagged_at: "2026-11-26T11:00:00Z" },
        // Handled rows are history, not queue entries.
        { chat_message_id: "m3", flagged: true, handled: true, revision: 1 },
      ],
      open_count: 2,
    };
    messagesData.current = {
      pages: [{ messages: [reply("m1", "First reply that needs a look"), reply("m2", "Second one")] }],
    };
    function Target() {
      const target = useChatTriageJumpTarget();
      return <span data-testid="target">{target?.messageId ?? "none"}</span>;
    }
    renderWithI18n(
      <ChatTriageJumpProvider source={messageSource()}>
        <ChatTriageBar source={messageSource()} sessionId="s1" />
        <Target />
      </ChatTriageJumpProvider>,
    );

    fireEvent.click(screen.getByRole("button", { name: /replies are marked as needing action/ }));

    expect(screen.getByText(enChat.window.triage_list_title)).toBeInTheDocument();
    expect(screen.getByText("First reply that needs a look")).toBeInTheDocument();
    expect(screen.getByText("Second one")).toBeInTheDocument();
    expect(screen.queryByText(/m3/)).not.toBeInTheDocument();

    fireEvent.click(screen.getByText("Second one"));
    expect(screen.getByTestId("target")).toHaveTextContent("m2");
  });

  it("keeps a queue row for a reply outside the loaded pages", () => {
    queryData.current = { states: [flaggedRow()], open_count: 1 };
    messagesData.current = { pages: [{ messages: [] }] };
    renderWithI18n(
      <ChatTriageJumpProvider source={messageSource()}>
        <ChatTriageBar source={messageSource()} sessionId="s1" />
      </ChatTriageJumpProvider>,
    );

    fireEvent.click(screen.getByRole("button", { name: /reply is marked as needing action/ }));
    expect(screen.getByText(enChat.window.triage_list_unknown)).toBeInTheDocument();
  });

  it("loads older pages before jumping to a reply outside the loaded window", async () => {
    queryData.current = { states: [{ ...flaggedRow(), chat_message_id: "m1", reply_preview: "Older\n reply" }], open_count: 1 };
    const newer = {
      messages: [reply("m3", "Newest reply")],
      limit: 50,
      has_more: true,
      next_cursor: { created_at: "2026-11-26T09:00:00Z", id: "m3" },
    };
    const older = {
      messages: [reply("m1", "Older reply")],
      limit: 50,
      has_more: false,
      next_cursor: null,
    };
    messagesData.current = { pages: [newer] };
    messagesQuery.fetchNextPage.mockImplementation(async () => {
      messagesData.current = { pages: [newer, older] };
      return { data: messagesData.current };
    });
    function Target() {
      const target = useChatTriageJumpTarget();
      return <span data-testid="target">{target?.messageId ?? "none"}</span>;
    }
    renderWithI18n(
      <ChatTriageJumpProvider source={messageSource()} sessionId="s1">
        <ChatTriageBar source={messageSource()} sessionId="s1" />
        <Target />
      </ChatTriageJumpProvider>,
    );

    fireEvent.click(screen.getByRole("button", { name: /reply is marked as needing action/ }));
    const row = screen.getByRole("button", { name: /^Older reply/ });
    expect(messagesQuery.fetchNextPage).not.toHaveBeenCalled();
    fireEvent.click(row);

    await waitFor(() => expect(screen.getByTestId("target")).toHaveTextContent("m1"));
    expect(messagesQuery.fetchNextPage).toHaveBeenCalledTimes(1);
    expect(toastError).not.toHaveBeenCalled();
  });

  it("reports a reply that is absent after the whole history is loaded", async () => {
    queryData.current = { states: [{ ...flaggedRow(), chat_message_id: "gone" }], open_count: 1 };
    messagesData.current = {
      pages: [{ messages: [], limit: 50, has_more: false, next_cursor: null }],
    };
    renderWithI18n(
      <ChatTriageJumpProvider source={messageSource()} sessionId="s1">
        <ChatTriageBar source={messageSource()} sessionId="s1" />
      </ChatTriageJumpProvider>,
    );

    fireEvent.click(screen.getByRole("button", { name: /reply is marked as needing action/ }));
    fireEvent.click(screen.getByText(enChat.window.triage_list_unknown));

    await waitFor(() =>
      expect(toastError).toHaveBeenCalledWith(enChat.message_list.triage_not_loaded),
    );
    expect(messagesQuery.fetchNextPage).not.toHaveBeenCalled();
  });

  it("reports a failed history load instead of jumping into nothing", async () => {
    queryData.current = { states: [{ ...flaggedRow(), chat_message_id: "m1" }], open_count: 1 };
    messagesData.current = {
      pages: [
        {
          messages: [reply("m3", "Newest reply")],
          limit: 50,
          has_more: true,
          next_cursor: { created_at: "2026-11-26T09:00:00Z", id: "m3" },
        },
      ],
    };
    messagesQuery.fetchNextPage.mockRejectedValue(new Error("network down"));
    renderWithI18n(
      <ChatTriageJumpProvider source={messageSource()} sessionId="s1">
        <ChatTriageBar source={messageSource()} sessionId="s1" />
      </ChatTriageJumpProvider>,
    );

    fireEvent.click(screen.getByRole("button", { name: /reply is marked as needing action/ }));
    fireEvent.click(screen.getByText(enChat.window.triage_list_unknown));

    await waitFor(() =>
      expect(toastError).toHaveBeenCalledWith(enChat.message_list.triage_load_failed),
    );
  });

  it("drops a jump whose load finishes after the reader switched sessions", async () => {
    queryData.current = { states: [{ ...flaggedRow(), chat_message_id: "m1" }], open_count: 1 };
    messagesData.current = {
      pages: [
        {
          messages: [reply("m3", "Newest reply")],
          limit: 50,
          has_more: true,
          next_cursor: { created_at: "2026-11-26T09:00:00Z", id: "m3" },
        },
      ],
    };
    let resolveLoad!: (value: unknown) => void;
    messagesQuery.fetchNextPage.mockImplementation(
      () => new Promise((resolve) => { resolveLoad = resolve; }),
    );
    function Target() {
      const target = useChatTriageJumpTarget();
      return <span data-testid="target">{target?.messageId ?? "none"}</span>;
    }
    const view = renderWithI18n(
      <ChatTriageJumpProvider source={messageSource()} sessionId="s1">
        <ChatTriageBar source={messageSource()} sessionId="s1" />
        <Target />
      </ChatTriageJumpProvider>,
    );

    fireEvent.click(screen.getByRole("button", { name: /reply is marked as needing action/ }));
    fireEvent.click(screen.getByText(enChat.window.triage_list_unknown));
    await waitFor(() => expect(messagesQuery.fetchNextPage).toHaveBeenCalled());

    view.rerender(
      <ChatTriageJumpProvider source={messageSource()} sessionId="s2">
        <Target />
      </ChatTriageJumpProvider>,
    );
    await act(async () => {
      resolveLoad({
        data: {
          pages: [
            messagesData.current!.pages[0],
            { messages: [reply("m1", "Older reply")], limit: 50, has_more: false, next_cursor: null },
          ],
        },
      });
    });

    expect(screen.getByTestId("target")).toHaveTextContent("none");
    expect(toastError).not.toHaveBeenCalled();
  });

  it("hides the header chip at zero and shows the count otherwise", () => {
    queryData.current = { states: [], open_count: 0 };
    const { unmount, container } = renderWithI18n(<ChatTriageHeaderChip sessionId="s1" />);
    expect(container).toBeEmptyDOMElement();
    unmount();

    queryData.current = { states: [flaggedRow()], open_count: 3 };
    renderWithI18n(<ChatTriageHeaderChip sessionId="s1" />);
    expect(screen.getByText("3 needs action")).toBeInTheDocument();
  });
});